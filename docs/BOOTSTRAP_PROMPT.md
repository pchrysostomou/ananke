# BOOTSTRAP_PROMPT.md — ananke

> Read this first to start or to resume work on ananke.
> It is the single source of truth for *what we are building and why*. SPEC.md is the
> source of truth for *how*. DECISIONS.md is the log of *why we chose this over that*.

## What ananke is

**ananke** is a distributed SQL database written in Rust, built from the ground up to be
*deterministically testable*. Every source of non-determinism — disk, network, clock,
randomness, thread scheduling — goes through a single `Environment` abstraction, so the
exact same code that runs in production also runs inside a deterministic simulator driven
by **moirae** (github.com/pchrysostomou/moirae), a DST framework with a visual trace replay
studio.

The thesis: correctness in distributed systems comes from being able to *reproduce* every
failure. ananke is designed so that any bug found under simulation can be replayed
byte-for-byte, stepped through in the moirae studio, and turned into a regression test.

ananke and moirae are one project in two repos. ananke is moirae's flagship consumer;
moirae is ananke's test harness. Each justifies the other.

## Who is building it

Prodromos Chrysostomou — MSc Software Systems Engineering (UCL), starting MSc Information
Security (UCL) in October 2026. Author of moirae. Interests: distributed systems, security,
open source (curl, Redis, Home Assistant contributions).

This is a long-horizon project (12–18 months) built alongside studies. Each phase must be
independently shippable and blog-able. Optimise for *finished layers*, not breadth.

## Non-negotiable principles

1. **Determinism first.** No direct calls to `std::time`, `std::fs`, `tokio::net`,
   `rand`, or thread spawning outside the `Environment` trait. CI fails on violation
   (clippy lint + `disallowed-methods`).
2. **Every component is testable in isolation under simulation** before it is wired into
   the cluster. Storage engine gets crash-injection tests before Raft exists. Raft gets
   partition tests before sharding exists.
3. **No unsafe outside `storage/`**, and every `unsafe` block has a `// SAFETY:` comment
   and a Miri run in CI.
4. **Protocol-level compatibility with moirae's trace format.** Every state transition
   that matters emits a moirae trace event. If it can't be seen in the studio, it didn't
   happen.
5. **Security is a phase, not an afterthought** — but the architecture (tenant boundaries,
   key hierarchy hooks, authenticated node identity) is present from Phase 0 as
   placeholders so it doesn't require a rewrite.
6. **Ship small.** A phase is done when it is tagged, published to crates.io, and has a
   devlog post. Not before.

## Phases

| Phase | Deliverable | Done when |
|---|---|---|
| 0 | Deterministic runtime, `Environment` trait, moirae bridge | A toy echo server runs identically under real and simulated env, trace visible in moirae studio |
| 1 | Storage engine (LSM) | 10k crash-injection simulations pass; recovery is byte-identical |
| 2 | Raft | Linearizable single-shard KV under partitions, clock skew, disk faults; joint-consensus membership changes |
| 3 | Multi-raft sharding | Range splits/merges/rebalances under load without losing linearizability |
| 4 | Transactions | Snapshot isolation across shards (Percolator-style), verified by elle |
| 5 | SQL layer | `CREATE TABLE`, `INSERT`, `SELECT` with `WHERE`/`JOIN`/`ORDER BY`, secondary indexes |
| 6 | Security | mTLS between nodes, per-tenant encryption at rest, RBAC, tamper-evident audit log |
| 7 | External verification | Jepsen-style harness, published results, fuzzing corpus |

Full detail per phase in SPEC.md.

## Repository layout (target)

```
ananke/
  crates/
    ananke-env/        Environment trait + real & simulated implementations
    ananke-storage/    LSM engine
    ananke-raft/       Raft consensus
    ananke-shard/      Range management, multi-raft
    ananke-txn/        MVCC, transaction coordinator
    ananke-sql/        Parser, planner, executor
    ananke-net/        Wire protocol, mTLS, node identity
    ananke-server/     Binary: assembles a node
    ananke-cli/        Client CLI
  sim/                 Simulation scenarios (moirae-driven)
  docs/
    SPEC.md
    DECISIONS.md
    RAFT.md            Formal-ish description of the Raft variant used
    devlog/
```

## Working agreements

- Read SPEC.md and DECISIONS.md before writing code. If a design question isn't
  answered there, propose an answer as a DECISIONS.md entry *before* implementing.
- Never widen scope inside a phase. If something is tempting, add it to
  `docs/BACKLOG.md` with one line of justification.
- Every PR: tests under simulation, clippy clean, `cargo doc` builds without warnings.
- Prefer boring, well-documented Rust. This is a project meant to be read.
- When stuck on a distributed-systems question, cite the paper (Raft, Percolator,
  Calvin, Spanner, FoundationDB testing talk) in the DECISIONS.md entry.

## Current status

_Update this section at the end of every session._

**2026-12-31, release 0.4.0 is out (D-290).** The tag `v0.4.0` is on 40c1a003, and `ananke`,
`ananke-env`, `ananke-storage`, `ananke-raft` and `ananke-shard` are on crates.io. RELEASES.md
has the notes, with what is known to be open, and the tests of `ananke-storage` have the store
that this release wrote. With the tag, the crates and the devlog Phase 3 is done as D-011
wants it. `ananke-storage` 0.2.0 was withdrawn from crates.io on the same day, for #468.

**2026-12-31, the nodes of the program find each other, and the newer list wins (D-311 to
D-314).** A node keeps where it heard the others last and asks for them at each start, so one
may get another address. The log names a node that runs on an older copy of its disk. A vote,
its answer and the word that a loss is settled name the store that they are for. Two nodes hear
each other only with the same list of the three stores, and the higher count of a node wins. A
list counts only where the store that gives it stands for its node on the joined one (D-319). A
node gets a new store by `ananke-server replace` (D-324). A random sweep runs three nodes with the
program's own settings.

**2026-12-30, the nodes of the program know who they are (D-305, D-306, D-308 to D-310).**
A node on an empty disk waits. Before, it founded anew, and an acknowledged write could be
lost (#43). A person types `ananke-server init` at the smallest of the three, one list
names the three stores, and before a node is a member it votes for nobody, holds no range
and serves no client. Each packet says from which cluster, node and store it comes and
for which it is, and a node drops what is not for it. What a node finds in its directory
decides what its start does, and each other state has an exit code and words for it. A
node whose disk is lost does not come back under its number yet. That is next in #459,
with the client's own word for its cluster, and then come tests of real processes from
outside.

**2026-12-30, a program runs a node with ranges (D-298 to D-300, D-302).** It is
`ananke-server node --config FILE`, with `ananke-client` for the shell. It is to try, on one
machine or in a trusted network, and not for real data. docs/RUNNING.md starts three nodes by
hand, kills the one that leads and reads the key back, and
`crates/ananke-server/tests/cluster.rs` does so in each CI run. A node refuses reads above a
bound (D-295). Two faults that the work had shown were mended before it: one could lose
acknowledged writes (D-303), the other gave a sound store up (D-304). Release 0.4.0 has both
mends. Not in it: each log has a bound, and a leader copies a range only for a server that
needs it (D-301).

**2026-12-29, the program that runs real nodes is begun (D-292).** Its plan and where it stands
are in #459, together with the repairs of #43, #356, #435 and #457. What a release needs from
0.5.0 on is in docs/RELEASE_CHECKLIST.md. Phase 4 (SPEC §5) comes after the program.

**2026-12-29, the last stage of Phase 3 is in.** D-289 goes through what Stage E and the phase
had to show, clause by clause, and docs/devlog/03-phase-3.md tells the story. Since the end of
Stage D (tag `phase-3-stage-d`, D-258):

- Two neighbouring ranges become one when an operator asks for it (D-256, D-259 to D-261,
  D-267). Every replica of the right one has to be frozen first. If one stays away, the
  attempt is given up and has to be asked for again. If a leader fails, the next one
  carries the attempt on or gives it up, once it has applied an entry of its own term
  (D-281). A server that sleeps through the merge itself or loses its store is brought on
  afterwards (D-271, D-272, D-276).
- A new range stands on a majority before anything can take its split away (D-262, #406).
- A rebalancer spreads the leaders and the replicas over the nodes, and one that takes
  over begins nothing blind (D-257, D-265, D-269). It empties a node that is to go and
  replaces what a lost store held (D-277).
- A snapshot stream goes on under its leader's next office (D-270). A node does what waits
  between two takes of snapshots, and a tick that is due goes before the next read
  (D-278, D-279).
- A start goes by nothing that a loss of power can still take (D-275), and the log of a
  store that release 0.2.0 wrote is read (D-288).
- Clusters of 118 and of a thousand ranges get a node and lose one under faults, and are
  even again each time (D-282 to D-284). The sharded sweep draws merges too (D-280).

All nodes have to run a build with these before the first merge is asked for (#409).
Nothing in the tree asks for one by itself, and no program starts the rebalancer. What
stays open is at the end of D-289. The next phase (SPEC §5) has not begun.

**2026-12-24, Stage D, the promise behind a lease (D-215).** A leader that hands over
has no lease for the rest of its term, unless it is the only voter, and the mark on a
vote request is for the one election that the leader asked for (#361). A server that
starts keeps the longest promise it can have made for one minimum election timeout
(#362), and no answer in a later term lifts a promise. An append of its core's own term or
of a later one waits for the ticks of a late loop, so they do not count against its
promise (#367). A leader takes nothing from an answer to an append of an earlier term
(#374). `sim/lease.rs` builds the six
shapes that show what a system without these rules does, and the sweeps of the correct
system ask on every seed whether promises are kept. The decision moves the sweeps'
schedules, from a read at a leader that has handed over or from a start, and on a few
seeds from a loop that was late. A pin that runs its seed as it was found has its
servers as they were, with `raft_as_found`. The pins that run the system as it stands
are repaired by the batch's one audit.

**2026-12-23, Stage D, a fence behind a lost store (D-212).** A server that lost its
store lost the votes it gave, and one of them could elect a leader that lacks a
committed entry (#348). So a rebuilt store marks its answers. Its leader appends a
no-op, the fence, and counts it for nothing until the others have committed that.
Then the leader tells it so, and no later leader needs a fence for that store. It
still never votes. A change of the voters that brings such a server in waits until it
has been told. A re-seed marks its directory whole at its end, and a start opens a
re-seed's directory only with that mark (#99). The commit check asks which stores hold an
entry, and two new checks ask that a refused server votes no more and that a store is
told once. `sim/cores.rs` runs the real cores on random schedules. Every run that
loses a store moves. A pin found before this turns the variants on with
`raft_as_found` and `node_as_found`. The pins that moved are repaired by the batch's
one audit.

**2026-12-23, Stage D, the server that a change leaves out, and the leader that an
answer deposes (D-213, D-219).** A server that its latest configuration leaves out
stands for election until it knows that the range can do without it (#349). It has to
know two entries of its log to be committed: the one of that configuration, and one of
the last term in its log. A server that may not stand forgets a leader that it no longer
hears, so it no longer keeps back a vote that an election needs (#368).
`sim/left_out.rs` asks it on random worlds of bare cores: a world has a leader exactly
where the majority rule calls it live. It also builds the dead end of #349 on both
clusters. The timer check and the majority rule follow the core, and the count of dead
ends is gone, since there are none. A leader that an answer in a newer term deposes
waits an election timeout before it stands (#353), so a lead that was handed over stays
there. D-213 moves the runs that change a range's voters, and D-219 three in ten of the
raft, node and sharded sweeps. `raft_as_found` gives a pin that runs its seed as it was
found the cores of that time. The other pins that moved are repaired by the batch's one
audit.

**2026-12-23, Stage D, the node's `meta` task (D-209, D-210).** A node leaves a
server that says nothing for one resend period, for its updates of the meta range
and for its refill of range ids apart (#355). A late answer that names that
server, or an outcome, keeps it for one period more. One failed attempt moves the
target once (#260), and no voter is passed over but the one that the last resend
asked. A refill or a meta update that has applied is proposed again when a copy of
it comes, because the network can lose its one answer. A node's second refill no
longer ends on the grant of its first. Both decisions move the sweeps' schedules.
A pin found before them turns the three variants on with `ranges_as_found`, the
one place where the batch's other parts add theirs. The pins that moved are
repaired by the batch's one audit.

**2026-12-23, Stage D, checks for runs with moves and removals (D-216, D-217).**
Check 13 asks two questions. The strict one is the one that it had: the new voter's
own log holds the round's target as the joint entry is traced. A scenario leaves it
out by name if a correct run fails it. One does so far, the walks of
`sim/returning.rs` in which a leader was made to stand still: 6 of 91,964 fail it. What a
scenario no longer sees without it is what #386 is about. The new one asks what the
voter's log took from its leader since the leader accepted the change. A cut under a
later term, or the replica's removal, does not fail it, and an answer from before the
change does not pass it. What a store took that is gone since counts until the leader
has heard a later one, or last that there is none.
Check 21 goes by the incarnation: a start with the one its node removed is a deletion
that did not last, and a start with another one is a new replica. A start must state
every replica its node has, which is check 23's to ask (D-211), and an install must
hold what its take held, which is check 24. Every test that runs the correct node over
seeds, and has it pass these checks, prints how often they had something to judge,
but for those that D-216 names.
The node's clean-up of old snapshot versions now lists the directories before it
reads the record, and it empties only what is older than the take it runs behind, or
than an install after that take.
That moves some of the sweeps' schedules. A pin found before it runs as it was
found with `node_as_found`, and the pins that moved are repaired by the batch's
one audit. An entry of an old core could still apply under an install's switch
(#225), and check 24 fails a run where that changes what the install leaves. D-220
keeps every job of the range out of the switch.
**2026-12-23, Stage D, a node crashes at its collection (D-167, #313).** The
engine traces a collection's `RangeRemoved` itself, at the switch that makes the
deletion durable, and no longer the node after the engine has cleaned up. So a
crash leaves a removal with no record only inside that switch. The mark that the
next start states says so then, and checks 8 and 23 read it there. Shape (c) of
the directed moves is `sim/move/collecting.rs`: node 3 crashes within 5 ms of its
removal, once cut off through the move and once connected. `RemovalNotDurable`,
bit 21, does not sync the deletion, and check 21 catches it on about half of the
runs. Two shapes of `sim/collection.rs` crash a node inside the switch. A node
holds the span of a replica while it collects it, so that a split's apply never
finds one that the trace says is gone. The record alone moved: 35,300 whole traces
are the base's without it. No sweep draws a crash at a collection yet.
**2026-12-23, Stage D, an install and the jobs of its range (D-220, #225).** The
engine numbers an install when it is asked for it and switches tens of
milliseconds later. What the node's `apply` task wrote between lay over the
snapshot: a delete that the replaced replica had left there took a key that the
snapshot has again (seed 2047 of the node sweep). Only a split, a change of voters
and a registration were kept out of the switch. The task now holds an entry's range
from before it asks whether the entry is applied already until the apply has ended,
and so for a take and a record. After a wait it asks again. The host's table has the
installed descriptor from the switch on, and check 8 names a right half whose split
comes in the trace after the switch that removed its keys. That closes the four
routes of #225, but for what a crash cuts out of the trace. The node, the membership
and the sharded sweep print how often either side waited. In 1,000 seeds of each none
did, and in 10,000 of the sharded sweep five jobs did, 117 ms on average. The table
alone moves runs: 96 of 1,000 of the sharded sweep and 20 of 1,000 of the split
scenario, each at the answer to a request for a range that the node does not hold. A
pin found before the decision turns `JobsRunInsideTheSwitch` on with `node_as_found`.

**2026-12-23, Stage D, a range that comes back to a node (D-211).** Before a
node deletes its replica of a range it keeps three numbers outside the engine:
the generation of the answer that told it that it is out, and its replica's last
term and vote. It makes no replica of the range from an older state, and the new
one goes on in that term. The numbers stay when the range comes back. A leader
gives such an answer only after a round, and never by its lease. Without this a
node that was fed an old checkpoint after its removal was a voter of the old
configuration again, and helped to elect a leader without a committed entry
(#346). Check 23 holds each node to what it kept, and three variants leave the
parts out. Where a split that the log brings again makes no right half for that
reason, the exception of #220 takes the voter for one that cannot vote. Beside the
directed runs, the node's membership sweep gives a range back where a change of its
voters was lost and is asked again. The sharded sweep draws no move yet.

**2026-12-23, Stage D, a split that finds its right half there (D-214, #248).** A
node that lost its store gets a configured range back by its log, and that range's
right half can reach it first. The split's apply then made the right half a second
time, or removed its keys. It now looks there first for the right half, or for a
range that it has split into since, and leaves what it finds. An install into a
placeholder asks the overlap rule once more right before its switch, and the two
wait for each other. Check 8 takes a voter that applied a split beside a part of
its right half for an installed voter, and the exception of #220 takes it for one
that cannot vote. The node and the sharded sweep print how often a split finds
something there. In 1,000 seeds of each it never did, and none of 4,100 whole
traces moved. The 20 pins that run as D-195 found them turn
`SplitIgnoresHeldRightHalf` on with `ranges_as_found`. The other 26 pins of
`sim/tests/node.rs` and `sim/tests/shard.rs` run with the rule. Two holes on such
a node stay open. The parent's replay writes its old values over the right half's
newer ones (#248, window 2). And an earlier split of the parent, or a change of its
voters below the split, gives the parent a descriptor over the right half's keys. A
later snapshot of the parent then removes them.

**2026-12-23, Stage D, a node deletes the replica of a range that dropped it (D-166,
#312).** A node that hears no leader of a range for ten election timeouts asks the voters
that meta names whether the range dropped it. Only the leader answers, once a round has a
majority. It refuses a node that its configuration in force or its change in flight names,
and a change takes back the questions that wait. A descriptor that leaves the node out is
proof at a later generation than the replica's own, or where it is the very same one.
Check 14 holds each answer to what the leader held, and `CollectionAnswersNamedAsker` is
its variant. SHARD.md §10 has twenty-eight variants with it and D-211's three. A node
traces where it holds a core to delete it and where it lets it go, and the election timer
check exempts that hold, if something ends it. The timer check and the majority rule read every server of a run
now. Both are asked of runs in which nodes delete replicas: the membership sweep on the
node, with 8,694 removals in 1,000 seeds, and the directed runs of `sim/collection.rs`.

**2026-12-23, Stage D, the checks a move needs (D-174, D-186, D-187, D-218).**
The election timer check asks only a replica that may campaign under its own
configuration in force, and none whose node removed it. The sharded and node
sweeps print how many it skipped for either reason. The majority rule reads each
server under its own configuration and asks what an election asks. It reads what
configuration placed by range and node. Check 8 no longer asks a node for a
right half it removed, and asks again for one that a move put back. It asks each
start as it stood, of every split, also of one that is traced later, and it
keeps what a start had stated when a crash cut it. The membership sweep on the
node asks the first two of replicas that their nodes removed (D-166). The sharded
sweep changes no range's voters and removes no replica until it draws moves, so
there they answer as they did, and check 8's waits are the same. Check 21 failed a
start that states a replica whose creation a crash cut, and D-216 has settled that.
#320 has to be settled before that sweep draws moves: the majority rule counts two
voters that have no address of each other as a majority.

**2026-12-23, Stage D, the acknowledging placeholder (D-170).**
`PlaceholderAcknowledges` answers an append it has nowhere to put as matched.
On every seed of shape (a) the hold's write is then answered with one voter's
log behind it, check 3 fails at the first commit that counts node 4, and
check 13 at the joint entry before it. The arm shares the correct run of
D-168's test. SHARD.md §12 no longer asks for a dropped chunk beside a
delivered append in this variant's run. `JointBeforeCaughtUp`'s run is the one
that reaches it, and §10 says so.

**2026-12-23, Stage D, the early joint entry (D-169).** `JointBeforeCaughtUp`
appends the joint entry in the step that accepts a change, before the new
server has caught up. It is a field of the core's configuration, set in one
place, and only the vote is early: the leader feeds the new voter as any
other. On every seed of shape (a) check 13 fails on it, the hold keeps X's
snapshot from node 4, and the hold's write stays unanswered. The Raft checks
are compared over the move's runs as the range layer's are, in pieces against
whole. Check 13 can fail a correct run in which a leader that was replaced ends
its round late. No run here reaches that. It has to be settled before moves join
the sharded sweep. D-216 has a scenario leave out the question that such a run fails.

**2026-12-23, Stage D, the replication factor through a move (D-168).**
`sim/move.rs` holds its first directed move, shape (a). A stayer crashes the
moment node 3 is out, and on every seed the range still takes a write through
node 4. `RemoveBeforeCaughtUp` fails check 15 on every seed, and leaves that
write unanswered on every seed. The sharded sweep folds check 15 too, but it
draws no move yet. The directed runs that place replicas ask it as well, D-180's
and the install scenario's among them. D-168, D-169 and D-170 land before #312
is rebuilt.

**2026-12-23, Stage D, placeholders without a route (D-180).** A node with no replica of
a range and no address for its leader sends its rejection back to the sender of the
append. The leader then stops registering reads that the node could never confirm, and
opens a snapshot stream to it. Nothing is learned from the rejection, and the stream takes
no receive slot until range 0 has named the leader. Where a route exists nothing moves:
21 scenarios gave the same traces on 1,000 seeds each. Seed 833 of the ordinary sharded
sweep passes with this on the Stage D stack, and its pin lands with that sweep.

**2026-12-23, undecided histories (D-204, #92).** A run whose history search ran out of
its budget is neither a catch nor a pass. A test that claims that a variant is not caught
now fails if one of its runs was undecided, and names it. What a sweep's inputs say is
printed after the last of them, in input order, from the thread that ran the sweep.

**2026-12-23, panics in a sweep (D-198, #234).** A panic that escapes a sweep names its
input, its simulation's seed and what it said, in input order. The first five leave
their traces, and the lowest input's panic reaches the test. Inputs take the locks they
share through `tally`. A malformed `ANANKE_SEEDS`, `ANANKE_RELEASED_SEEDS` or
`ANANKE_DEEP_SEEDS` stops the run instead of selecting another count.

**2026-12-23, Stage D, a node without the range answers a client (D-195, #276).** A node
that holds no replica of a range now answers a client's request for it at receipt, and
the client moves past that node by the rules K1 to K6. Whether a write goes on is asked
only at such a refusal. A late copy that the network brings can still have a write applied
twice, on some schedules where the client before this change applied it at most once. The
entry gives the schedules. They wait for client sessions (#21), and the directed test of one
goes red the day sessions close it.

**2026-12-23, how a change is checked (D-154, D-197, D-199, D-202, D-205, D-206).** CI on a pull
request's exact head is the gate. The premerge's 1000 seeds and the nightly's 10 000 run on
GitHub on that head before it merges (`nightly.yml`, `tier=both`, D-154). The tests are divided
over its jobs by their measured time, and all the jobs run at once. The first such run took 46
minutes, and the last one before it took 60 (D-206). CI and these tiers run the sweeps in the
`sweep` profile, release with debug assertions and overflow checks on (D-197, D-205). Once a day
the gate's 20 seeds also run on main without optimization (D-206). CI's test groups run at once,
and one CI run is 6 to 10 minutes of work instead of 33 to 45 (D-205). The linearizability
checker verifies each order that its search finds (D-199).

**2026-12-20, Stage D, split coverage (D-190).** The node sweep counts live
snapshot installs on split halves separately from checkpoint records emitted at
restart. At the premerge tier, 850 of 1,000 seeds reached a live install.

**2026-12-20, Stage D, snapshot membership (#235).** A node records the effective
configuration of the core restored by a snapshot install before reporting recovery.
The membership workload distinguishes that statement from a completed change.
On seeds 0–15, 48, 292, 374 and 519 the trace changed by 161 installed
configuration records: eight joiner installs on every seed, and one retained voter
on seed 374, whose voters had not changed. So the four historical #235 seeds no
longer reach a retained voter's stale membership on main. All other timed records
and driver draws matched main.

**2026-12-20, system range IDs (#212).** The server and simulator use
`RangeId::is_system` to distinguish system ranges from user ranges. The re-seed
fixture names the root and meta ranges explicitly because it expects those two to
recover from the log.

**2026-12-20, real environment task panics (D-200, #112).** Both constructors
abort the process if a spawned task panics. The child-process tests check SIGABRT,
the original panic and the task identity for an initial poll, a later poll and
a panic during cancellation. The simulator still propagates the panic to its caller.

**2026-12-19, Stage D, re-add window (D-165).** The sharded checker
tracks retired incarnations and each leader's readmissions. Its test
distinguishes all three creation policies across restart at twenty seeds.
The delayed-answer pin awaits a re-add in the move sweep.

**2026-12-19, Stage D, incoming voters (D-164).** The membership sweep
checks each incoming voter's completed catch-up round and replayed log at
the joint entry. The four-node move scenario checks its snapshot-fed voter
the same way.

**2026-12-19, Stage D, one-replica moves (D-163).** The operator sends a
generation-checked replacement and reads the outcome from the range leader.
A four-node test loses the first change in a leader crash and completes a
second after the heal. Returning to the former voter waits for collection.

**2026-12-19, Stage D, collection checks (D-162).** Check 14 requires a
descriptor excluding a collected node, of a higher generation or its own, and
its leader's answer (D-166), or the preceding
merge for a merged replica. Check 21 checks for a deleted replica returning
after restart. Both are included in the incremental and whole-trace verdicts.

**2026-12-19, Stage D, Q31 (D-161).** The operator can read a moved range's
applied descriptor from its leader after the bootstrap nodes go down. The
five-node registration scenario checks the final voters, generation and
follower’s leader hint. This read supplies evidence for the move and collection.

**2026-12-19, Stage D, Q6 (D-160).** A user range's final configuration
advances its stored descriptor and sends its new voters and generation to
meta. The five-node test checks the record after two moves. Check 18
checks the transition against the committed configuration.

**2026-12-19, Stage D, Q8 (D-159).** Range 0 accepts node registrations and
drain requests. The Raft and snapshot senders resolve a newly added peer
through its root record. The registration tests cover a full bootstrap
restart and a learner reached from a leader that joined after bootstrap.
Move completion, collection and the policy that drains replicas follow.

- **Phase 3, Stage D, Q23 (D-158).** The leader waits for its first apply before
  accepting a membership change. Check 22 verifies the leader's own-term
  apply at acceptance. The 20-seed comparison covered all 322 acceptances in
  the two membership scenarios. The committed no-op awaiting apply has a
  directed test. The next Stage D work includes range 0's node records and
  moves by joint consensus (SHARD.md §12).

- **Phase 3, Raft snapshot boundary (#230, D-157).** AppendEntries checks the
  sender's term at the last included index before acknowledging the request or
  using its suffix. Sharded seed 13 reaches a live install with a snapshot term
  above the receiver's current term. D-157 records what the sweeps exercised.

- **Phase 3, Stage C, S13 PR-H (#301, 2026-12-19).** The exit review is PROPOSED D-149.
  Its last code-bearing main is `cb35ff5` (#293). #294 brought in J (#286, D-155)
  and I (#288, D-150). #290 covers replay of the held network inbox after K.
  On that main, CI, premerge and nightly #235 passed the same 910 cases. The
  premerge took 1 894 s (#302). Group 4 of nightly #234 lost its runner on
  December 17 and passed on December 19 when retried alone. D-149 §3
  distinguishes CI on the PR heads from the subsequent checks of the merges.
  The installed-voter deadline remains a measurement (#220). The outstanding
  Stage D coverage question is #297. See #162, #219 and D-149 §§9–10 before
  tagging. The tag waits for PR-H to merge and the nightly to pass on that tree.
- S13 PR-K (#269, PROPOSED D-151) covers the host's install hold on restoration, a
  switch that finds no span, and abandonment. Two directed sharded traces cover a
  superseded retry and an id grant still in flight at refusal. A simulated server
  receives two datagrams during startup and retains a distinct receipt stamp for each.
  D-151 records the isolated mutations that each test caught.
- D-143 (2026-11-16), one scratch commit on `integ-final` off #259's pushed tip b635f4e: the owner's ruling
  after #259's 10k nightly failed seed 781 under `ReadCheckAtReceiptOnly` by D-092's check, a defect of
  the harness's asker and not of the system. `sim/shard.rs`'s `split_admin` reads no answer queued before
  an ask as that ask's answer, asks from its first `NoRangeId` until D-092's bound past the later of the
  last fault's heal (on the admins' clock) and that refusal and one wait, and once refused waits
  `SPLIT_RETRY` for an answer before it asks anew; amends D-131, whose entry carries the note. Seven
  choices the ruling leaves open are PROPOSED in D-143 §3. Six directed tests of the asker, and the correct
  sweep and `RefillNotResent`'s test assert that no unanswered asker stopped before its window closed. Seed
  1314's pin is re-pinned on seed 448, on the sweep's own schedule; 18925's is re-read, its mechanism held
  by a directed test its review found missing. Measured: the
  correct sharded sweep 0 of 10 000 on both schedules; `ReadCheckAtReceiptOnly` 599 of 1 000, every one
  at serving, and seed 781 passes; `RefillNotResent` 451 of 1 000 (173 before); `RefusedAfterRefill` 7
  (8). `RefillNotResent`'s row re-weighed into shard 5, 2461.0. #260 (`meta_sender`) is not part of it.
  Pushed as d3d6bab, #259's head, and merged with #259 at 7d18b03 (2026-11-16).
- Stage C integration, the rulings commit (2026-11-15): **D-139** records the owner's rulings of 2026-11-14 (D-093 and D-092 answered A, D-107 read as R, D-092 to D-132 approved as built but for the open questions), and approved headings and 1 241 comment lines in 49 files drop PROPOSED, the entries then in flight and the open questions keeping it; D-108, which the ruling names bare among the open questions, keeps PROPOSED whole until the owner says whether only Stage D's question 1 is meant; **D-142** (the ruling of 2026-11-15, seed 1137) follows D-141, its row in shard 3. Pushed as b635f4e on #259's branch, and merged with #259 at 7d18b03 (2026-11-16).
- Stage C integration (2026-11-15), branch `integ-stage-c-2026-11-15` off `main` at 3030e34: one tree
  holding #242, #253, #246, #247, #237, #238, #240, #254, #244, #239, #249, #251, #243 and #252,
  and in a second round the updated tips of #240, #249 and #243 and #255 (D-118, D-121, D-124 to
  D-127, D-133, D-135 to D-138, D-140 and D-141, with #247's corrections to D-134, which merged in
  #236; D-139 and D-142 stay reserved for later commits, the owner's rulings of 2026-11-14 and
  2026-11-15, and the footer reads D-143). Variant bits made unique, each renumbered entry saying
  so: node bit 52 stays D-133's `SplitAppliesInsideTheSwitch`, D-126's `SwitchForgetsLateApplies`
  moves to 53, D-138's `ReplayedRangeRefusesItsSplit` to 54 and D-127's `SilentWhileInstalling` to
  55 (`NodeVariant::BUGS` 56); range bit 11 stays D-137's `RefusedAfterRefill`, D-140's
  `SplitLeavesGap` moves to 12 and D-141's `RestartDropsRightHalves` to 13 (`RangeVariant::BUGS`
  14). D-127's answers moved every node schedule under the other PRs' new pins, so each was
  re-audited by search on the integrated tree:
  D-118's seed 91 is seed 12 and seed 358 an absence; D-121's 76, 69 and 105 are 137, 189 and 32,
  and 300 an absence; D-133's 13283 (not searched), D-134's 16725 (its own pin now) and D-137's
  1032 are absences on both of the sharded sweep's schedules (for 13283, which draws no shape,
  the two are one). D-127's 1314 and 73 and D-137's 992 under its instrument and 1248 hold on
  the shaped schedule, and each asserts its situation absent from the sweep's schedule (D-135's
  `absent_from_the_sweep`, restored at the finish after the verifiers found it removed on a false
  premise). D-133's directed test reads D-126's restatement rule. D-118's, D-136's and D-140's
  rates are re-measured on the integrated tree and noted in each entry. The nightly table is the union, rebalanced off shard 1 (#233). Round 2: #240's tip
  tightens seed 18925's predicate (an absence on both schedules here); #249's keeps past the
  snapshot only over a store below it at the numbering, and its docs' seed 13283 reaches the late
  job on neither schedule of the integrated tree (probed); #243's bounds D-127 Q1's recommendation
  and seed 6773's pin asks the checks `check` hides, D-141's clause among them here; #255's pin and
  planting run on seed 2388 with D-127's move, its row went into shard 4 (2418.6 -> 2452.1), and
  on the integrated tree its instrument is caught on 7 of 20 and 44 of 100, the sharded sweep at
  1 000 passes with both coverage assertions (182 and 24 seeds), and the node sweep at 1 000 passes.
  **Issues the merge closes:** a820ee1 (#239) says "Closes #225", so #225 closes when the merge
  reaches `main`, though D-133 §5's routes stay open. Reopen it then, or move its open routes to an
  issue of their own (D-133 §7, question 6). (It was reopened on 2026-11-16, and D-220 has closed
  those routes since.) 1d10694 (#238) says "Closes #167", deliberately: #167
  closes once the correct node is green at ten thousand, and the merge waits for that nightly.
  **Found and not fixed, blocking the ten thousand:** seed 1137 of the sharded sweep's own schedule
  fails the correct system on the meta convergence bound. Range 51, a right half, has one able
  voter (node 2), one placeholder stuck `ParentPastTheSplit(216)` (node 1) and one quarantined
  replica (node 3, re-seeded, its quarantine taken from range 2 by D-130), and #220's exception does
  not excuse that. D-127's own sweep runs the shaped schedule, where 1137 passes, and D-135's ten
  thousand ran without D-127's answers, so it takes both. Widening the exception is the owner's
  ruling (D-135 §5's note). **Ruled 2026-11-15 (D-142, the owner's):** in #220's
  exception alone, and until #220 is fixed, a replica quarantined under D-130 counts as a voter that
  cannot vote. Read narrowly: only a replica D-130's rule quarantined (made by a split's apply on a
  quarantined replica of its parent), and only where the voters able to vote and the placeholders
  are a majority. A replica quarantined by its own re-seed or by D-109's install keeps the range
  asked; counting it is put to the owner in D-142. Seed 1137 passes and is pinned on the sweep's
  schedule; on D-142's own tree the correct sharded sweep passes all 10 000, the reading newly
  excusing 20 descriptors on 16 seeds, of which only 1137's range 51 was never named. D-141's
  question (S8 (c)) stays open. Built off c3723c9 (branch `r220-scratch`) and carried here after
  round 2: D-142 after D-141, its nightly row into the integrated table's lightest shard, shard 3
  (2428.6 -> 2428.8). Pushed on #259's branch, the integration as 8f9b146 and D-142 in the rulings
  commit b635f4e, and merged with #259 at 7d18b03 (2026-11-16), which marked the fifteen PRs merged.
- Branch `phase-3-stage-c-right-half-clause` (2026-11-15), off 8760c49 (#236), **PROPOSED D-141,
  #162's S8 (c), the clause half.** Check 8's right half's clause under the owner's reading R of
  D-107 (2026-11-14): R owed from a voter's apply of the split and kept across its restarts, from a
  restatement past the split only where no install had put the voter's P there when it was restated,
  and from an installed voter's holding R. Asserted beside the node sweep's and the sharded sweep's
  verdicts, not in `Checker::verdict`; the correct system trips it on none of the sharded sweep's
  10 000 seeds or the node sweep's first 1 000. Instrument `RestartDropsRightHalves` (range bit 13
  since the Stage C integration, 11 on the branch; outside §10's count), caught on 10 of 20 and 52
  of 100 compared node seeds; the correct node's fold-by-fold test is its pair. The sharded sweep
  asserts that reading R was reached where it differs from §8's reading. The installed voter's
  bound is built, measured and printed and **not asserted**: the correct system fails a 5.632 s
  bound on 117 of 10 000 sharded seeds, all #220's wedge, so it is the owner's question (D-141,
  option (a) recommended). `PlaceholderAnswersNothing` was built and removed. Review F1 to F8
  fixed in place. Second review (round 3): an installed voter that holds R at a restatement owes
  it from there (S1), and T1 to T3 fixed; S2 and S3 filed as #256.
- Branch `phase-3-stage-c-liveness-split-halves` (2026-11-14), off `main` at c5cd18d, PROPOSED
  **D-121** (footer stays D-133), **#148's remainder after #216**: `Report::liveness`, which
  `check()` asks of the node sweep and every run but `sim/shard.rs`'s, now follows the splits as
  D-113 §5's reading does there. A key is asked on the majority of the range serving it at the
  run's end; each range a split cut is read from its first post-heal write in the history, a half
  whose writes all stayed pending the wedge; and D-076's reading from the heal over the starting
  map stays, asked first and unchanged (renamed `writes_after_heal_by_starting_range`), so no run
  it failed passes. Both readings now key a write by the range serving its key when it completed,
  as D-102 keyed the exemption: read at the end, a right half born after the heal was passed on
  its parent's completion. Measured in release, each run once under both readings: no verdict
  moved on the correct node (seeds 0 to 499, 777 live halves, worst 721 ms from its first write),
  `SharedSnapshotDir` (0 to 299, 73 of 150 uniform failing either way) or `sim/shard.rs` (0 to 499),
  nor on the 32 other variants the node sweep runs (seeds 0 to 39 each, a spot check); no `check()`,
  no off-schedule attribution and no key's asking moved; `SharedSnapshotDir` leaves a half the
  starting map read live on 12 of 300, each also a per-key catch, and on 5 of them (69, 80, 257,
  277, 293) a half alone fails `liveness`'s per-range answer (`liveness_of_the_ranges`, the code
  `liveness` asks), which its sweep counts and asserts from the ten thousand; the other 7 the
  reading from the heal already fails on another range (seed 76's range 5). Read from the heal the
  correct node would fail seeds 105, 225 and 300, and from the invocations seed 300.
  Pinned: seed 76 under `SharedSnapshotDir` (the keying: the wedged half beside a live sibling),
  seed 69 under it (the per-range answer failed by a half alone, which fails with the halves not
  asked) and seeds 105 and 300 of the correct node (the clock); eight hand-built cases; ten plants
  each caught. Three nightly rows, shard 4. **From the review**: the keying by completion also
  passes a left half D-113's arm failed (a parent's completion before the split of a key its right
  half serves later), named in D-121 with a hand-built pair and asked of the owner, recommended
  taken (D-102's rule); no sharded run reaches it (17 variants, seeds 0 to 59, and the correct
  sweep's 0 to 499). Refs #148, not closed: a half that proposes nothing is in no reading (#197).
- Branch `phase-3-stage-c-resend-bound` (2026-11-14), off c5cd18d, **PROPOSED D-127** (footer D-133
  unchanged), Closes #120: **the node's resend bound was tripped by receivers that held the chunk.**
  Measured on c5cd18d, `sim/install.rs` gave up 21 streams on 14 of 32 seeds with every receiver up,
  each while the receiver's `snapshot` task was making an install (its own or another range's) and
  answering nothing; since D-109 that, not #120's pending window, is what tripped there, and the
  pending window is what trips on the raft sweep's live installs. The node now answers every chunk
  it holds: `Waiting` while a stream's install is pending, and from the `net` task while the
  `snapshot` task makes an install; and an answer counts from when it reaches the sender's node,
  not when it is read (one of the 21 was given up with its answer queued). After: no stream given
  up on those 32 seeds, longest resend run 3; `CHUNK_RESENDS` stays 4. New trace event
  `RaftSnapshotGaveUp`, asserted absent by `sim/install.rs`; new variant `SilentWhileInstalling`
  (node bit 55 since the Stage C integration, 52 on the branch), caught there on 16 of 32 seeds; one nightly row. **The answers moved every node
  schedule, and 26 pins with them** (none a correct-system failure): each was re-audited, twelve
  moved to a seed that carries the shape (463 -> 1068, 3291 -> 9699, 3870/5303 -> 9535,
  2097 -> 329, 9 -> 68, 992 -> 1314, 16725 -> 73, 45 -> 2388 with `RIGHT_HALF_PINNED`,
  219 -> 522, 12/76 -> 204/8, 613 -> 145, check 16's 48/66 -> 12/20; 633's hold -> 89, beside
  633's absence; the membership shape -> seed 1972), the rest the absence with its reason; the
  table is in D-127, the rows in `scripts/nightly-shards.txt`. **The shard scenario's plain
  schedule failed the correct system on seeds 2147 and 6773** (both passing on c5cd18d and on the
  shaped schedule the sweep runs for them; review F1). 2147 was the pre-vote check's: it read a
  refused replica's lost term against an install decided inside the isolation and traced after it.
  Fixed (`Report::created_term_by`, a unit test that the reading before fails, seed 2147's pin). 6773
  is the per-key liveness reading counting a write truncated by an election, which one try leaves
  open for ever, on a live range: **D-127 Q1 asks the owner** whether such a write is evidence
  (recommended: not where the range serving its key completed a write called after it, so a range
  in churn that completes nothing still fails; not built, its plants named; second review F1);
  seed 6773's pin holds the shape and today's verdict until the ruling, and asserts the checks
  after the write bound directly (#250).
- Branch `phase-3-stage-c-replayed-range-split` (2026-11-14), off c5cd18d (`main`), PROPOSED **D-138**
  (footer D-139; D-133 to D-137 are other open branches'), Closes #199: **a correct-server state
  machine safety failure**, a re-seeded node refusing the split of a user range its log brought back,
  which holds no descriptor, while every other replica takes it. The split's apply on a replica with
  no descriptor now applies from the descriptor configuration names, the index-0 one its replay
  implies (SHARD.md §2, D-098's precedent), and makes the right half as a first apply does. Where that
  descriptor comes from is put to the owner (D-138 §3: at the split, built; not at the re-seed, which
  would undo D-128's order and its tests). The pair is `ReplayedRangeRefusesItsSplit` (node bit 54 since the Stage C integration, 52 on the branch) on
  `reseed::run_split_of_a_replayed_range`, caught by state machine safety on 20 of 20, beside a
  directed test of the correct node on the binary's 200 and a unit test of `ServerApplier::split`. On
  this tree the `reseed` binary at `ANANKE_SEEDS=1000` passes, 18 of 18, and the sharded sweep at
  10 000 seeds passes with 0 failures. Not closed, named in D-138 §5 and reached on no seed: a right half
  installed beside such a replica before it replays to the split. The premerge has not run.
- Branch `phase-3-stage-c-restart-over-installed` (2026-11-14), off c5cd18d (`main`), **PROPOSED
  D-126** (footer D-133), Closes #113. The issue's failure, the re-seed shape with a second restart
  failing "an apply through 389 names index 384", is not reproduced by search: on this tree no gap
  and no server failure over seeds 0 to 999 of the recipe (`reseed::run_restarted_again`), and on the
  issue's own tree, 64ace84, none over 0 to 299, seed 26 included. Its numbers point at a path still
  open: a job the replaced core queued before a live install's hold, landing after the switch. Its
  record compacts the new replica past the applied watermark, and D-086's restatement at `Switched`
  takes the `apply` task and the store back below what it applied. Fixed: a compaction carries the
  watermark with it (`Cores::step`), and the restatement takes nothing back (`kept_past_the_switch`).
  New node variant `SwitchForgetsLateApplies` (bit 53 since the Stage C integration, 52 on the
  branch; the shape's fourth), paired as units in `round` and `server`, since no sweep reaches the
  late job at its tiers (0 of 8 892 snapshots, each read from its install's hold,
  `reseed::late_applies`; seed 13283 of the sharded sweep, past the nightly's range, does). The
  recipe is pinned on seed 26, not swept: over the
  tier its longest trace is 397 564 of the runaway cap's 400 000, and seed 344 passes it. Its review
  (2026-11-15) found the `snapshot` task's own restatement in `finish` still took back a late job
  that applies while `install_spans` is in flight (F1): it moves only up now, paired through a test
  seam after the switch, and the restatement at `Switched` is held at its two call sites (F2). Left
  open and asked of the owner (D-126 §7, §8): a late job's entries at or below the snapshot,
  landing in that window, are applied again over the installed state, and one in flight across the
  restatement is refused and fails the range; the recommendation is #225's exclusion widened to
  every apply of the range (built since: D-220). A second review (2026-11-15) found the keep in `finish` rested on
  D-132's second re-check, which `InstallReplacesCopiedSpan` skips, so under that variant it kept
  an index the switch had overwritten (N1): `finish` now keeps only where the store stood below
  the snapshot at the numbering, every store on the correct node, held by a directed test; and the
  docs now say the window fails the range too (N2) and that seed 13283 reaches the late job (N3).
- Branch `phase-3-stage-c-install-split-exclusion` (2026-11-14), off 0d67f99 (S11's tip, #228, with
  #226), **PROPOSED D-133**, Refs #225 (not closed): **route 1 of #225, a correct-server data loss and a double
  apply**, a split's apply landing between an install's numbering and its switch (seed 13283 of the
  sharded sweep, past the nightly's range). A range's install and its split's apply now exclude each
  other through `install::SwitchOrSplit`: the switch holds the range from D-132's re-check to the host's
  `Switched`, where the applied index is restated, and the split holds the parent from its descriptor's
  read to both halves in the table. Held only to the switch, seed 13283 still failed, 168 applied
  between the switch and `Switched` and again after it, so the hold runs to `Switched`. The pair is
  `SplitAppliesInsideTheSwitch` (node bit 52), caught by check 8's install clause on a directed test of
  four cases and on seed 13283's pin. Route 2 (#215's related window, a placeholder admitted before the
  host steps `Switched`) is not closed: no split's apply is on it; a directed test asserts it open and
  it needs an issue of its own. Non-split entries applied inside the switch are named in D-133 §5.
  PR #239's review: "Closes #225" would have closed the only record of route 2, of #225's audit routes
  1 to 3 for every apply but a split's and of its route 4 (check 8's install clause), so the branch now
  says "Refs #225"; a820ee1's own message still says "Closes #225" (D-133 §7, question 6). D-133 §5 names
  each audit route as this tree leaves it, §6 gives the 10 000-seed sweep and seeds 10 000 to 19 999,
  and §7 asks whether the hold is widened to every job of the range, as the audit proposes. It is
  since D-220, which closes route 2 and the audit's routes too.
- Branch `phase-3-stage-c-check19-tiling` (2026-11-15), off 8760c49 (#236), **PROPOSED D-140**, #162's
  S7, on the owner's ruling of 2026-11-14 on D-093 (option A): check 19, the ranges tile the keyspace, as a
  fold of the range layer's checker (`invariants::Tiling`), asked last by its verdict; the keyspace is the
  union of the bootstrap's spans and a range's latest value the one at the highest index of check 7's map.
  Its instrument `SplitLeavesGap` (outside §10's count) writes a split's right half one key short; check 19
  trips on exactly the seeds a split took effect on, under the per-fold equivalence test on the node sweep
  and on the sharded sweep, at every tier; check 18's split clause sees the same apply, which D-093 missed.
  The correct node sweep passes seeds 0 to 999; the sharded sweep's ten thousand ran beside the gate and
  the commit says what they reported. Two nightly rows, into shards 4 and 3. After its review: the sharded
  half asserts the gap's words and that checks 18 and 19 alone are in violation; a merged range comes back
  only at a value above its `Subsume` index; a non-voter's apply of a split ahead of every voter would trip
  the gap clause on the correct system, which Stage C cannot reach and D-140's question 6 puts to the owner.
- Branch `phase-3-stage-c-d092-run-and-effect` (2026-11-14), off 0d67f99 (S11's tip, #228, which
  carries #226), **PROPOSED D-137**, Closes #222: the two halves of D-092's per-seed assertion #216's
  review found unasked. Check 18 compares the run: each start states the run nonce it drew on
  `RangesRestated`, `SplitLineage` holds the run each term's leader took office in, and a split's
  right half has to lie in a block granted to that run, not only that node; a leader with no run
  stated is the clause's own violation. `IdBlockResumed` on the sharded sweep is caught by check 18
  on 61 of 100 and 8 of the gate's 20 (42 and 4 before), 28 and 6 of them by the run's words; on the
  node sweep fold by fold on 85 of 100, 40 by the run's. D-092's retry has to take effect: an asked
  asker's answer must come with its split applied, or be a `KeyOutsideSpan` the trace shows true
  because another split of the range left the key outside (`Report::split_fate`), read on the
  asker's own clock (`RunHeader::node_time`, new). Both readings came from the correct sweep's first
  ten thousand under this check, 19 seeds failed by the check's defects: 17 by comparing the asker's
  skewed clock with the records' global time (seed 1248 pinned), 2 by a split another split
  superseded (seed 1032 pinned). The pair is `RefusedAfterRefill` (range bit 11, an instrument), a
  node that refuses every split `NotLive` once its refill lands: 7 of 1 000 seeds caught, each passed
  by the old reading, asserted at the thousand (D-061), seed 992's pin under it at every tier.
  `RefillNotResent` is unchanged, 32 of 100 and 8 of 20, all with no answer. The correct sharded
  sweep passes 10 000 seeds, 0 fail, its shapes' figures D-131's to the seed, so no schedule moved;
  the correct node sweep passes its 1 000. #254, merged through the integration's 8f9b146, reached `main`
  with #259 at 7d18b03 (2026-11-16).
- Branch `phase-3-stage-c-meta-reorder` (2026-11-14), off 0d67f99 (S11's tip, #228, carrying #226),
  **PROPOSED D-135, #162's S12.** `Fault::MetaReorder` on `sim/shard.rs`, stream `meta-reorder`, one
  on every seed that draws a shape, in the first half of the faults: a range that can split twice, led
  off the meta range's leader's node, is split with its leader's link to that node blocked one way for
  `META_REORDER_HOLD` (700 ms, measured: the second split's update applies at median 366 ms, 298 of
  383 within it at a thousand seeds); its left half's lead goes to the third node, which splits it
  again over an open link, so the first split's update reaches meta after the second's. Fired on 482
  and reordered meta on 293 of 1 000 seeds, both asserted at every tier; the correct system passes
  10 000 seeds under it. `MetaOverwritesByArrival`
  under it: check 16 on 351 of 1 000 (68 before), on every reordered seed, now asserted at every tier;
  the meta convergence bound on 29 of 1 000 (12 before), asserted over the thousand. A fold-by-fold row
  for check 16 on the sharded sweep's trace, 30 of 100. Pins: the plain schedule's fifteen did not
  move; seed 16725 still reaches its situation; 707, 5620, 992 and 18925 run `Schedule::shaped`, the
  schedule they were found on, with their situations asserted absent from the sweep's. After #240's
  review: seed 18925's absence names its own situation (it named 992's, false on either schedule),
  and each of the four asserts its predicate true on its shaped run first; the hold's effect is
  asserted over the thousand, a first's update after the second's on more than half the seeds meta
  applied the second's on (293 of 383; with the block taken out 3 of 38 at the hundred and 19 of 396
  at the thousand, where it fails); the reordered seeds are printed as well as counted. D-135 §9 asks
  the owner about both. After the second review: 18925's predicate also asks for the arm's asker's
  retry after its first `NoRangeId`, and D-135 §2's estimates are this tree's measures.

- Branch `phase-3-stage-c-snapshot-current-last-check` (2026-11-14), off 0d67f99 (S11's tip, #228,
  carrying #226), **PROPOSED D-118, #126 and #167**: the inbox carries the `net` task's receipt
  stamp, the node's restatement restates each record's `taken`, and `SnapshotWithoutCurrentLast` is
  caught on the node by state machine safety on 19 of 1 000 seeds (1.9 %, asserted from the
  thousand), with the correct node green at 1 000 and seeds 91 and 358 pinned. Four readers that
  counted `taken: true` as a take read `snapshot_takes_of` now, so a restated take is not counted.
  The review (2026-11-15): the correct node at 10 000 is the nightly's and has not run on the tip,
  so #167 closes only once it is green; `halves_installed` was a fifth reader of `taken: false` the
  entry left out, now named there and its documentation corrected.
- Branch `phase-3-stage-c-routing-print-utf8` (2026-11-14), off 0d67f99 (S11's tip, #228 with #226),
  **PROPOSED D-124**, Closes #168. A routing variant's first-violation print cut its verdict at byte
  200 and could panic inside a `§` or a `—`, failing the variant's test on a print, not on a check; it
  now cuts at 200 characters with `head`, through `first_violation`. Its unit test builds the three
  verdicts that put byte 200 inside either character and panics on the old cut (plant M1); a byte cut
  moved back to a boundary fails it too (M2). One `node` row in the nightly's shard 4. Nothing else
  moves.
- Branch `phase-3-stage-c-commit-majority-birth` (2026-11-14), off 0d67f99 (S11's tip, #228),
  **PROPOSED D-125** (footer stays D-133), Closes #105: `Checker::note_group` takes a group's
  first configuration from its first `RangeCreated` that names voters, falling back on `initial`,
  so a creation by a node outside the configuration is no birth. Latent on this tree, since no
  creation names no voters; three unit tests over hand-built records in both orders, each seen to
  fail under the old reading, and a fourth, after review, that a later creation naming other
  voters does not replace the birth, seen to fail under a plant that takes the last. The sharded
  sweep at 10 000 seeds fails none. Found beside it and
  filed as #235: an install on the node traces no `RaftConfig` for the configuration it puts in
  force.
- Branch `phase-3-stage-c-timers-abandoned-hold` (2026-11-14), off 0d67f99 (S11's tip, #228),
  **PROPOSED D-134**, Closes #227: the timer check exempted a live install's hold only where it
  ended in a switch, so a hold the node let go with no switch was measured as a running core (seed
  16725 of the sharded sweep). The node now traces that release, `RaftSnapshotReleased`, decided at
  the install's decision, and the replay holds the replica from the one to the other and resets its
  clock at the release, so a released replica must still campaign within its bound. Hand-built
  pair in `sim/raft.rs`; seed 16725's pin asserts `check()` beside its mechanism. No bound moved.
- Branch `phase-3-stage-c-workload-shapes` (2026-11-09), off aa5e46c (#224's tip), **PROPOSED D-131,
  #162's S11.** The workload's shapes on `sim/shard.rs`, each drawn from the seed: a split under a
  pending right-half write burst or pending right-half gets (`Load::WriteBurst`, `Load::ReadBurst`),
  a split while a client's cache names the parent (`Load::StaleCache`), a restart then a split from
  that node (`Fault::SplitFromRestarted`), and any split with load (`Load::Clients`). Each is shown
  reached on the correct system's trace and printed (ten thousand seeds: 4 873, 3 785, 4 242,
  3 673 and 9 947), and asserted at every tier; `Schedule::plain` is the schedule from before it, one
  seed in eight, and what every pin found on it runs, byte-identical. New variant
  `ReadCheckAtReceiptOnly` (bit 10), caught by check 9 at serving on 57 of 100 seeds. The re-homed
  variants fail for their named reasons at measured rates: `TrustStaleDescriptor` by check 9 on 100 of
  100 and linearizability on 28 of 1 000, `ApplyIgnoresSpan` by check 9 on 81 of 100 and check 10 on
  72 of 100, `IdBlockResumed` by check 18 on 42 of 100, `ClientIgnoresMismatch` by check 17 on 99 of
  100. Seed 707 was a defect of the log view (a replica's creation forgets the store it replaced),
  which moved seed 3870's variant catch to leader completeness; seed 992 a defect of the asker (asks
  anew after a silence behind `NoRangeId`). Seed 5620 was a correct-system data loss, an install's
  switch replacing the span the plan hosted before a split applied: D-132 fixes it, merged here, and
  the seed is pinned on the shaped schedule. The review found two more past the nightly's range, both
  of the harness: seed 16725, the stale-cache writer re-asking a write after a silence so that it
  applied twice and linearizability failed (a write now gets one try, as the sweep's own client does;
  pinned on the write asked once and its entry applied once), and seed 18925, an asker whose tries
  went on `NotLeader` bounces before its first `NoRangeId`, which D-092's check read as no answer (its
  first `NoRangeId` now starts the count again, the bound unchanged; pinned). With the writer fixed,
  seed 16725 fails `timers` instead: a core held for an install that ended with no switch, which the
  replay's exemption does not cover, left named in D-131 and not changed here. Owner questions in
  D-131. Merged as #228 at c5cd18d (2026-11-14).
- Branch `phase-3-stage-c-install-span-at-switch` (2026-11-09), off aa5e46c, PROPOSED **D-132**
  (footer D-133), merged locally into S11's branch above, Closes #215: **a correct-server data loss, an install
  replacing a span overlapping a right half the node already holds**, by two routes D-128 left
  open, a second stream's copy of configuration's span and a split applied through the log while
  a stream completes (seed 5620 of S11's sweep). An initialised replica's switch now replaces the
  host's descriptor's span, read after `open_span_source`, where seed 5620's split had landed and
  a read at the old place would have missed it, and the store is asked again there, so a snapshot
  at or below an entry applied meanwhile answers installed and is not switched. `Install::spans` is
  a copy the correct switch no longer reads, and `InstallWrongRangesSpans`'s doc says so. The pair
  is `InstallReplacesCopiedSpan` (node bit 51), caught by check 8's install clause on two directed
  tests through the task and on seed 5620's pin, which fails under the variant with the original
  words. On a scratch copy of S11's branch the fix passes its 10 000 seeds. Not closed, named in
  D-132 §5 and tracked by #225: a split's apply landing after the install is numbered, which seed
  13283 of S11's sweep reaches, past the nightly's range, with and without this fix; the switch
  removes the right half's keys and the store goes back from 168 to the snapshot's 167. #215's
  related window is unchanged and also #225's: a directed run removes the right half's key, and no
  sweep has reached this order. (D-133 has closed the first since, and D-220 the second.)
- Branch `phase-3-stage-c-right-half-quarantine` (2026-11-09), off 91a1946, the merge of the eight
  open Stage C PRs, **D-130**, the owner's ruling on #175 and Closes #223: a replica of a right half
  that a split's apply makes on a quarantined replica of its parent takes the quarantine, durable
  in the split's batch and stated `RaftReseeded` and `RaftRecovered { quarantined }` at its creation,
  and a restart restates it. Seeds 3870 and 5303, which lost committed entries, pass, and are pinned
  on the mechanism against `SplitLeavesQuarantineBehind` (bit 50) at every tier. At 10 000 seeds on
  the correct server: 0 fail, 4 883 replicas quarantined at a split's apply, 207 of them needed
  and 4 676 (95.8 %) not; right halves with no possible majority 909 against the base's 425, 464
  of them attributable. Seed 41 has two stores refused; seed 463 carries D-113's (b) where 986 did;
  D-117's directed run now reaches a take only under the variant, and the correct node's absence
  is asserted beside it. The meta convergence bound's exception is unchanged, and no correct seed
  fails it. Not built: a leader-carried bound as the possible narrowing, and the crash inside
  `reseed()`'s marking loop, unforced. Its adversarial review found nothing blocking and four notes,
  folded in: why the store's flag cannot go stale, seeds 4148 and 7113 stated at the restart, why
  seeds 128 and 643 are absent, and seed 9's pin on a chain of right halves. The PRs it was built on
  have merged to `main` with an identical tree to its base, and the branch is pushed.
- Branch `phase-3-stage-c-shard-sim-rest` (2026-11-09), on #198 and #200, PROPOSED D-113 §5 to
  §11, **the rest of #162's S10**, after #188 merged at 08f0c62 unfinished: the write bound per
  range the run ended with (the same constant and every key still asked, asserted per seed; each
  final range is read from its first call in the history, so D-076's reading from the heal is kept
  beside it, worst 994 ms at 10 000 seeds against 2 s; it reads the history, so #197 and #158 stand),
  the meta convergence bound (worst 1.099 s against 2 s at 10 000 seeds), refusals by loss (#45), D-092's measurement (eight and two kept), the node
  scenarios in `sim/tests/parallel.rs`, the pairs on this sweep and the first Phase 3 pins. At
  1 000 seeds, 0 fail. **At 10 000 the correct system still failed two seeds, 3870 and 5303 (D-113 §11),**
  #175 (one refused node, a committed entry lost), whose fix the owner ruled lands in its own PR after
  the PRs now open, and D-130 is that PR. 2272 and 7949, a right half with no possible majority (one refused node and one
  placeholder, which grants no vote), pass: the owner's ruling of 2026-11-09 (#220, D-113 §6) excuses
  exactly that shape from the meta convergence bound and from nothing else, 18 of 23 283
  descriptors, and the sweep prints which. The bound's constant and the majority rule are unchanged. Check 8's
  right-half clause trips on 9 of the 1 000, each D-107's mechanism. R's keys agree on the eight
  where R arrives; on seed 281 R never arrives and `k12`'s latest acknowledged write was applied only
  on a refused node.
- Branch `phase-3-stage-c-refuse-unconfirmable-reads` (2026-11-06), off `main` at de9f4d7, PR #198,
  PROPOSED **D-129**, the owner's ruling on S10's finding (b): a leader refuses reads it can never
  confirm and drops the pending ones, and `READS_OUTSTANDING` stays 38. Per follower, the latest
  answer echoed 0; a silent follower counts as able and a refused one as unable (D-129 says why). The
  pair is `Variant::UnconfirmableReadKept` on `reseed::run_unconfirmable_reads`, caught by the bound on
  every seed. No pinned hash moved; the one-group sweep's schedules moved on 13 % of seeds. Seeds 128
  and 643 of S10's scenario clear the bound; 128 lands in S10's own finding (c). The relaxed read rule
  and leader-side read expiry are left as questions. **#198's review** (D-129's "#198's review"): B1,
  a completed install now looks at the side too, so the able window is traced in both directions,
  pinned on `sides()` in `a_new_incarnation_forgets_what_the_old_store_said`; `adopt` needs no such
  call and the entry says why; N2's counterfactual revert and figure written into the stalled run's
  own doc rather than built as a core variant; N6's three `ananke-shard` doc comments amended, since a
  *leading* core now refuses reads at the step as well. No behaviour and no figure moved. N1, N3, N4
  and N5 are the owner's issues.
- **S10, `sim/shard.rs` (D-113, PR #188), merged 2026-11-07** as `1d3f0a0`, with #191 at
  `8a4cdad`. Five nodes, three bootstrap nodes writing ranges 0, 1 and 2 (range 2 over
  `[k, l)`), nodes 4 and 5 holding nothing (asserted per seed); the driver on stream `shard`
  (splits of current spans, halves included, and leadership transfers); four clients over
  `k00`–`k15` through `raft::client_over` (no schedule of `sim/raft.rs` moves); Phase 2's
  network, clock and disk faults with bit rot at 0.02; the raft sweep's checks over the trace.
  At 1 000 seeds 21 seeds failed the correct system, and the three causes were each real:
  **7 linearizability failures from a server bug**, the data loss D-128 fixes on this branch
  (151 of 1 000 seeds lost data that way); **2 seeds tripping `READS_OUTSTANDING`** on a leader
  whose two followers are quarantined, the owner's 2026-11-06 ruling, built as D-129 (#198,
  open); and 12 seeds tripping a check defect of the slice's own (the write bound with #178's
  refusal reading, D-113 §3, open).
  It was merged before either fix landed, so `main` is red from 2026-11-07: its CI and the
  nightlies of 11-07 and 11-08 fail `every_seed_passes_on_the_correct_sharded_sweep` on seed 41,
  ~187 of each 10 000-seed shard. This branch is what returns it to green.
- Branch `phase-3-stage-c-reseed-install-span` (2026-11-06), off `main` at de9f4d7, PROPOSED
  D-128, **a correct-server data loss S10 found** (D-113, #188). A re-seeded user range has no
  descriptor, so its plan held configuration's span, and its install replaced that, removing
  the keys of any right half that came back first through its placeholder. The switch now
  replaces its Raft interval and the snapshot's span, and the task re-hosts it there (amends
  D-107 §4). The creation's read-back traces its state, over the streamed span. Check 8 has an
  install clause, reading the engine's `SpanInstalled`, and `InstallReplacesHostedSpan` (node
  bit 49) keeps the bug beside the fix. `reseed::run_after_split` writes right-half keys and
  reads them back off the disk: 66 of 200 seeds lost them before, none now. S10's seven seeds
  are green on a scratch copy of its scenario, which is not committed here. #199, a re-seeded
  range that came back by log replay and refuses its next split, is the same family and not
  covered: it holds no descriptor whichever way this switch goes, 40 of 40 on its probe.
- Branch `phase-3-stage-c-reseed-engine-dir` (2026-11-06), off `main` at de9f4d7, PROPOSED
  D-117, **#176: the start that re-seeded runs its tasks on the directory the re-seed
  built**. `reseed` returns the fresh engine's configuration and `run()` rebinds `engine`,
  so the `apply` task's takes, the `snapshot` task's staging and its two sweeps no longer
  write into the refused directory until the next start (D-041). `run_after_split` audits
  the refused directory recursively before `x`'s restart and at the end, both with `x`
  down: before the fix it changed on 200 of 200 seeds, two staging directories staged,
  synced and cleared there; after, on none, and both streams staged in `/node-g1`. The pair is
  `TasksOnTheRefusedDir` (bit 25, Q15's sixth), caught on 200 of 200. #192's review added a
  clause for each consumer that had none: the fresh staging directories are empty at the end
  (the `snapshot` task), and `run_split_after_reseed`, a split of P's left half that `x` leads,
  takes and sweeps in the fresh directory (the `apply` task). The re-seed shape's own
  top-level-only audit is #190; a split of a range the log rebuilt fails on `main`, #199.
- Branch `phase-3-stage-c-reseed-after-split-review` (2026-11-06), off `main` at de9f4d7,
  **#187's review fixes** (PROPOSED D-115). #187 merged at 2d9e8ad before them and closed
  #172: a re-seed after a split creates P by an install at the split's generation over its
  left half, check 7 holds it at its floor, and the creation's generation put back fails the
  run on 200 of 200 at the cap. These fixes ask that clause inside D-109's test on the same
  runs, drop the duplicate sweep and its row, re-weigh D-109's row, and rest the run's cap on
  its own figures (0.17 to 0.21 cpu s a seed; a whole nightly shard at ten thousand), which
  is PROPOSED and the owner's. D-115 is corrected in place, each correction marked.
- Branch `phase-3-stage-c-created-twice-fold` (2026-11-01, merged with `main` at de9f4d7 on
  2026-11-06), off `main` at b1da6ec, PROPOSED D-116 (footer D-117), **#181: check 8's
  created-twice clause**. A `RangeCreated` of a range on a node whose check-8 spans already
  hold it is a violation, whatever made either creation: §5's "the apply asserts" that R is
  not "already initialised here", asked of the trace instead of failing the node, so it no
  longer hides check 18's reused id. `Fold::CreatedTwice`, in the checker's verdict after
  the overlap clause. The correct system trips it on none of 1 000 seeds of the node
  sweep, `sim/split.rs` (i) and (ii), the membership scenario on the node, the re-seed
  shapes and `sim/install.rs`. Its tripping variant under the equivalence test is
  `IdBlockResumed` on the node sweep: 14 of 20, 71 of 100 and 630 of 1 000, the same seeds
  as check 18's range-id clause, asserted at every tier. Seed 219 under
  `SnapshotOverlapsReplica` is pinned: the clause trips at node 3's install's creation of
  62 after its split's, 16 ms before Raft's state machine safety. The clause found a false
  creation, fixed here: an install onto an empty replica that holds a descriptor (a re-seed's
  system range, or a bootstrap's replica that has applied nothing) was traced as created, on
  about 7 % of S10's correct seeds; 0 of 1 000 there with the fix, with the 21 seeds D-113
  lists failing as before. `split::run_cut_from_the_start` is its directed run. Every figure
  reproduces on the merged tree (D-116 §10).
- Branch `phase-3-stage-c-quorum-root-hold` (2026-11-06), off `main` at de9f4d7, PROPOSED D-119
  (footer D-120), **#143**: the sharded quorum scenario asks its hold of ranges 0 and 1 too, and
  the keeper's commit there where the run gave it an entry. `Variant::ReseededRootReplicaVotes`
  and `ReseededMetaReplicaVotes` are caught on 4 578 and 4 651 of 10 000, the correct node 0 of
  10 000. The wait moves the cut on about a third of the seeds and seed 2994's pin to the vote
  without its harm, with D-101's split now 3 338 / 6 662 / 0.
- Branch `phase-3-stage-c-overlap-rule-review` (2026-11-01), off `main` at 5e05942, **#180's
  review fixes** (PROPOSED D-110 §11): #180 merged at 820b9c5 before them. Three commits,
  each gated: B1 and N2, the fresh take read by generation as a free function, with a unit
  test, a task-level test of the wait's end and the resplit run (shape (i) with R split
  again, a fresh take on 1 000 of 1 000); B2, the overlap rule's one decision for both
  install paths, failing closed, the record's walk past any key between, with walk,
  decision and `finish` tests; N1, N3 to N8 and D-110's corrections (seven tests, seven
  stragglers, both causes measured on `main`). Every plant the review left green now
  fails a test. N10 filed as #183. #185's review (D-110 §12), five non-blocking points:
  the resplit run's split after its first wait with its counts asserted per seed (NB1);
  `RetakeNeverAfterOverlap` built, `x` left without R on 607 of 1 000 seeds, asserted at
  every tier (NB2); `finish`'s test reads the status sent (NB3); a placeholder's install of
  a range made meanwhile refused through the task, and the span filter in `admission` for
  both paths (NB4); D-110's title and markers, and "unreachable" said of the refusal arms
  alone (NB5). Merged with `main` at b1da6ec (#184, D-112).
- Branch `phase-3-stage-c-overlap-rule` (2026-10-25), off `main` at 2d59c96, PR #180,
  PROPOSED D-110, **#162's S9, the overlap rule (Q27)**. The footer is D-112 since the
  merges of `main` at 292cafc and 2aab845, #179 and #182 taking D-111.
  - **What it builds.** An install refused because its span overlaps another initialised
    replica on the node is answered `SnapshotStatus::Overlaps` (tag 4). That holds on a
    placeholder's install and on an install onto an initialised replica. On the latter the
    refusal arms are unreachable on Stage C's correct system, but the check runs on every
    live install and fails closed on a snapshot naming no span.
    The leader ends the stream, counts nothing against D-090's restart bound, and lets the
    core stream again after a minimum election timeout. It streams from a fresh take where
    the checkpoint's generation is not the range's (`RaftSnapshotOverlapped`,
    `RaftSnapshotRestream`).
  - **#177 closed.** Seed 595 retakes nothing now. The correct node's thousand seeds have
    13 refusals on 10, every restream from the same checkpoint.
  - **`SnapshotOverlapsReplica`** (bit 8) is built.
  - **`sim/split.rs` (i)** is built on (ii)'s prefix, with a 16 KiB chunk and an 8 KiB
    limit toward `x` (R's largest chunk frame 731–732 bytes, P's 16 469, over 1 000
    seeds):
    - the correct system is green with its mechanism asserted on 1 000 of 1 000;
    - the variant is caught by check 8 at `x`'s `RangeCreated { cause: snapshot }` on
      1 000 of 1 000;
    - check 8 under the equivalence test against it on (i), 100 of 100.
  - **On the node sweep** the variant is caught by check 8 on 8 of 1 000, and by state
    machine safety on seed 219, a replica created twice that no range-layer check sees
    (#181, with the apply's "R already initialised here" assertion, not built).
  - Merged as 5e05942 (2026-10-25); its review's fixes are the branch above.
- Branch `phase-3-stage-c-joiners-split-vote` (2026-10-18), stacked on
  `phase-3-stage-c-placeholders` (PR #173), PROPOSED D-109 §7–§8, **#162's S8 (b)**: exactly
  three bootstrap nodes, enforced as a node failure at the start; a node that joins holds
  nothing (D-076's interim replicas and `interim_state` retired) and opens its engine
  through an anchor store under `ANCHOR_GROUP`; `sim/install.rs` on three bootstrap nodes
  with the late two joined by an operator's change; the membership scenario on the node
  feeding both joiners every range through their placeholders (asserted on every seed,
  1 000 of 1 000 green, worst range gap 1.458 s against 5 s); `sim/split.rs` (ii), the
  vote shape on four nodes: the correct system green with its shape built on every seed of
  1 000, `UninitialisedReplicaVotes` injected on every seed, its check 20 catch to come
  with the fold. A placeholder's install now reads its state back before its store opens
  (`TakeStreamsTheLogToo` had gone uncaught in `sim/install.rs`). #174's review, N1–N5
  (2026-10-25): that read-back is traced once the store is open, with the applied index
  the store reports, so `sim/install.rs`'s applied clause can fail again;
  shape (ii) waits for P's leader's compaction and asserts its premise per seed (971 and 29
  of 1 000 now); the failed-open path's state is documented for #173's merge; the nightly
  header's renames credited to #173; the bootstrap-count test has its `[1, 2, 3]` control.
  #174's B1 (a joiner's re-seed refuses nothing) comes with #173's fix.
- Branch `phase-3-stage-c-placeholders` (2026-10-18), off `phase-3-stage-c-restatement-check8`
  at b21d76e (PR #166), draft PR stacked on #166, PROPOSED D-109 (footer D-110), **Stage C's
  placeholders (Q22)**, #162's S8, the first of three stacked PRs: (a) the placeholder,
  `UninitialisedReplicaVotes` and check 20; (b) `sim/split.rs` (ii), joining nodes that
  hold nothing and exactly three bootstrap nodes; (c) a re-seeded node's right halves
  (#172). Built in (a) so far: a message for a range a node holds no replica of is handed
  to the host (`Round::unheld`, `Host::unheld`), which keeps a placeholder for it — a set
  in memory, traced `RangeReplicaCreated` — that answers an `AppendEntries` as a refused
  server does (hint 1, echo 0, incarnation 0, the refused mark) and grants nothing; a
  range being created (descriptor or store in place, core not yet in the round) is no
  placeholder's; the `snapshot` task assembles a placeholder's stream and installs it
  itself, refusing an install whose span overlaps an initialised replica on the node
  (`StartOver::Overlaps`, the receiver's half of Q27 until S9), creating the replica at
  the switch (`RangeCreated { cause: snapshot }`) and handing its core to the round (the
  split's apply's "R already initialised here" assertion, as first built, fired under
  `IdBlockResumed` before check 18 could see the reused id, and goes to S9); the timer
  check skips a placeholder; `UninitialisedReplicaVotes` built (bit 7), its check 20 to
  follow once
  #166 carries #163's `Fold`. **Measured at 1 000 seeds of the correct node**: every
  verdict green, 92 schedules moved, placeholders on 896 seeds, 15 installs into one (every
  voter installed past its split, #170 resolved: 99 ms to 2.367 s for its right half), 15
  overlap refusals on 10 seeds; check 8's right half's clause holds on 1 000 of 1 000 under
  both its readings (D-107 unruled, so still folded and printed); the hand-folded check 20
  catches the variant on 896 of 1 000 and the correct node on none. No other node
  scenario's schedule moved (100 seeds each, `sim/install.rs` 32). Pins re-audited: 45
  upgraded to the placeholder that closes it, 8's split wedge moved to seed 76, 613's stall
  moved from `k4` to `k1`.
- Branch `phase-3-stage-c-restatement-check8` (2026-10-18), off `main` at 6633266, PR
  #166, PROPOSED D-107 (footer D-109 since the merge of `main` at 5e3d575), **Stage C's
  restatement, check 7's restatement clause, check 8, the install traces and the
  non-voter's delete** (#162's S6, continued
  from an earlier uncommitted tree, which this kept and split into commits). Four
  steps, each its own commit on a green gate. (1) #139: a split's replica that is not a
  voter of P at `s` writes its batch and removes the right span in **one manifest switch**,
  `RaftStore::apply_removing`, the batch riding as the repair of an install of nothing
  (D-054, D-068), no new engine primitive; unreached by any sweep, held by a directed crash
  test of both shapes on 60 seeds (one step: whole 12, none 48, never a mix; the old two
  steps: split applied over the right span's keys on 40). (2) Every start traces each
  initialised replica's `RangeDescriptor` at its applied index and `RangesRestated`; an
  install that changes an initialised replica traces its `RangeDescriptor` after the
  switch's restatement; an install's creation names the snapshot's generation and voters;
  check 7 holds every statement — a `RangeDescriptor` at or below the replica's last traced
  applied index — to its map at that index, in either order, a later generation waiting for
  the change it holds. **Measured to move no schedule**: 1 000 of 1 000 correct-node seeds,
  100 seeds each of the membership, ranges, sharded quorum, re-seed and install
  scenarios, of `SharedSnapshotDir` and `ApplyWaitsForEveryRange` and of seven variants'
  node sweeps, and every pin, hash the same trace with the three kinds left out; 6 902 restatements, 44 134 descriptors restated and 16 installs that
  changed a descriptor over the thousand, none in violation. (3) The `snapshot` task's plan
  re-hosted at a switch that moves the span, as a split's apply does: **moves 7 of 1 000
  correct-node schedules** (and 12 / 4 of 100 under `SharedSnapshotDir` /
  `ApplyWaitsForEveryRange`), no pinned seed. (4) Check 8 (`OneOwnerPerKey`): the overlap
  clause in the range layer's verdict, 0 of 1 000 on the correct node; **the right half's
  clause trips on the correct node, 2 of 1 000 (seeds 45 and 878) and 13 of 10 000 — a
  defect of the check, not of the system**: a voter of P
  that lagged the split is installed P's post-split snapshot, holds no R (nothing creates it
  before the placeholders), restarts and restates P past `s`, which §8's clause reads as an
  apply of `s`. Folded, printed at every tier, under the equivalence test with seed 45
  compared in violation, seed 45 pinned with its mechanism, **not asserted**; the owner's
  question in D-107 with a recommendation. Mutations, each planting a patch on the PR: the
  split's batch without P's descriptor, 98 of 100 (check 7's restatement clause 90, check
  8's overlap clause 90 read apart); a restart reopening no right half, 98 of 100 by the
  right half's clause alone; a voter's split writing no right half, 100 of 100.
  **#126 left open**: restating each snapshot record's `taken` as the one-group server
  does catches `SnapshotWithoutCurrentLast` on 19 of 1 000 by state machine safety, but
  fails the correct node's pre-vote check on seed 358 (the node stamps a message's receipt
  at its round's drain, D-073, and the restatement's "installed" had hidden it); issue #167.
  Measured on an Apple M2 under two other slices' load (~450); the premerge and the nightly
  are in the PR. **After #166's review** (one adversarial reviewer): check 7 holds a
  statement with no value under it until one lands, never as a value (B1, the review's
  trace a unit test in both orders); check 8's right half's clause knows a split from its
  first `RangeSplit` and reads a restatement again when a split becomes known after it
  (B2: a voter's split writing no right half now 100 of 100, where it was 0); both measured
  to move no verdict and no schedule, and the clause still 2 of 1 000 on the correct node.
  The non-voter's step leaves an entry its parent's own install moved past (N1, a directed
  unit test); its directed crash test holds the keys outside the removed span (N8); the
  install creation's reading is a tested function (N4). Issues #169 to #172. Merged with
  `main` at 5e3d575 (#163, D-106): check 8's two clauses are `Fold::Overlap` and
  `Fold::RightHalf`, compared fold by fold under every pair, the overlap clause last in
  `Checker::verdict` and the right half's not in it; the old check 8 test and its nightly
  row removed, seed 45 compared in violation at every tier; a planted fold that loses its
  state between chunks fails the correct node's test on seed 45 (N7, D-107 section 8).
- Branch `phase-3-stage-c-fold-equivalence` (2026-10-18), off `main` at 6633266 and merged
  with it at f8a15a7 (#161) and 6370823 (#164), PROPOSED D-106 (footer D-109, D-107 being
  #166's), PR #163, **each of the range layer's folds keeps a verdict of its own and runs
  under the equivalence test against the variant that trips it**; closes #138, #140, #141
  and #150. Resumed from a session of
  2026-10-12 that died with all of it uncommitted, committed in gated steps and every figure
  re-measured. `invariants::Fold`, `Checker::verdict_of` and `verdicts`, and
  `invariants::folded`; `Checker::verdict`, which stops a node run, unchanged. The old
  equivalence test (one verdict, twenty seeds of three systems at every tier) is replaced by
  seven, one per pair, over `min(seeds, 100)` seeds, fold by fold at eight prefixes: the
  correct node; checks 9 and 10 against `ApplyIgnoresSpan` with and without
  `TrustStaleDescriptor`; 9 against `TrustStaleDescriptor`; 16 against
  `MetaOverwritesByArrival`; 17 against `ClientIgnoresMismatch`; 18 against `IdBlockResumed`;
  7 against `AnyFreshNodeBootstraps` on membership beside the correct membership node (§12
  asserts 7 against Stage D's `SplitNotAtomicWithDescriptor`). Measured first at seeds 0 to
  999 (the table in D-106): **check 10 trips for the first time**, 26 of 1 000 under
  `ApplyIgnoresSpan` alone, every one beside check 9, and 210 under the pair; `IdsUnique`
  (check 18's grants) is tripped by no §10 variant and by `AnyFreshNodeBootstraps` on 34 of
  1 000 membership seeds, the owner's question in D-106. #138: check 18's configuration
  history keyed on the committed configuration, a right half's seeded from its creation —
  a split of a right half and a truncated configuration entry, both failing on `main` in the
  issue's words, and a two-range case, with five mutations each caught. #140: the sharded
  quorum scenario folds the range layer's checks, measured at ten thousand before it was
  asserted (correct node 0 failed, `RefuseOneRangeOnly` D-101's 3 338 / 6 661 / 1 to the
  seed), and shown reached with a plant. #141: `IdBlockResumed`'s catch narrowed, 12 / 58 /
  499 unchanged. #150: the wrong-voters case. **Nothing moved**: 12 400 runs hashed on
  `main` and on the branch, identical, every verdict too. Nightly rows: seven added, the old
  one removed, ten re-weighed on the M2. Issue #168: a test print that cuts a verdict by
  bytes. After #163's review: the grants clause goes on folding its grants after its own
  violation, which had given the split clause false "lies in no block" verdicts (no figure
  moves, re-measured); two more cases of check 18's history (a committed membership change,
  an install), killing the review's two surviving mutations; the grants clause compared on
  a violation at every tier on four pinned membership seeds; D-106's owner question names
  the one branch the instrument reaches. The two tests naming `AnyFreshNodeBootstraps`
  read it from `RangeVariants` since the merge of #164. The premerge's D-070 lines and the
  nightly's verdict on each tip are in #163.
- Branch `phase-3-variant-set-followups` (2026-10-12, resumed 2026-10-18), off `main` at
  f8a15a7, PROPOSED D-108, **the variant set's follow-ups** (#151, #155, #156), one
  commit per step. #151: `AnyFreshNodeBootstraps` (D-096) and `IncarnationPerRangeStream`
  (D-077) move from `NodeVariants` into `RangeVariants` as instruments outside §10's
  count (bits 5 and 6, `in_section_10` false, D-105's test naming them), read from the
  range layer's set at the start's choice of bootstrap, at the re-seed and at a split's
  right half, and carried by the membership scenario and `sim/ranges.rs`'s directed
  refusal scenario beside the node's set; `NodeVariant::BUGS` forty-seven, `RESEED`
  five, bits 25 and 48 freed. `IncarnationPerRangeStream` is read at two sites, not the
  one #151 named: the split's (D-100) is reached on the node cluster and run by no test
  (issue #160). **Nothing moved, measured** on f8a15a7 and 72e362a from one harness in
  release: 7 121 runs identical (verdict, trace hash, length) — the membership node, the
  directed refusal and the node cluster at seeds 0 to 999 under each instrument and the
  correct node, every node pin, seed 42's one-group hash and the other node scenarios'
  twenty; `AnyFreshNodeBootstraps` caught by check 7 on 20/20, 100/100 and 1 000/1 000
  and `IncarnationPerRangeStream` by the directed reading on 20/20, 100/100 and
  1 000/1 000 on both trees; six plumbing mutations, M6 (the split's draw) failing
  nothing. **For the owner** (PROPOSED in D-108): Stage D builds
  `IncarnationFromRangeStream` as SHARD.md's question 1 proposes, and #151's reuse of
  `IncarnationPerRangeStream` is not taken. `range_rng` is one stream per node and range
  that continues across draws and restarts, so that variant repeats no incarnation and
  the re-add assertion could not catch it. Its doc and `reseed`'s said otherwise and are
  corrected, a note on D-077 corrects item 4's reason, and SHARD.md:1379-1381's
  parenthetical is issue #165. The recommendation carries two caveats. The new variant
  repeats only an incarnation that was itself drawn, never a bootstrap replica's 1, so
  its catch rate is to be measured. It also needs an `Environment` addition or a stream
  derived from the name alone. #155: the six sites that read one of §10's five from the
  range layer's set (five in `server.rs`, the sweep's client's) and the six prose-form
  sites carry `// PROPOSED(D-105)`; the three that read the two instruments carry
  `// PROPOSED(D-108)`. A note appended to D-105 says what is marked and that its split
  by check was the uncommitted harness's; the tests count checks 16 and 18 as "something
  else". #156: `TrustStaleDescriptor` is caught on 20/20, 100/100 and 998/1 000, missing
  seeds 184 and 819 (seed 48 is caught), and the test prints its misses. The mechanism
  was re-derived from both clients' records after #164's review found the first version
  wrong. 992 seeds are caught through client 1's stale range-2 entry, five through a
  client's cached entry for a range that split (range 2 on 503, 579, 660 and 759, range 3
  on 999), and 282 by a read in flight across range 3's split. On 184 and 819 no read is
  served through a stale entry. Every operation through one is a write refused at apply,
  but for one write abandoned on 184 and 819's first read, abandoned unserved.
- Branch `docs-stage-c-record` (2026-10-11), off `main` at b01db39 and merged with it at
  8496ca3 (#152, D-105; footer D-106), PROPOSED D-104, **Stage C's record**, docs and
  comments only (no code line, schedule or pinned hash moves). It records three things no
  entry stated. First, the node sweep's split arms
  (`Fault::Split`, `Fault::SplitFromRestarted`, stream `split`) stand in for
  `sim/shard.rs`'s driver: a departure from §12's text, proposed to be kept after that
  scenario lands so node schedules do not move. Second, D-092's answer A shipped in #136
  before any ruling, and #136 built the split's apply without D-093's check 19 or
  `SplitLeavesGap`; both questions stay the owner's, and each entry gains a note saying
  where it stands. Third, 2e8f969 and cd3de12 bundled other changes with the
  schedule-moving changes §12 asks to be separate commits; recorded, not rewritten. It
  appends "corrected by D-104" notes:
  - D-093: Stage C's exit has no per-seed line saying splits take effect.
  - D-097: Q10's hole is D-026's class, #21 is carried, and its "four folds" ran
    incrementally in the raft sweep alone, never in the sharded quorum scenario, and in
    `install` and `reseed` only from D-098.
  - D-098: the sharded quorum scenario never folded the range layer's checks.
    `sim/ranges.rs` does, shown with a planted fold, so #140 is half right.
  - D-100: SPEC's "term 1" stands (Q20), Q26 differs from the draft, and no
    wrong-voters unit test exists (#150).
  - D-101: under the root-only plant the variant's split is 3 331 / 6 668 / 1, not
    unchanged.

  It also fixes every item of #142: ids.rs, the `id_block` and `ID_BLOCK` attributions,
  `SPLIT_RETRY` (150 ms, not a minimum election timeout), the fold counts, the duplicate
  paragraph in lin.rs, seed 42's hash citation, `RefuseOneRangeOnly`'s doc, and the
  `---` separators before D-096 to D-099 and D-101. After #153's review: the fold comment
  in `install` and `reseed`, `MetaOverwritesByArrival`'s and `IdBlockResumed`'s docs in
  `range_variant.rs` (no sharded sweep reaches them yet; the node sweep's split arms do),
  `// PROPOSED(D-104)` at the split arms' draw, seed 680's doc naming D-105's pin of seed
  42's trace, and every code line D-104 and its notes cite pinned to commit 0284c13.
- Branch `phase-3-fix-run-end-reading-2` (2026-10-11), off `main` at b01db39 and merged
  with it at 8496ca3 (#152) and 7564917 (#153), PROPOSED D-102, **the run's end in the liveness readings**,
  superseding D-086's end-of-run reading. `main`'s nightly on 6c54705 failed the correct
  node on seed 8885 with a write called 11 ms before the run stopped read as a wedge:
  D-086 read the run's end as the schedule's total, which counts every budgeted wait at
  its whole budget and lies past the end of every run the sweeps measured (the correct
  node's ten thousand by more than the 2 s bound on 4 008, one group's on 9 624) — the
  error made in a48c1b5 — and `over_a_run` carried a total of zero, so the exemption never
  applied to `sim/ranges.rs`. `Report::ended` and `Run::ended` carry where the simulation
  stopped, and a write pending there is excused only inside its client's own wait
  (`WRITE_TIMEOUT`), or inside the bound on the range serving its key, splits followed,
  once that range completed a client write, called after the heal, after the pending
  write's call, each completion the range's that served its key when it completed. #154
  merged that clause without the call condition, and #157's review found it passing
  eleven real `ApplyWaitsForEveryRange` stalls; the amendment, #159, restores them (the
  completion's range at its return moves no verdict and makes the reading exact). What excuses a pending write is the PROPOSED ask, measured at ten
  thousand as (correct node failures; stalls passed; `SharedSnapshotDir` artefacts
  reported beyond #154's): #154's form 0, 11, 0; the taken form 0, 0, 7; the client's wait
  alone 0, 0, 9. Neither
  proposed fix shipped as written: the true end alone passes 457 uniform
  `SharedSnapshotDir` runs this reading fails, 424 of them writes that a 4 s
  counterfactual extension shows never answered or answered past the bound; the verifier's
  range evidence through the starting map passes 131, split halves vouched for by their
  live siblings; read through the serving range without the client's wait it fails the
  correct node on seed 2809, a split half's one write in flight. Measured at ten thousand
  in release, before, after #154 and after the amendment: the correct node and one group
  0 and 0 throughout; `SharedSnapshotDir` on the node 2 155 → 2 160 → 2 167 uniform
  liveness catches (the amendment's seven each a write answered within the bound, 81 ms to
  1.338 s after its call, on a range that completed nothing since the call), the 12 no longer
  reported each the artefact by its counterfactual, of the 17 new 11 writes never answered
  or answered past the bound, 4 ranges silent until 3.4–4.7 s after the heal and 2 (488,
  960) a write answered just past its client's wait; its nightly share 314/225/122/34 →
  316/227/122/34 → 317/228/122/34 (seed 869; D-045's pair 280 → 282 → 283);
  `RefusedReadLeft` 1 097 by the bound throughout;
  `SnapshotWithoutCurrentLast`'s catch by any check 2 → 1, its seed 7992 the artefact;
  `ApplyWaitsForEveryRange`'s "other checks" 8 345 → 8 335 against b01db39's nightly
  (38141605412), which the first record missed (#157's review): eleven uniform stalls
  passed, each excused by a write its range completed before the stalled one was called,
  and none answered within the bound in a 4 s extension (1184 still fails `checked` on its
  reach), the lag fold's catch, all the test asserts, unchanged, and back to 8 345 after
  the amendment; the nightly otherwise unchanged line for line against b01db39's, not
  195f965's, which differs by D-103's field too; every other node variant sweep whose check
  reads liveness, at its nightly tier, unmoved by the amendment; `sim/ranges.rs` and one
  group's `SharedSnapshotDir` unmoved to the seed. Pinned: seed 8885 (the run stops
  2.588 s before its total; the tail absent, asserted with the reason), seed 2809, seeds 12
  and 8 under `SharedSnapshotDir`, seed 613 under `ApplyWaitsForEveryRange` (a stall with
  its 4 s counterfactual run in the pin), six hand-built cases; nine mutations each
  caught.
  `SplitFromRestarted`'s no-split `continue` read: it keeps `last_heal` at the last real
  heal and moving it would lose 47 uniform catches, so it stays (#147); the per-range
  reading still keyed by the starting map is #148.
- Branch `phase-3-stage-c-variant-set` (2026-10-11), off `main` at b01db39, PROPOSED
  D-105, **the range layer's own variant set (Q37, Q38)**: `ananke_shard::range_variant`,
  `RangeVariant` and `RangeVariants(u64)` with `NodeVariant`'s conventions (`BUGS`,
  `name`, `Display`, a `const` bitmask whose empty set is correct), carried through
  `ServerConfig::range_variants` beside the node's set and `ananke-raft`'s untouched
  `Variants(u32)`, and through `raft::run_on_the_node`, `run_on`, `Cluster::spawn`,
  `node_server_config` and the sweep's client. §10's five built so far —
  `TrustStaleDescriptor`, `ApplyIgnoresSpan`, `ClientIgnoresMismatch`,
  `MetaOverwritesByArrival`, `IdBlockResumed` — moved there from `NodeVariants`' bits 49
  to 53, their tests and every name in `sim/` with them; `variant.rs`'s module doc says
  what the node's set is (§4's, none of §10's). `RangeVariant::in_section_10` classifies
  every member by an exhaustive match, held to §10's table by name: §10's twenty-four or
  an instrument outside the count (D-093's `SplitLeavesGap`, Stage D's re-add window
  variant, none built). The width is a `u64` because twenty-six members are known before
  any review adds one and the node's set outgrew its `u32` inside Stage B.
  **Nothing moved, measured**: on b01db39 and this tree, from one harness in release, 7 000
  node runs (seeds 0 to 999 under each of the five, the pair and the correct node), the
  pinned node seeds and 100 runs of five other node scenarios — every verdict and every
  trace hash identical; the catch counts at 20, 100 and 1 000 seeds identical (the table
  in D-105). Seed 42's one-group trace is now asserted by its body hash, as `echo`'s is
  (#97). **For the owner**: `AnyFreshNodeBootstraps` stays in the node's set though it is
  a range-layer instrument by D-093's reasoning (issue #151).
- Branch `phase-3-fix-membership-range-asked` (2026-10-11), off `main` at fdc5fc0 and
  merged with it at 195f965 (#137, #144),
  PROPOSED D-103 (amends D-084): **the node membership scenario's per-range liveness
  clause reads what the clients asked**, the check defect behind nightly 38042926336's
  one failure (seed 1969 on 314ac8f: range 5 asked eleven reads and no write after the
  heal, every read answered, called wedged). `Report::write_asked_after_heal_of`, read
  from the clients' `ClientInvoke` records and not the history (which drops a write no
  leader proposed); a range asked no write after the heal is no evidence, and one asked
  for operations that answered none still fails (`operations_after_heal_of`, the
  verifier's strengthening); `ranges_not_asked_after_heal` printed in the coverage; the
  `RANGE_LIVENESS_TIMEOUTS` and `longest_completion_gap_of` comments corrected; seed 1969
  pinned in absence form and its shape built from its own run's records in a unit test.
  Measured at ten thousand in release: the correct sweep green with every coverage
  figure identical to fdc5fc0's nightly and no range unasked; the joint-consensus
  variant caught on the same 1 974; a planted write wedge of range 5 failing all 3 626
  runs that asked it a write and completed none, whose histories held none of the 3 to
  24 asked. **For the owner** (PROPOSED in D-103, issue #145): the 6 s per-range bound
  cannot trip, since the window after the heal is 2.4 s on 4 945 of 5 000 uniform runs
  and never over 4.406 s; recommended, a driver write to each range after the heal
  retried until answered and a settle longer than the bound, which moves every node
  membership schedule. Issue #146: a client can cycle between a range's two removed
  servers after a shrink and abandon every write it routes there. After review, D-103
  and `longest_completion_gap_of` state the residual exactly: a range asked no write
  after the heal that answered one operation passes even if it then served nothing,
  which `ranges_not_asked_after_heal` bounds (empty on the correct node at ten
  thousand); the five single-range mutations re-run on the committed code.
- Branch `phase-3-fix-refuse-one-range-witness` (2026-10-10), on `main` at fdc5fc0,
  PROPOSED D-101, **the tip's only red nightly: `RefuseOneRangeOnly`'s attribution on the
  sharded quorum scenario**. The variant's unrefused replicas come back empty and vote, and
  `NodeReport::check` asks the invariants before the fan-out clause, so seed 2994's amnesiac
  vote (server 1's empty replica of range 4 electing server 2 without the committed index
  14) is named leader completeness. The pair's attribution admits leader completeness on any
  group but 0 as the third witness (D-098's widening was partial), seed 2994's mechanism is
  pinned beside the correct node's refusal of the same vote, and the test's documentation
  says the invariants are asked first. At ten thousand: 10 000 caught, 3 338 by the fan-out
  clause, 6 661 by state machine safety on the meta range, 1 by leader completeness, 0 on
  group 0; the correct node 0 of 10 000 failed. No schedule, hash or production line moves.
  Issue #143: the scenario's hold clauses never ask the system ranges.
- Branch `docs-restore-d092-d094` (2026-10-10), off `main` at fdc5fc0: **D-092, D-093 and
  D-094 restored to DECISIONS.md verbatim**, in their numerical place before D-095. PR #129
  merged D-092 and D-093 (Stage C's two questions, both PROPOSED and still unruled) and
  PR #130 merged D-094 (the released phases' sweeps at CI's hundred under the premerge,
  approved in advance by the owner's ruling of 2026-09-25); the branch-side merges of
  `main` into #130's and #131's branches (2c9b667, f5a13d8, 894765c) resolved
  DECISIONS.md's conflict by dropping them, and `main` carried the loss from 03be2da and
  3a6d06b on, while the code, the working agreements and `scripts/premerge.sh` went on citing D-092
  and D-094 (D-093 is cited only by D-095's and D-096's numbering paragraphs). D-092 and
  D-093 are taken from 0477456 (#129's merge; f9fdb0f's text is byte-identical), D-094
  from 2c9b667 (#130's merged tip; 03be2da's text is byte-identical). The same merges
  dropped this section's bullets for #129 and #130, which are restored below the fold
  slice's, verbatim from 0477456 and from #130's branch (0411326); the two lines of merge
  debris they left, which broke the fold slice's bullet and said that slice preserved
  D-092 and D-093, are removed. Nothing else moves: no code, no schedule, no pinned hash.
- Branch `phase-3-stage-c-split` (2026-09-25), stacked on `phase-3-stage-c-range-ids`
  (PR #135), PROPOSED D-100, **Stage C's split, the first of its four sub-slices:
  proposed by a range's leader with an id from its node's block, re-checked and applied
  by every replica in one batch, the right half's core started from its floor and
  hurried to its first election, and check 18's split clause** (SHARD.md §5, Q18–Q21,
  Q23, Q26; §8's check 18; §10's `IdBlockResumed` caught, `MetaOverwritesByArrival`
  and `ApplyIgnoresSpan` alone reached). `Command::Split { key, right }` and
  `Outcome::Refused(SplitRefusal)` on the wire; the proposal at the leader's receipt —
  system range, a change under way (`Raft::changing`, Q23), not `Live`, the key outside
  the span, no id in the block (PROPOSED D-092's A, as proposed) each refused with its
  reason and no entry, a follower handing the ask to its core with no id taken — and
  the apply on every replica: the re-check against shared state, one synced batch with
  P's applied index and both halves' descriptors at g + 1, R's Raft state at the floor
  `(s, 1)` on a voter of P's configuration at `s` and a range delete of the right span
  on a replica that is not, `RangeSplit`, `RangeDescriptor`, `RangeCreated { split }`
  traced, R's store opened beside P's, its core from `restore_compacted` handed to the
  `raft` task as `Local::RangeAdded` and given `Input::Campaign` where the node led P
  (Q21: the pre-vote now and every heartbeat interval while no leader is heard, a
  candidacy waiting its timeout); the node's tables dynamic behind a lock, the
  `snapshot` task's plan following both halves' spans; a restart reopening every group
  the engine holds from its descriptor (`discover_ranges`, §5); the meta update for
  both halves from the node that led P; check 18's split clause (`SplitLineage`) under
  the range layer's checker; the sweep's `Fault::Split` on every node schedule and
  `Fault::SplitFromRestarted`, §10's shape for `IdBlockResumed`, with the split's
  coverage folded (`splits_of`). Five faults on the correct path found and fixed on the
  way in (the entry's findings): the hurried pre-vote burning a term a heartbeat, a
  restart not reopening a right half, the host keeping the old core on a right half's
  install, an install of the parent writing over the right half's keys (a stale read
  through R), a follower taking an id for a split it would not append, and D-099's
  `meta` task numbering its requests from 0 at every start so a restarted node's refill
  was dropped as a copy. Measured before asserted, at the gate's twenty: 31 splits took
  effect, 62 right halves reopened by a restart, 129 installs onto a half after its
  split; `IdBlockResumed` caught on 14 of 20 (12 by check 18) on the restarted
  proposer's second split, asserted at every tier; `MetaOverwritesByArrival` 3 of 20 by
  check 16, asserted from the thousand's share; `ApplyIgnoresSpan` alone 1 of 20 by
  check 9 — 5 of 100 at the thousand, D-061's 5 % on the nose — asserted from the
  nightly's share of a thousand. **Every node schedule moved**: seed 493's schedule
  moved off D-099's hold, re-pinned as the absence with its reason, and **the thousand
  names seed 633** of the three holds it counted, pinned in D-091's shape (server 2's
  replica of range 0, the root).
  The premerge is green at a thousand seeds in 2 447 s on this session's container
  against D-099's 2 332, the node binary 1 010 s where it took 878 (two more arms on
  every schedule), every rate tabled in the entry against D-099's: 1 630 splits took
  effect, 101 072 writes through a right half, 3 906 right halves reopened, 7 989 halves
  installed after their split, 101 writes refused at apply after a split; the restarted
  proposer's second split done on 594 seeds; `IdBlockResumed` 71 of 100. The
  placeholders (Q22), the overlap rule (Q27) and the split's other variants are
  C5b–C5d's.
- Branch `phase-3-stage-c-range-ids` (2026-09-25), stacked on `phase-3-stage-c-meta`
  (PR #134), PROPOSED D-099, **Stage C's range ids leased in blocks** (SHARD.md §5, Q17;
  §8's check 18, its range-id clause; §10's `IdBlockResumed`). `Command::Refill { node,
  run }`, an entry `ananke-raft` reads nothing of; range 0's lease record per node
  (`system::LeaseRecord`, the run nonce and the block's first and last id) beside the
  counter; `ananke_shard::ids::grant`, range 0's apply of a refill — the block of
  `id_block` ids at the counter to the asking run, the record and the counter past the
  block in one batch with the entry's index, `RangeIdsLeased` traced, effect `took`,
  the record answered back — refused as a mismatch off range 0; `ids::IdBlocks`, the
  node's block in memory: the run nonce drawn at every start, a grant adopted only if
  it carries this run's nonce and each block once, ids taken in order from memory so a
  restart abandons the rest; the refill on the `meta` task, asked when the ids left are
  at or below `refill_at` and none is outstanding, resent every minimum election
  timeout until a grant of this run lands, the lease record read back before each
  resend where the node holds range 0 (§5's second rule's other case, PROPOSED D-092's
  restatement); the block size and threshold `ServerConfig`'s, eight and two until the
  sharded sweep measures them; the lease record read at the start, where
  `IdBlockResumed` adopts whatever run's block it names; check 18's range-id clause,
  the part without a split — grants by first apply, blocks disjoint, every replica of an
  index granting the same — under the range layer's checker. Nothing takes an id on
  this tree; the exhausted block's answer is the split slice's, as D-092 is ruled.
  Measured before asserted: range 0 granted 107 blocks over 20 seeds, the fewest on a
  seed 3, one per node at its start and one per restart; `IdBlockResumed` caught on no
  seed, the absence asserted with its reason, and seen injected at 60 grants to its
  nodes against 107 to the correct node's over 55 crashes; the checker's agreement with
  its six folds at 480 prefixes. **Every node schedule moved** (the nonce, the refill):
  seed 368's schedule moved off the hold D-098 pinned, re-pinned as the absence with a
  guard that every live install traces its state, its snapshot and its restatement at
  one instant — **which found** the `snapshot` task reading a switched range's span
  from the configured user ranges, D-098's host finding on the task: a system range's
  switch traced no state read back and D-091's arm was silent for every one since the
  meta range first compacted; the task reads the hosted six. The correct node's sweep
  counts the holds the arm answers for on every seed and names the first, where the pin
  moves. The premerge is green at a thousand seeds in 2 332 s on this
  session's container against D-098's 2 308, the node binary 878 s where it took 834
  (the correct node's sweep replaying the timer check a second time on every seed, its
  row re-weighed 387.4 → 547.2 cpu s), every rate tabled in the entry against D-098's:
  5 408 blocks granted, fewest 3 a seed; the lease variant's catch 6 of 1 000 where D-098
  measured 12, recorded for the owner. **The thousand named seed 493** as the hold
  D-091's pin waited for, and it is pinned in D-091's shape.
- Branch `phase-3-stage-c-meta` (2026-09-25), stacked on `phase-3-stage-c-routing`
  (PR #133), PROPOSED D-098, **Stage C's meta build: the root and the meta range**
  (SHARD.md §1; Q3, Q4, Q36; §8's check 16; §11, raft 3). `Command::MetaUpdate
  { descriptors }`, an entry whose descriptors are bytes `ananke-raft` does not read
  (Q40), and `Command::Lookup { key }`, a read that asks about a key and touches none, so
  neither is checked against a span; `ananke_shard::meta`, the meta range's state
  machine — for each descriptor of an update every maximal sub-interval of its span that
  a record of lower generation names, or that nothing names, is from then on named by
  it, a record partly overwritten cut in the same batch, the descriptors of one update
  composed over one map and the batch the difference, `MetaApplied` traced with what
  each won and the effect `took` or `none`; every node's `meta` task, handed a user
  range's descriptor when a core sends the first `AppendEntries` of a term the node had
  not led it in, sending `MetaUpdate` to the meta range's leader under the node's own
  client id and resending every minimum election timeout until acknowledged, whether or
  not the node still leads (Q3), and never on the answer itself (the first build's
  storm: 585 000 messages in eight simulated seconds on seed 1); a `Lookup` asked of
  range 0 answering the meta range's descriptor and of range 1 the first record whose
  end key is above the key, by the bounded seek at the read's version, traced as a read
  on the system range that served it, which check 9 holds to nothing (Q36); the sweep's
  client looking a key up through ranges 0 and 1 on a miss and the node cluster's second
  client starting knowing range 0 alone, D-097's interim gone; check 16
  (`MetaNeverGoesBack`) under the range layer's checker, the bootstrap's `MetaApplied`
  traced after the creations; every node scenario folding the range layer's checks, the
  install and re-seed scenarios included, which found D-096's install creation tracing
  the configured keys raw; `MetaOverwritesByArrival` with no path on this tree, caught on
  no seed and seen injected by the spans its updates win. Measured before asserted: 113
  lookups served and 1 917 meta applies with none `took` over 20 seeds, both floors
  asserted; D-097's rates held under the lookups; `RefuseOneRangeOnly` caught 8 by the
  fan-out clause and 12 by state machine safety on the meta range, the second new; the
  checker's agreement with its five folds at 480 prefixes. **Found by the twenty**: the
  client's lookups under an operation's `seq` were paired with it by the history's
  closure (`LOOKUP_SEQ_BASE`), and a re-seeded replica of a system range started its
  state machine empty, diverging at the first update (the re-seed writes its index-0
  state from configuration). Every node schedule moved and the pins hold (272 and 516
  absent at 40 and 23 live installs, the re-seed's seed 1 at 2 chunks); seed 42's
  one-group JSONL is D-097's. **Found at a thousand seeds**, on the correct node: the
  meta range's leader compacts now, so a system range was streamed a snapshot for the
  first time, and the host's `installed` looked the range's span up in the configured
  user ranges, not the hosted six — the switch landed in the store and the old core was
  kept, `InstallKeepsTheOldCore`'s own behaviour, and the next apply named an index the
  compaction had removed (9 of 1 000 seeds; the host reads the hosted six); and, on
  seed 368, a node streamed five snapshots at once held range 2's core through four
  other installs and the timer check flagged it — D-091's live-install arm reads the
  switch's two records as one only at one instant, and D-097's descriptor read-back sat
  between them, so the arm had matched no node install since and its exemption, and the
  absence seeds 272 and 516 asserted through it, were silent; the read-back precedes the
  state now, and the install is decided where the hold is taken. The premerge is green at a
  thousand seeds in 2 308 s on this session's container against D-097's 2 246, the node
  binary 834 s where it took 782, every rate the node's sweeps assert tabled in the entry
  against D-097's: 5 541 lookups served and 94 113 meta applies over the thousand, none
  `took`; the lease variant's catch 12 of 1 000 where D-097 measured 3, recorded for the
  owner; seed 368 pinned as D-091's hold; two `node` rows weighed on this tree.
- Branch `phase-3-stage-c-routing` (2026-09-25), stacked on `phase-3-stage-c-bootstrap`
  (PR #132), PROPOSED D-097, **Stage C's routing** (SHARD.md §3; §8's checks 7, 9, 10 and
  17; §9; §11, raft 4, 5, 16), in the two commits §12 names as moving pinned schedules and
  hashes. The first: a client request carries the generation of the descriptor it routed
  by beside the range (Q10), `Reply::RangeMismatch { descriptors }` beside `NotLeader`
  carrying descriptors as bytes `ananke-raft` does not read (Q40), and
  `ananke_shard::client::Cache`, the client's descriptor cache merged by §1's generation
  rule, which the sweep's client routes by on the node cluster and resends under a fresh
  `seq` after a mismatch, the operation's own kept for its invoke and return (§9). The
  second: the three checks on the server against its own descriptors — at receipt (a node
  with no replica or a replica whose span lacks the key answers `RangeMismatch` with every
  descriptor it holds for the key, where D-076 failed the run), at a read's serving (the
  descriptor read at the value's engine version), at apply (a keyed command outside the
  descriptor in force before its index applies as nothing with effect `out_of_span` and
  the client is answered `RangeMismatch`, the leader keeping its record) — every one
  traced `RangeMismatchSent`; `ClientSend` and `ClientMismatch` from the sweep's client on
  both clusters; the history closed by `invoked` and by effect `applied`;
  `ananke_shard::invariants` with checks 7, 9, 10 and 17 as folds, one `Checker` fed at
  every look of the incremental checker on the node cluster and folded over the whole
  trace by every node run; §10's `TrustStaleDescriptor`, `ApplyIgnoresSpan` and
  `ClientIgnoresMismatch` (`ReadCheckAtReceiptOnly` comes with the split); and every other
  client of the node cluster starting stale, with §2's one-range map at generation 0, so
  every seed refuses requests at receipt and converges through `RangeMismatch` alone.
  Measured before asserted: `TrustStaleDescriptor` caught on 20 of 20 by check 9 and the
  apply check refusing its trusted writes on 17 of 20 (Q10's path, resent under a fresh
  `seq`, on the correct apply code); the pair with `ApplyIgnoresSpan` caught on 20 of 20
  with a write applied in the wrong range on 17; `ApplyIgnoresSpan` alone on no seed, the
  absence asserted with its reason; `ClientIgnoresMismatch` on 20 of 20 by check 17; the
  checker's agreement with its folds at 480 prefixes. **Every node schedule moved** with
  both commits and the pins hold (272 and 516 absent, the re-seed's seed 1 held back);
  seed 42's one-group JSONL moves with the client events to 13 241 905 bytes and
  `c5b8d814…`, recorded in the entry. **Found in D-096**: its variant test never asked
  that the correct membership node passes check 7's first step, and it did not — a node
  not named at bootstrap traced its interim replica's creation with empty voters; fixed
  here, the creation naming the range's voters on every node, and asserted. **Found at a
  thousand seeds**: the same interim replica held no descriptor and, leading a range it
  had been caught up to by the log alone, served a stale client's read unchecked (check 9,
  seed 652); every node not named at bootstrap now writes its interim replicas'
  descriptors from configuration at its first start (`interim_state`). The premerge is
  green at a thousand seeds in 2 246 s on this session's container against D-096's 2 149,
  the node binary 782 s where it took 753, every rate the node's sweeps assert tabled in
  the entry against D-096's; four `node` rows weighed on this tree.
- Branch `phase-3-stage-c-bootstrap` (2026-09-25), stacked on
  `phase-3-node-folds-equivalence` (PR #131), PROPOSED D-096, **Stage C's first slice: the
  bootstrap** (SHARD.md §2; Q7, Q9, Q32; §1's range-local descriptor). A node's
  configuration names range 0's replicas, the bootstrap nodes; a bootstrap node whose
  store holds no digest writes the initial state in one synced batch before its tasks run
  — every hosted range's configuration at index 0, first incarnation and descriptor at
  generation 1 under a new `PURPOSE_DESCRIPTOR`, range 0's meta descriptor, counter, node
  records and digest, range 1's record per user range — and hosts **ranges 0 and 1** as
  Raft groups beside the user ranges, tracing `RangeCreated` for six replicas and
  `MetaApplied { index: 0 }`. Every span the node names is an interval of encoded keys
  (`Range::span`), the system ranges' in tenant 1. A node not named keeps Stage B's start,
  replicas of an empty configuration, until this stage's placeholders. The variant beside
  it, `AnyFreshNodeBootstraps`, takes a fresh store for a bootstrap with the address book
  as voters and is caught by check 7's agreement fold on the membership scenario's five
  nodes (1 000 of 1 000 over a whole thousand, measured; the test runs a tenth of the
  tier, D-082's share); on three nodes it has nothing to do and its trace is
  byte-identical, asserted as the absence. **Every node schedule moved**, as §12 said the
  bootstrap commit would: seeds 272 and 516 no longer reach D-091's live-install hold (a
  probe over a thousand release seeds found none that does) and their pin asserts the
  absence both ways with its reason; the re-seed shape reads six replicas, the four user
  ranges by a stream each as D-081 asserts and the two system ranges by the log from index
  1, since their leaders compacted nothing, with the arm aimed at a streamed range's mark;
  `sim/tests/ranges.rs` counts six; the apply spreads read the user ranges alone. It also
  caught a bootstrap bug on every seed: a re-seeded bootstrap node bootstrapped again over
  the directory its re-seed built, so the bootstrap is confined to the configured
  directory on a start that did not re-seed. Sweeps: the premerge green at a thousand
  seeds in 2 149 s on this session's container against `main`'s 1 760 s, the node binary
  753 s where `main`'s took 487, every rate the node's sweeps assert within a seed or two
  of `main`'s at the same tier (tabled in the entry), the four node-family binaries' shard
  rows re-weighed on this tree.
- Branch `phase-3-node-folds-equivalence` (2026-09-25), off `main` at 527adcd, PROPOSED
  D-095, the owner's ruling (b) at Stage B's close: **the node's apply-lag, cross-range
  hold and coverage folds run under the incremental checker's equivalence test**, the
  line of Stage B's exit the tag names as unmet. `sim/folds.rs` gives each an
  incremental form beside D-082's whole-trace reading, kept as the reference — the
  hold's in one pass, since a hold's window ends before the apply that reports it —
  and `the_node_folds_agree_with_their_whole_trace_readings` holds fold to reading at
  eight prefixes of `min(seeds, 100)` seeds over four node variants in turn. The lag
  keeps the one verdict there is, §4's heartbeat on each range's median, asked per run;
  the hold and the coverage have no rule to break, so they are compared value for
  value on runs a variant has moved. The tripping variant is new:
  **`ApplyWaitsForEveryRange`**, Q14's grouping built as a wait, caught by the lag
  verdict on **100 of 100** seeds (worst range median 6.32 s against 20 ms) and by the
  run's other checks on 44. **The equivalence held on every seed at every prefix.** Two
  findings for the owner: the hold's median under that variant stays at 2.5 ms, since a
  stalled apply's hold is still the one job before it, which is why a threshold on the
  hold would be the wrong instrument (D-082 made it a figure, not a bound); and the
  correct node trips the per-run 20 ms median on a range on 2 of 25 seeds at a hundred,
  which the pooled per-range median the sweep asserts (3.0 to 3.2 ms at a thousand)
  does not show. Two shard rows, weighed here.
- Branch `phase-3-stage-c-questions` (2026-09-25), off `main` at 527adcd, the tree the
  tag `phase-3-stage-b` names: **Stage C's two questions before code, as PROPOSED D-092
  and D-093 with a recommendation each** (SHARD.md §12, Stage C), written so the stage
  can proceed on everything they do not block while the owner answers. D-092, question
  1: a split on a node whose block of range ids has run out is **refused at proposal**,
  the reason riding the refusal Q23 already returns, and a block at or below its
  threshold keeps a refill outstanding, resent every minimum election timeout until a
  grant of the node's run lands; no new state, no new event, and the count of such
  refusals joins Stage D's coverage rule (non-zero from CI's hundred, a zero fixed in
  the driver's draw). The wait, the reserve, the borrowed id and the provisional id are
  each rejected with the reason. D-093, question 2: check 19 gets a tripping variant of
  its own, **`SplitLeavesGap`**, every replica writing the right half from one key past
  the split key, a test instrument outside §10's count exactly as the node's
  `NodeVariant`s are; it trips the tiling fold on every seed with a split while checks
  7, 8 and 9 stay silent, so the equivalence test is asserted from Stage C on every
  seed, and `UnfreezeBeforeAbortCommitted`'s shape (e) is measured in Stage E and not
  asserted. Docs only, the footer at D-094. The same day: the tag `phase-3-stage-b` on
  527adcd, #124's D-040 move as PR #128, and the owner's three rulings at the stage's
  close taken in order after this PR — the Phase 1 and Phase 2 sweeps re-tiered for the
  premerge budget (entry first, pre-approved), the node's apply-lag, cross-range hold
  and coverage folds under the equivalence test, and #126 as Stage C's.
- Branch `phase-3-premerge-released-tiers` (2026-09-25), off `main` at 527adcd, PROPOSED
  D-094, the owner's ruling (a) at Stage B's close, approved in advance: **the released
  phases' sweeps run at CI's hundred under the premerge**, through
  `ananke_sim::released_seeds()` and `ANANKE_RELEASED_SEEDS=100`, which only
  `scripts/premerge.sh` sets, so the premerge's thousand is the current phase's. The
  sweeps that move are named by what they test and not by their file: Phase 1's nine
  (`echo`, `wal`'s four, the correct engine and its three variants) and Phase 2's 22
  (every sweep of `sim/tests/raft.rs`), 5 421.7 of the shard table's 9 613.8 cpu s; Stage
  A's engine tests and every Stage B binary stay at the thousand. Five thousand-seed
  assertions now open in the nightly alone (the betrayed-cut excuse, `RefusalNotDurable`,
  `LeaseTrustsTheClock`, the membership scenario's elections while joint and its reverts)
  and every rate line still prints at the premerge. **Measured back to back on this
  container** (4-core Xeon, D-070): **1 760 s before, 966 s after, 45 % saved**, the raft binary 764 s to 84 s and the node binary unchanged to the second; the moved sweeps print their count as 100 and every rate line still prints. The gate, CI and the nightly are
  untouched; the working agreements say where a released phase's thousand-seed assertions run.

- Merge update (2026-09-24): PR #109 (`phase-3-stage-b-stream-variants`, PROPOSED
  D-086, carrying #123's D-089 and D-091) merged `origin/main` at c178682 under the
  owner's ruling, to be gated, nightly-run and merged by the same session. Six files
  conflicted and were resolved the house way: `docs/DECISIONS.md` as the ordered union
  D-084 to D-091 with one footer at D-092 (no number collided); the shard table as a
  checked union of 129 rows, each in its own side's shard, every header recomputed (the
  night is now bounded by shard 3 at about 15 % over the ideal, which is the re-placement
  question D-086's re-weigh note already leaves with the owner); both sides' status
  bullets; and `node.rs`/`round.rs`, where both sides had fixed the same two bugs — taken
  as D-081's versions, which carry a variant each, with D-086's provenance beside them.
  **Three absence checks the merge made stale were re-read, not deleted** (D-086, "On the
  merge with `main`"): the node's snapshot threshold is each scenario's own — 12 for the
  raft-arms sweep that measures the path, `1 << 30` for `sim/membership.rs` and the
  sharded `sim/quorum.rs`, whose rates were measured with it unreached (extending D-084
  and D-085 to the path is the owner's); a store refused on the node is **counted and
  D-077's fan-out asserted of it**, after #123's nightly reached one on 1 of 10 000 seeds
  against a tripwire that said #86 was not in the tree (0 on the merged tree's thousand);
  and every "the day PR #NNN lands" clause naming a landed PR was re-read, with three
  tests renamed to what is true. **`READS_OUTSTANDING` re-measured by D-076's own rule
  on the merged tree**: the worst a replica held over a thousand seeds in release was 16
  under the raft arms on the node (seed 644), 19 on the sharded quorum scenario, 4 on
  `ranges` and membership, so the bound is **38**, and the high-water mark is now traced
  (`RaftReadsOutstanding`) and printed at every tier. The owner's provenance is in point
  12 — the original 4 was measured on a node that never ran `RetakeUnderStream`, #109
  brought that arm onto the node, and the bound was never wrong for the tree it was
  measured on, *at the tier it was measured at*: `main`'s own nightly on c178682 (run
  36008940158, seed 297) found 9 against 8 with no such arm, and the same trip was
  reported there as five variants caught, which D-091's attribution on this branch is
  shown to close. The alternative the owner declined — not counting a client's
  superseded retries — is issue #125, due in Phase 4. `RefusedReadLeft`'s pair, re-measured
  with the new bound: **0 of 1 000** on `sim/ranges.rs` at 38, whose runs are too short
  for the leak to reach it, so the catch is asserted under the raft arms on the node —
  **108 of 1 000 (10.8 %)**, 8 of 100, 2 of 20, every one by the bound — from the
  hundred-seed tier, and `ranges` keeps the leak's firing at every tier (D-076 point
  12). **The read bound turned out to be a wedge's second reporter**: under
  `SharedSnapshotDir` a wedged range's clients retry into the bound before `check()`
  reaches liveness, and on non-uniform schedules the bound is the wedge's only reporter,
  so the two wedge tests read the wedge from the liveness fold itself and tell a trip
  with no wedge apart by running the correct node on the seed (the node's failure, or
  the variant's load — seeds 41 and 74 at the thousand tier); 20 of 100 wedged by the
  check's own reading, the pair the stream half alone on 28 of 100 seed for seed, no
  assertion moved (D-086). And D-081's re-seed shape, run for the first time on a tree
  with this branch's stream fixes, has its `ServeBeforeRefusedMark` plant run past the
  runaway cap on seed 7 (401 151 records against 350 130 on `main`, the re-seeded node
  now serving), which hid clause (c)'s evidence behind the cap: (c) is asked before the
  cap, by D-081's own reasoning for asking it before (a); the correct shape is green on
  all 200 of its cap (D-086). **The first nightly on the merged tip (run 36049438254)
  was red on one seed of ten thousand, 3164, on both shards that run it** — and the
  mechanism is the per-key liveness reading, not the node: the key's only post-heal
  write was a CAS issued 47 ms before the run's end and proposed by a live leader, which
  `writes_after_heal_by_key` read as "none completed"; `677cad3` fails it identically,
  masked there by the tripwire that panicked first. The reading now leaves out a write
  pending at the run's end inside the bound, as its own comment claimed (D-086); every
  figure re-measured, `SharedSnapshotDir` 20 → 17 of 100 and the pair 28 → 25. The
  same run held the read bound at ten thousand — worst 19 against 38, the tier's own
  measurement — and counted the one refusal (seed 6695, a torn record) with D-077's
  fan-out holding. The nightly is re-dispatched on the fixed tip and the merge follows
  its verdict.

- Branch `phase-3-stream-arms-aimed`, the owner's second ruling applied
  (2026-09-24): **the timer check gains a fourth arm for the node's live install**
  (PROPOSED D-091), and **a catch on the node is attributed to the variant's own
  violation**. PROPOSED D-089's per-range aim reached a situation nothing before it did
  and the correct node tripped the timer bound in it on seeds 272 and 516; the owner
  ruled for the arm rather than a widening. An install into a live store keeps its
  incarnation (D-042, D-066), so D-063's arm — written for a run-loop incarnation that
  ends at the completion — does not apply. What stops the node's core is the **hold**:
  the node holds the one range it is installing, from the repair's capture to the
  manifest switch, and a held core takes no tick and has no timer to fire (D-066, which
  said this re-keying would be owed). The arm is fenced at both ends by named events —
  it **opens** on the install's decision, carried by the completion record and read at
  its decision time, so the exemption is never wider than the hold, and **closes** on
  the restored replica's restatement, with a crash's `RaftTerm` and a `RangeRemoved` as
  the two closes every stretch already has. It does not exempt the stretch before the
  hold, the node's other ranges, a take, a completed install with no read-back (D-063's
  staged one), or anything after the restatement; each is asserted on hand-built records
  in `sim/raft.rs`. **The correct node is green on all thousand seeds** and the two are
  pinned with their mechanism both ways
  (`seeds_272_and_516_are_a_live_installs_hold_and_the_fourth_arm_answers_for_them`).
  The second half of the ruling: every `caught`-style assertion in `sim/tests/node.rs`
  now names the check it expects (RAFT.md §5's `What catches it`), so a catch by an
  unrelated violation **fails rather than passes**, and an absence test reports a run
  that failed some other check as the node's own failure and not as the variant's catch
  — which is what one timer gap in the correct node's run was being read as, on three
  different variants. The three rates the ruling names were re-measured over the share of a
  thousand seeds their assertions use, before and after: `IgnoreIncarnation` **2 → 0**,
  `RefusalNotDurable` **2 → 0** and `AdoptionAsBuilt` **1 → 0** violations, and **none of
  the five was ever by a check the variant breaks** — the before column was three false
  catches of one bound. The arm takes nothing from the check: over the correct node's
  thousand it adds no gap and removes exactly those two, and `ResetTimerOnAnyRpc` — the
  variant the timer check is written for — is still caught on **50 of 100**, all fifty by
  the timer check, with no gap added or removed. Every one of 11 949 holds the arm opened
  over that thousand closed, 11 946 on the restatement at its own switch. Five mutations
  planted, five caught. Nothing is widened: `TIMER_TIMEOUTS`, the bound and
  every trace and schedule are untouched.

- Branch `phase-3-stream-arms-aimed`, stacked on `phase-3-stage-b-stream-variants`
  (2026-09-23): **the two stream arms aim their victim at a range it lags**
  (PROPOSED D-089), which is the owner's ruling on what D-086 took to them.
  `Fault::CrashInstalling` and `Fault::RetakeUnderStream` drew a victim from one stream
  and a range from another, so on a node the arm reached its situation only where the
  two draws coincided: the install crash reached the final chunk of the range it drew on
  **0 of 100** seeds. The range is resolved against the trace now, after the isolation
  and the heal, and lands on one the victim is behind that range's leader's compacted
  prefix of, preferring the drawn range wherever it qualifies. The arm fires on **14 of
  100** and **122 of 1 000**, so `SnapshotWithoutCurrentLast`'s injection is asserted
  from a **hundred seeds** instead of the nightly's ten thousand — the hole the ruling
  was about. Its **catch is still 0 of 1 000**, now over 122 firings rather than one,
  and is still asserted nowhere: the arm is no longer the reason, and that goes to the
  owner. `SharedSnapshotDir`'s four rates were re-measured and three did not move (the
  fault 100/100, the arm 1/100, the catch 26/100; the scramble 29 → 30 of 100), and no
  tier moves with this. The correct node's sweep floors the install arm's firing and
  asserts each arm's aims cover more than one range, which is what a constant aim is
  caught by. `Cluster::OneGroup` is byte-identical to the base — seed 42's JSONL hashes
  to `05a18a8e6f57159a703bdc0c8b37a9e52f9d083f154760abd24a53bfa6f5ea86` on both, which
  is **not** the hash D-086 records: the merge with `phase-3-stage-b-wiring` moved it by
  145 bytes before this slice, and D-086 is corrected rather than rewritten.
  **The aim reaches a situation nothing before it did, and the correct node trips the
  timer bound in it on 2 of the first 1 000 seeds** — 272 and 516, where the base is green
  on all thousand. A replica being fed a snapshot of one range completes a **live**
  install inside the window with no chunk of that range delivered in it, and none of the
  timer check's three reset arms covers a node whose install keeps its incarnation
  (D-042, D-066), so it neither hears a leader nor campaigns. No safety fold fails on
  either seed. Nothing is widened: both are pinned with their mechanism, and
  whether the check owes a fourth arm is the owner's ruling. **The gate is green and the
  thousand-seed tier is red on those two seeds until it is made.** *The owner made it,
  and the bullet above is the answer: PROPOSED D-091 on this branch, whose pin replaces
  this one's — the two seeds are green for the reason the ruling gives.*

- Branch `phase-3-stream-restarts-cap-wait` (2026-09-23), PROPOSED D-090, stacked on
  PR #107: the node gets RAFT.md:210-212's restart bound — `Outbound`'s `Counted`
  carrying the two counters both bounds are made of, `STREAM_RESTARTS = 2`, the third ask
  counting the checkpoint unusable — and the answer that keeps it from counting the wrong
  thing, `SnapshotStatus::Waiting` for a cap-wait.
  **Two bounds were measured and one of them is a finding, not a fix.** `CHUNK_RESENDS`
  was going to be corrected 4 to 8, the number RAFT.md:210 states and the node's own
  comment claimed — and the correct node trips it at *both* numbers, 3 781 give-ups at 4
  and 2 112 at 8 over 32 seeds, because the receiver answers nothing while an install
  decision is pending and the sender counts that silence as a lost chunk. Left at 4 and
  filed as **issue #120** rather than widened (D-030, D-039). And on the cap-wait's own
  bound: bounding a cap-wait by `CHUNK_RESENDS` ran to ten consecutive waits on one
  stream with four ranges over a cap of two, so a cap-wait is now counted against no
  give-up bound at all — a slot is granted to a stream *that is asking* (RAFT.md:218-220),
  so a bound on the asking is a bound on the mechanism. Measured at 100 seeds in release
  with the cap at two over four ranges: 800 cap-waits on the correct node against 2 151 as
  it stood, and a worst single stream, receiver-side, of six asks in a row against
  forty-four; 800 of 800 installs and 100 of 100 green in all three configurations. The
  pair is deterministic in `ananke_shard::install` — `CapWaitIsAStartOver`, which a node of
  one range cannot be wrong about, and `RestartsNotCounted` — and the review of this branch
  added a third check beside them, for what the node *records* rather than what it decides:
  the resend counter a cap-wait must clear and the restart counter a start-over must
  increment were both deletable with the whole suite green, and are not now.

- Branch `phase-3-lease-tier-nightly` (2026-09-23), PROPOSED D-088, off `origin/main` at
  `03e1829`: the owner's ruling on `LeaseTrustsTheClock`'s tier on the node. Its catch —
  a stale read found by linearizability — asserts from the **nightly's ten thousand**
  instead of the thousand-seed tier, because the node's own rate is **78 of 10 000
  (0.78 %)** and **6 of 1 000 (0.60 %)**, re-measured on this tree, against the one-group
  server's 4.0 %. At 0.78 % a thousand seeds catch none with probability 4.0e-4 and ten
  thousand with 9.8e-35, where the one-group assertion this tier was copied from sits at
  1.9e-18. One comparison changes, `if seeds >= 1000` to `if seeds >= 10_000`; the rate
  keeps printing at every tier and the one-group assertion is untouched. The assertion was
  *proved to fire*: with the sweep stubbed to no seeds it fails at 10 000 and passes at
  1 000, and the same stub with the gate at 100 000 passes at 10 000 — the stream-variants
  slice's bug, reproduced deliberately so this slice could be shown not to have it.

- Branch `phase-3-d049-refused-mark-key` (2026-09-23), PROPOSED D-087, on the owner's
  ruling on issue **#116**: D-049's rule is keyed on **a refused mark the answer carries**
  rather than on a rejection stamped incarnation 0. The incarnation says *which* store
  answered (D-042); whether that store holds anything of the log is a different question,
  and the old key answered it by a coincidence the one-group server has and D-077's node
  does not. `AppendEntriesResponse` gains a `refused` bit, carried in the byte `success`
  already occupied so no frame changed length and no schedule could move; the one-group
  re-seed loop sets it literally and the core sets it from `Raft::refused()`, *quarantined
  and holding nothing of this log yet*. **The one-group server did not move**: all four
  D-049 tests are figure for figure identical at 20, 100 and 1 000 seeds, including the
  sweep's-disk control's failing-seed lists. **The node has the rule's site now**: 282
  marked rejections over 1 000 seeds where the old key saw 0, the 6 679 D-085 counted
  splitting exactly into 6 397 unmarked and 282 marked, 0 answers from no store, and a
  step-down naming a follower `uncounted` where D-085 measured none in 1 394. The pair,
  `RefusedCountsForQuorum` and `RefusedNeverCounts`, is **still caught 0 of 1 000 there**,
  now for one reason and not two: nothing on the node compacts, so a re-seeded replica
  answers a marked rejection and then a success inside the same window. §10's exit
  criterion for the pair on a sharded `sim/quorum.rs` is still owed, and its one remaining
  blocker is PR #107's wiring. **After review**, two mutations this slice had not
  anticipated are closed: the mark computed once per node and stamped on its other three
  replicas — caught 20 of 20 and 1 000 of 1 000 by a new per-range clause, the dual of the
  one that was already there — and `Raft::refused()` with its `quarantined` conjunct
  dropped, caught by a new gate-tier test that reads the predicate itself, which no test in
  the tree did.

- Branch `phase-3-stage-b-quorum` (2026-09-23), PR #104, PROPOSED D-085: `origin/main`
  merged in (carrying PR #86's whole-node refusal and re-seed, D-077), and the sharded
  `sim/quorum.rs` built on the node — `quorum::node_run`: three nodes of four ranges, one
  `mark_store_lost` refusing the node and all four replicas it holds, the third node cut
  off, and check quorum asked of each range's own leader about that one node. The correct
  system passes every seed at every tier (0 of 1 000 in release);
  `NodeVariant::RefuseOneRangeOnly` is caught 1 000 of 1 000. **The finding**: D-049's own
  pair, `RefusedCountsForQuorum` and `RefusedNeverCounts`, still has **no site** on the
  node and PR #107 will not give it one. The rule is keyed on a rejection stamped
  incarnation 0 — a server with *no store* — and D-077's node rebuilds every range's store
  in a fresh engine before it serves, so it never sends one: 0 such rejections over 1 000
  seeds, `uncounted` empty in all 1 394 step-downs, both variants caught 0 of 1 000. The
  hazard D-049 fixed therefore returns on the node the day a leader can compact past a
  re-seeded replica; that goes to the owner beside issue #103. Stage B's first exit
  criterion for `sim/quorum.rs` is met for the scenario and still owed for §10's pair.
  (Issue #116 was filed on this finding and the owner ruled: the key changed rather than
  the re-seed. PROPOSED D-087, above, is that change and its re-measurement.)

- Branch `phase-3-stage-b-stream-variants`, stacked on the snapshot wiring
  (2026-09-22): **the node reaches the stream path**, and Phase 2's four stream
  variants are measured on it (PROPOSED D-086). The node's `snapshot_threshold` drops
  from `1 << 30` to the one-group sweep's 12 and `Fault::CrashInstalling` and
  `Fault::RetakeUnderStream` come back to `Schedule::draw_on_the_node`, so
  `sim/tests/node.rs` asserts the snapshot path **reached** on every seed where D-082
  asserted it absent. Reaching it found **five node bugs, all fixed here and none of
  them a bound widened**: the applied watermark left at zero at every start
  (`Cores::insert`), a live install leaving the `apply` task's applied state behind and
  the store's own caches stale (`RaftStore::restate_after_install`), and
  `SnapshotAction::Record` — D-078's follower compaction — routed to the `snapshot`
  task, which drops it, so a replica that asked once never asked for another snapshot
  again and wedged its range the moment it led. That last one tripped the **liveness
  bound on the correct node** on 3 of the first 100 seeds, and fixing it uncovered a
  fifth: a stream opened only on a snapshot record whose index matched the ask exactly,
  and the `apply` task rewrites that record on every take, so an install could lose the
  race forever — `sim/install.rs`'s seed 7, at any run length. A sixth fault was in this
  slice's own variant translation and the review found it: the node's take did not empty
  its version directory, so `SharedSnapshotDir`'s re-take *failed* instead of rewriting
  and every fold of its symptom read zero. With it fixed the variant's fault fires on every seed and its
  wedge is caught by the liveness check on 30 of 100 — 26 of 100 after the merge below,
  where one group's is 4 of 10 000
  — so it is asserted at Phase 2's own tiers and no stronger. With the five fixed the
  correct node passes every seed at the gate's twenty and CI's hundred, over 5 912
  snapshot actions at a hundred seeds (59.1 a seed, fewest on any one seed 30; 5 849,
  58.5 and 27 after the merge below). `Cluster::OneGroup` is untouched: seed 42's JSONL still hashes to
  `445f970010f9d493d489d7627543b77cccba863cb5675af4602686f5de182217`.
  **The variant tiers go to the owner**: `SnapshotWithoutCurrentLast` is caught on 0/100
  and 0/1 000 with its arm firing on 0/100 and 1/1 000, so its catch is not re-asserted
  and its one arm assertion moves to ten thousand — **nothing below the nightly asserts
  that variant**; `SharedSnapshotDir`'s
  fault fires on every seed and is asserted at every tier, its liveness catch (30/100,
  26/100 after the merge below) sits at Phase 2's own ten thousand, and two assertions
  move up on this cluster's measured rates — the scramble (17/100, 29/100 after the
  merge, at which Phase 2's hundred-seed tier would hold: to the owner) to a thousand
  and the aimed arm (1/100, 21 of 1 000) to ten thousand; and
  `IgnoreIncarnation` and the pair are blocked on PR #86's whole-node refusal, since a
  live install deliberately keeps a store's incarnation and only a re-seed changes one.

- Merge update (2026-09-23): branch `phase-3-stage-b-stream-variants` merged its base
  `phase-3-stage-b-wiring` to resolve PR #109's conflicts, carrying in D-077's
  whole-node re-seed, D-080's linearizability change, D-082's verification pass and
  D-083's adversarial-review fixes. The one code conflict is `Task::open`: the base made
  it require a **complete** checkpoint and made the node's take write D-060's checkpoint
  record; this branch rewrote the same lookup as `ananke_shard::snapshot::find_version`,
  keyed by range and by the index the core asked for. The merged code keeps
  `find_version` and D-083's completeness holds inside it — it is checked on every
  candidate, not on the record's directory alone — so an incomplete version is skipped
  for a complete take of the same index and answered with `retake` when there is none.
  Four of D-082's six `*_is_not_re_asserted_on_the_node_yet` tests are superseded by
  this branch's four real assertions, as D-082 said they should be, and their shard rows
  go with them; `AdoptionAsBuilt` and `RefusalNotDurable` keep theirs. The four
  `SharedSnapshotDir` rates were re-run on the merged tree at the share of 100: fault
  100/100 and arm 1/100 unmoved, scramble 17 → 29/100, catch 30 → 26/100. The correct
  node's own asks moved with them — 5 849 over 100 seeds against 5 912, 58.5 a seed
  against 59.1 — and the take-counter property it stands on is unmoved at 0 of 100.

- Branch `phase-3-stage-b-membership` (2026-09-22), stacked on
  `phase-3-stage-b-sweeps` (PR #101, PROPOSED D-082): **`sim/membership.rs` on the
  node** (PROPOSED D-084), the second of Stage B's first exit criterion's three
  scenarios. The scenario is one body of code driven against either of D-082's two
  clusters: five one-group servers as before, byte for byte — seed 7's JSONL hashes to
  `24358ff2…` on this branch and on the base — or five nodes of **four ranges each**,
  3 → 5 → 3 on **every** range. The half of issue #46's extension four ranges make
  possible is built and asserted on every seed: **a change of a range while another
  range on the same node is changing**. The half they cannot reach — a joining server
  fed by a snapshot in its learner phase — stays asserted on the one-group server and
  is asserted *absent with its reason* on the node, whose `snapshot` task is not wired
  (that slice follows D-082's). `SingleMajorityInJointConsensus` is re-asserted on the
  node at 14 of 100 seeds against the one-group server's 19, above D-061's five per
  cent, so its tier does not move. Liveness and availability became **per range** on
  measured bounds (a range's gap 1.33 s at 1 000 seeds against 5 s; its first write
  after a heal 1.81 s against 6 s). Eleven mutations were planted one at a time and ten
  caught, six of them only because a guard was added for them; the review's round found
  three checks asserting less than their names claimed, and the fixes are a **witness**
  on the overlap fold (the answer checked against the trace read backwards — 0 of 100
  unwitnessed correct, 38 of 100 for a fold that never clears its state), the side the
  partition actually cut, and the ranges the transfer was asked for. **Two findings**,
  both from the nightly's shard 3, red on 33 of 10 000 seeds, each seed re-run and
  classified: 30 are **issue #81** — a voter removed and re-added inside one leader's
  term, whose fix is PR #89 — and **3, seeds 6097, 7759 and 7887, were this slice's own
  per-seed overlap clause**, tripped by **the scenario's own parameter and not by the
  node**. `RANGE_STAGGER_MAX_MS` was 25 ms, the top of the range its own doc comment
  names as the one that serialises the four changes. **The parameter was fixed, not the
  clause** (D-030, D-039), and the value chosen on a ten-candidate measurement at 1 000
  seeds: 2 ms, one of only two caps leaving no seed one step from failure, against
  16.6 % of seeds at 25 ms. At 2 ms the overlap is witnessed on 1 000 of 1 000 and the
  gate and CI are green; the ten-thousand tier is re-run on the fixed tip.


- Merge update (2026-09-22): branch `phase-3-stage-b-compaction` merged `origin/main`
  to resolve PR conflicts, carrying in PROPOSED D-073 and D-074 from main and keeping
  this branch's PROPOSED D-078.

- Phase 3, Stage B in progress (2026-09-21). Merged: PR #71 the trace of §8 (D-069),
  PR #75 the checks keyed by range (D-071), PR #76 the node's wire (D-072, crate
  `ananke-shard`: `RangeId`, range-tagged batch frames, the per-peer outbox keyed by
  range, the byte-bounded inbox). Branch `phase-3-stage-b-tasks`: the node's **tasks and
  Q41's round** (PROPOSED D-073) — `ananke_shard::round`, the discipline alone, and
  `ananke_shard::node`, one `raft` task holding every core keyed by range on one ticker
  and one `apply` task over every range's jobs one at a time, with five node variants
  beside the correct round (`ananke_shard::variant`). Measured: a core's idle step costs
  **32 ns** against a pass bound of 20 µs (Apple M2, 8 cores, load 11, release, host
  time, `cargo run --release -p ananke-shard --example step-cost`), so one `raft` task
  holds 1 000 ranges' idle ticks in 0.2 % of a 10 ms tick; the replay burst after a slow
  persist is under 1 % of a tick at every disk latency the tree models and first fills a
  tick at a sync of about 10.4 s; a round with `p` persisting cores costs up to `1 + p`
  frames per peer, which is the one figure D-073 puts to the owner.
  Branch `phase-3-stage-b-ranges`, stacked on the snapshot slice: **four ranges on every
  node** (PROPOSED D-076). `ananke_shard::server::run` is the node as a running server —
  one engine, one socket, one inbox, one `raft` task on one ticker, one `apply` task, and
  a Raft store and a core per range, with the ranges fixed at bootstrap from
  configuration and each traced `RangeCreated { cause: bootstrap }`, each core seeded
  from `n{id}/r{range}/protocol` (D-057's first caller), and a range on every client
  message. `sim/ranges.rs` runs three nodes of four ranges under crashes and isolations
  whose range each arm draws from its own stream, and its trace is put through the checks
  D-071 keyed: the first trace in the tree with more than one range to be wrong about.
  Two checks were wrong and are fixed here, both caught by that sweep on its first run:
  `match_starts_are_first_rises` was keyed by the node, and the timer check's replay read
  a delivered frame as one group's rather than as the batch frame a node sends. The
  single-group server in `ananke-raft` is untouched and `sim/raft.rs`'s arms,
  `sim/membership.rs` and `sim/quorum.rs` still run on it: moving them onto the node
  needs the snapshot, re-seed and compaction paths the other Stage B slices build, so
  Stage B's first exit criterion is owed.
- Phase: 2 CODE-COMPLETE, not tagged. Overnight (2026-09-09), branch
  `phase-2-overnight`, merged to main as PR #24: stages D and E of RAFT.md's order
  and issue #22 landed (D-029, D-030, D-031), every commit gated, the correct server
  green on 100 release seeds of both sweeps with all nine sweep-tested variants
  caught.
  D: joint consensus with learners first, the configuration in force from the log
  with the `0/2/config` key, one change in flight, the 3→5→3-under-partition
  scenario (worst availability gap 469 ms against the 2 s bound at 1000 seeds;
  549.36 ms at 10 000, as SPEC §3 now states the criterion),
  `SingleMajorityInJointConsensus` caught 28/100. E: snapshots as resumable chunked
  streams of `Engine::checkpoint`, the compacted log in the core, the staged
  install committing by CURRENT-last, LostState-refused servers re-seeded under a
  durable vote quarantine (D-035), `SnapshotWithoutCurrentLast` caught
  26/100. #22: the Figure 8 driver, `CountOlderTermForCommit` caught 42/100 with
  `max_batch` at its default (was 0/100 batched). Local 10k runs on 1373601 and
  f54b468 found two correct-server false positives of the timer check against
  snapshot-fed followers (seeds 164 and 385, both pinned; D-030 and D-039). The
  sweeps now run their seeds in parallel and in four tiers, 20 / 100 / 1000
  (`scripts/premerge.sh`) / 10 000 on GitHub only (D-040). `docs/OVERNIGHT.md` is
  the session's full record.
  Before Phase 4: issue #21, client sessions.
- Nightly follow-up (2026-09-11), merged to main as PR #27: the ten-thousand-seed
  nightly's three failing seeds were fixed and pinned in the gate — 6325 by D-041
  (the crash-safe adoption and the store marker), 5909 by D-043 (versioned snapshot
  takes, pinned streams, a stream per designated follower), 7381 by a checker fix
  (an installed snapshot sets the floor exactly, D-030) — with D-042 (store
  incarnations) beside them. Then on main: D-044, a refusal is durable and a refused
  engine does no work (PR #28), and D-045, a variant is a set, with D-046, the
  sweep's safety re-check keeps its state (PR #29).
- Pinned-seed audit (2026-09-12), PR #30, branch `phase-2-pinned-audit` off main at
  `14c3e17`: the working agreements now require a pinned seed to assert its
  mechanism, never just green. Every pinned seed (164, 385, 680, 687, 5909, 6325,
  7381) asserts it through trace predicates on `sim::raft::Report`; 680 and the
  D-042 reset on 5909 reach their situation today, and the rest assert its
  absence and say why. Seed 5909's wedge was measured to be D-043's alone, with
  no stale `matched`; D-039, D-042, D-043 and D-045 carry the factual
  corrections.
- Decision and durability times (2026-09-13), PR #31, branch `phase-2-d047` stacked
  on `phase-2-pinned-audit`: D-047. Every trace record carries the
  time its step was decided beside the time it was traced (`TraceRecord::decided`,
  `Environment::decision` / `trace_decided`, `decidedNs` in a moirae `log` line's
  data), and the pre-vote and timer checks read decision time. The nightly
  34711427220's correct-server failures on seeds 1885 and 2023, and its eleven
  variant catches of the same trace-timestamp gap, are pinned for that reason;
  seeds 164, 385 and 7381 were rule gaps this does not bear on. No schedule moved
  (the echo golden hash is unchanged and the raft traces differ only by the new
  field), and every 100-seed rate is unchanged. At ten thousand seeds (runs
  34731272921 and 34749071877) every test passed and reading decision time removed
  28 catches and added none: 27 pre-vote straddles and one timer catch whose granted
  vote was traced past the bound, each named in D-047.
- Decided (2026-09-13), branch `phase-2-decided` at the tip of `phase-2-d047`, so
  carrying the commits of PRs #30 and #31: the owner approved every PROPOSED entry
  — D-032, D-033, D-035 to D-039 and D-041 to D-047; D-034 was never used — some
  with amendments, and each is now a decided entry, its code markers reading
  `D-0xx`. D-030's account of seed 164 is superseded by D-048, not edited: a local
  run, the follower about sixty-eight entries behind, no leader in the stretch the
  check flagged. RAFT.md §3 now says what a refused server does: it binds its
  socket and rejects every AppendEntries, grants and serves nothing, and takes only
  its own re-seed (D-030, D-037, D-042). D-047 keeps its two limits of evidence and
  its three open points stated, citing issues #33 and #32. The devlog,
  `docs/devlog/02-phase-2.md`, is rewritten from its draft. Not merged.
- Stage A, B, C record: A: the
  pure core, the codec with the studio decoder, the state under tenant 0 with the
  applied index in the batch and a refusal of any recovery that lost state, the four
  log invariants as folds, the paper's Figures 7 and 8 and moirae's rules as tests
  (D-025). B: the server as `raft`, `net` and `apply` tasks in `ananke-raft`'s
  `node.rs`, a single-shard key-value store with gets through the log, the
  linearizability checker in `sim/lin.rs`, and the sweep in `sim/raft.rs` under
  drops, duplicates, reordering, skew and drift, partitions, one-way blocks and
  crashes with the disk model, checking the log invariants, three rule folds,
  linearizability, pre-vote's property and two liveness bounds on uniform seeds; the
  correct server passes every seed and each of the six stage-B variants is caught
  (D-026). No reads by read-index, no leases, no membership changes, no snapshots.
- Phase 1 record: done, tagged v0.2.0 (2026-09-05). The WAL (D-018, D-019), the
  memtable and engine (D-020, D-021), SSTables with the manifest and log truncation
  (D-022), versions, snapshots, `scan` and leveled compaction (D-023), write batches,
  writes without a sync and checkpoints (D-024) are done. A store is refused rather
  than opened as a state that never existed: a missing log head and an unreadable
  `CURRENT` or manifest fail `open` unless the caller allows the discard or a fallback
  onto an intact manifest (D-022). `sim/wal.rs` and `sim/engine.rs` run the §2.8
  crash property with every §1.3 fault on, filesystem latency, crashes between polls,
  batches, unsynced writes, scans at snapshots, checkpoints opened fresh after the
  crash, and compaction under crashes; the correct code passes every seed, each of
  the three known-buggy engines and three known-buggy logs is caught. Sweeps run
  `ANANKE_SEEDS` seeds: 20 at the gate, 100 in CI, 10 000 nightly, plus a nightly
  deep-levels run of `ANANKE_DEEP_SEEDS`.
- Phase 1 exit criteria (SPEC §2.8), with evidence:
  1. Property test, random ops and random crash points, recovered state equals the
     model: `sim/engine.rs` and `sim/wal.rs`, run by `sim/tests/engine.rs` and
     `sim/tests/wal.rs`; the model is `Model::state_after`, a `BTreeMap` fold over
     the writes the faults left; three buggy engine variants and three buggy log
     variants are caught alongside. Met.
  2. 10k seeds green in CI nightly: `.github/workflows/nightly.yml`, every sweep in
     release at `ANANKE_SEEDS=10000` and the deep-levels run at 1000; run
     33986588539 on commit `85b78df`, green in 33 minutes. Met.
  3. Bench over 200k writes/s single-threaded on the real environment, a sanity
     number: `cargo run --release -p ananke-storage --example bench`, 468 writes/s
     with a sync per write, 33 523 without, 299 169 in batches of a hundred without
     (one laptop disk, 2026-09-05). Met in the shape the flag exists for.
- Last tag: v0.2.0. `ananke`, `ananke-env` and `ananke-storage` 0.2.0 on crates.io.
  Devlog: `docs/devlog/01-phase-1.md`.
- Merged (2026-09-13): PRs #30, #31 and #34; `main` at cd411b4 has dc603ea's tree,
  green at ten thousand seeds on `dc603ea` (run 34769934684). SPEC §3's membership
  criterion is now worded as the ten-timeout bound the check asserts, with the
  measured worst gap of 549.359683 ms.
- Released (2026-09-14): Phase 2 tagged `v0.3.0` on the merge of the release
  commit, with `ananke`, `ananke-env`, `ananke-storage` and `ananke-raft` at 0.3.0
  (`ananke-raft`'s first version), published by the owner. (Corrected on 2027-01-01:
  only the tag was made, and 0.3.0 was never on crates.io, D-322.) Evidence: ten thousand
  seeds green on `cd411b4` (run 34839613587) and on `a8656e8` with D-049 (run
  34852980174), the tree of `main` at 94c6a54; D-049's ten-thousand-seed record and
  the version bump follow it.
- Phase 2 backlog (2026-09-14/15), branch `phase-2-backlog` off `main` at 94c6a54, not
  merged, every commit gated, three PROPOSED entries (D-050, D-051, D-052) awaiting the owner. Issue #32:
  D-050, a term record carries when the message its step took was received
  (`receivedNs`), and the pre-vote check excuses a change taken from a message received
  before the isolation; a directed scenario (`Fault::IsolateOnTermRaise`) reaches the
  shape on 299 of 1 000 seeds, seed 4 pinned, `NoPreVote` caught on every seed; no
  schedule moved; the receipts correct D-047's causes for 3863 and 1252. Issue #33:
  D-051, a removed catch is asserted against the isolation or the flag it names, at
  every tier, and the nightlies' 28 removed catches are run through it. Issue #37 was
  not implemented: both candidate fixes are larger than the guide allows. Answering
  during repair and adoption with the refused rejection counts for nothing under
  D-049's rule once the stream has ended (no acknowledgement moves it), and a leader
  that recorded the `Installed` answer's incarnation would reset the follower's
  progress on each incarnation-0 answer (D-042) and could re-designate and re-stream
  it; making those answers count needs a new status on the wire and a D-049 rule with
  its own bound. A faster adoption has to cut two phases at once, since the median
  `Installed` to `RaftAdopted` (59.0 ms) and `RaftAdopted` to `RaftReseeded` (65.2 ms)
  already exceed the 100 ms window together; the copy that dominates the first is what
  D-041's crash safety rests on (a crash re-runs the adoption on the same staged bytes),
  and the sweep of old versions in the second is what D-043 requires before any task
  runs. Performance: D-052. Measured first (`sample`); the per-run JSONL export was
  27.24% of the raft binary and is now written when asked for; the adoption-crash watch
  (79% of the path comparisons) reads a durable-namespace version first; the pre-vote
  check reads one pass. `scripts/premerge.sh` at 1 000 seeds, warm build: 547.55 s on
  dbaec73 (mean load 11.20), 449.89 s with the export lazy (load 11.81), 374.64 s on the
  final tree 1ef6d7e (load 13.90); the raft binary 353.17 s, 320.61 s, 287.46 s across
  the three changes. (A first before-figure of 573.15 s was taken at load 15.98 and is
  not used.) The allocator is spread over the simulation with no single
  caller to take out, and `leader_now` (4.54%) and the engine model (about 4% of the
  premerge) were left under the 5% bar. Review of PR #41 (0ed490a and the docs commit
  after it): D-051's timer assertion now reads the reason off both replays at the flag
  record (a reset, the flag record or the server's status moved), exact for any trace;
  D-047's straddle reads `decided <= from < at`; the directed term-raise sweeps go
  through `checked`; D-050's rule is restated for candidacies stepped from a
  PreVoteResponse or TimeoutNow; D-052's figures compare equal loads.
- Phase 3 design and Stage A (2026-09-15/16), branch `phase-3-stage-a` off `main` at
  1570206 with `main` merged back in at a250b42, not merged, every commit gated, the
  owner's review pending at Stage A's exit criteria. The design, SHARD.md, is approved
  (PR #48) with the stage plan of §12 and the answers of §13; PR #50 added every stage's
  green ten-thousand-seed nightly to its exit and Stage A's v0.3.0-store decision, and
  PR #51 the owner's answers to the six post-approval choices. Stage A's seven items:
  D-053, RAFT.md corrected where it described what the code lacks (Q1); D-054, the
  install of a span into a live engine with its crash test, which is Q2's criterion and
  is met in the simulator; D-055, the seek, the range delete and the span checkpoint,
  with the engine sweep over all four primitives; D-056, `SimEnv`'s bounded drop-oldest
  queue per (socket, destination), which moved every pinned hash and schedule and whose
  re-audit re-pinned the `{IgnoreIncarnation, SharedSnapshotDir}` pair from seed 680 on
  seed 132 (Q16); D-057, `Environment::range_rng`, a named stream per node and range,
  called by nothing until Stage B (Q13); D-058, `sim/membership.rs` past the snapshot
  threshold, which meets issue #46 for the snapshot feed and the configuration key and
  defers the truncation revert floor and the kept-tail repair to issue #56 (Q34);
  D-059, the owner's decision that a store in 0.3.0's format is refused at open, with
  the v0.3.0 tag's own store as a checked-in fixture; and D-060, the key layout of Q5 —
  a group's Raft state under `0 / <group: u64 BE> / <purpose> / name`, user data in
  tenant 2, the store parameterised by that prefix (Q40), and the format version in a
  `RAFT-FORMAT` record read before anything writes, the format checked before lost
  state, older and newer versions refused naming both. D-061 is the owner's rule of
  2026-09-15: a variant caught on under 5 % of seeds asserts its catch at the
  thousand-seed tier, never at the gate's twenty (CONTRIBUTING.md), with the audit of every
  such assertion; it moved the lease's stale read, the WAL's betrayed cut, the
  membership scenario's election while joint, `RefusalNotDurable` (D-056) and
  `reverts_to_a_prefix` (D-058). The layout commit moved every Raft schedule and every
  pinned trace hash, and re-audited every pinned seed in one commit;
  `RefusalNotDurable`'s catch moved from seed 119, which now refuses nothing, to seed
  158. `scripts/premerge.sh` at a thousand seeds: 593.87 s at mean load 20.87, against
  D-055's 540.37 s and D-052's 374.64 s. Issues filed: #55, #56, #57 (the nightly's
  300-minute budget). A six-lens adversarial review with an independent skeptic per
  lens, including mutation testing of the new `ananke-raft` code, ran before the exit;
  its findings are fixed in 3927b56, 5698992, 5bd3574 and ae54a20.
- Phase 3 Stage B, the checks keyed by range (2026-09-20), branch
  `phase-3-stage-b-checks` off `main` at 0d76236, one of the stage's builds and not the
  stage: D-071 keys checks 1 to 4 by the group each event names, over a generic group
  key in `ananke-raft`; the history's closure by `(range, index, term)`; the timer check
  and pre-vote's property per (range, server); the checks about time per range and the
  write bound per key. It changes no behaviour, moves no pinned hash and no schedule.
  With one group a wrongly keyed check is invisible to every sweep, so each keyed check
  has a hand-made two-range case of its own and every wrong key was planted in a
  throwaway copy and shown to fail one: the table is in D-071.
  `scripts/premerge.sh` at a thousand seeds: green in 713.53 s on AC power at mean load
  29.64. The per-key write bound runs 214 ms under its 2 s on the worst key of the
  thousand seeds — a *tenth* of the bound, one of its ten election timeouts — where the
  minimum over every write ran 886 ms under it.
  An adversarial review re-ran the whole oracle and found one major gap and eight smaller
  points, fixed in fc21689 and 8ce19a3. The major one: the majority carve-out's case
  asserted the helper and not the key, so replacing both of the carve-out's *uses* with
  the cluster-wide reading passed every tier; the new case
  `a_live_ranges_gap_is_flagged_though_the_range_beside_it_has_no_majority` drives the
  consuming end and is the only case that fails under that mutation. The oracle is re-run
  whole and logged (23 rows, none green), `Report::ranges_of` loses a `RangeCreated` arm
  that could only misfire, check 4's mismatch message names the payload beside the term,
  and D-071 now says plainly that **nothing in the tree emits `RangeCreated` or
  `RangeRemoved`**, that both are trusted unconditionally until §8's check 7 exists, and
  that a refusal over-impairs by marking the node down for every range of the run — for
  the node's PR to close. The premerge at a thousand seeds on the fixed tree: green in
  625.01 s on AC power, with `slowest_write_after_heal` and every variant rate identical,
  so nothing moved.
- Phase 3 Stage B, first slice (2026-09-21), branch `phase-3-stage-b-wire`: the node's
  wire, as PROPOSED D-072. The crate `ananke-shard` exists (Q40) and holds four modules
  and nothing else: `RangeId`; the batch frame, which carries several messages each
  tagged with its 8-byte range id (Q10) and wraps `ananke-raft`'s codec byte for byte, at
  12 bytes a message and 5 a frame; the per-peer outbox, one frame a peer a flush cut
  under `MAX_FRAME_LEN`, with the overflowing message left to start the next flush's
  frame and a message larger than a frame refused at the push; and the node's inbox, one
  per node, bounded in the wire bytes each message occupied, admitting in constant time
  and refusing the arrival rather than dropping anything it has admitted. The studio
  decoder shows a frame of six messages of three ranges as six messages. `ananke-raft`
  does not depend on the new crate and still names no range. The admission examines 0
  queue entries at every length from 1 to 4 096, with room and full — the measurement
  Stage B asks for, counted rather than timed — against today's admission, which scans
  the queue. Ten planted bugs, ten caught, no survivors (the table is in D-072). Nothing
  in `sim/` changes and the single-group server is untouched. The premerge is still owed
  on AC power: the laptop was on battery throughout (D-070).
- The node's snapshot wiring is built (PROPOSED D-083): `ananke_shard::server::run`
  runs the `snapshot` task keyed by range and follower beside `net`, `answers` and
  `apply`. A take is the `apply` task's and checkpoints the range's own key intervals;
  a stream is a `Sender` per (range, follower) in frames of its own; a completed stream
  is D-066's live install of the range's two spans with its repair in one manifest
  switch, with the range held across the switch and its replica replaced by the one the
  switch built. `net` diverts `InstallSnapshot` before the inbox, which closes issue
  #96. `sim/tests/install.rs` is the directed evidence: five voters, four ranges, two
  late followers, eight streams and eight installs on every seed it runs.
- Next concrete task: re-asserting the four Phase 2 variants on the node
  (`SnapshotWithoutCurrentLast`, `IgnoreIncarnation`, `SharedSnapshotDir` and the pair),
  which the wiring above unblocks, and the directed re-seed shape (D-067). Issue #72 is
  now live rather than latent — the first live install on a node's engine makes the
  straddling read reachable (D-069, D-054) — and issue #103, which the wiring answers by
  routing a stream's answers by range, is recorded in D-083. Issue #37: a refused server's silence while it verifies,
  repairs and adopts its re-seed deposes the leader when the third server is away.
  Open follow-ups: issue #32 (the pre-vote check: a message delivered before an
  isolation but stepped inside it) and issue #33
  (assert the timer catches that decision time removes, not only print them).
  Still unfiled from OVERNIGHT.md's backlog candidates: membership changes and
  snapshots on one schedule, a studio metric for stream health, RAFT.md §5's
  Figure 8 driver touch-up, and an operator mechanism to retire a removed server.
  Issues #22 (D-031) and #25 (D-046) are closed with their resolving commits.
- Fault-model tests follow CONTRIBUTING.md's pair rule: a known-buggy variant the sweep
  must catch beside the correct one it must pass (`Journal::sync_dir_on_rotate`,
  `wal::Variant`).
- Phase 1 gate record: `FsFaults::p_bitrot` flips one bit per block per crash
  (`BlockRotted`); creating, removing and renaming a file is durable only after
  `sync_dir`, and a crash keeps a random prefix of each directory's pending operations
  (`DirectoryEntryLost`); `SimConfig::poll_budget` fails a run whose task is polled too
  often at one instant (`PollBudgetExceeded`, then a panic naming the task). The echo
  protocol keeps a checksummed journal (`ananke_server::echo::Journal`) that syncs
  every few records and rotates without `sync_dir`, and `sim/echo.rs` checks what the
  restarted node found against the trace. Pinned trace body hash: `fcbe82ee7a0ba672`
  (`19f19201df99a799` until D-056's send queue moved every schedule).
- Phase 0 record: `Environment` with `Clock`, `FileSystem`, `Network`, `Rng`; `RealEnv`
  on tokio; `sim::Sim` / `SimEnv` with the §1.3 torn-write and lost-fsync model and the
  §1.4 drop / delay / partition model; D-013 to D-017; the moirae bridge through
  `moirae-trace` and `moirae-sched` 0.0.1 (moirae ADR-009, format v2); `sim/echo.rs`
  with its pinned trace hash and the studio fixture in the moirae repo. Devlog:
  `docs/devlog/00-phase-0.md`.

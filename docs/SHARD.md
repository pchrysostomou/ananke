# SHARD.md — ananke's ranges and multi-raft

_Status: proposed 2026-09-14; approved by the owner on 2026-09-15. §13 records the
approved answer to each of its questions, and wherever the text rests on one it names
it, as (Q20). Each implementation stage turns its part into a DECISIONS.md entry as it
lands, numbered from the footer's next free entry then; no entry is written by the
approval itself. §12's stages were approved by the owner on 2026-09-15 as drafted, with
two additions: a green ten-thousand-seed nightly on a stage's branch before the stage is
tagged, and Stage A's decision and test on a v0.3.0 store. The choices listed at the end
of §13 were answered by the owner on 2026-09-15 and are recorded there. The last stage is in
since 2026-12-29, D-289 answers its list in §12 clause by clause, and the release that
ends the phase is out since 2026-12-31: the tag `v0.4.0` on 40c1a003._

**A stated assumption.** Phase 3 has no transactions: Percolator is Phase 4 (D-006, SPEC
§5). Every "atomic" below is one engine `WriteBatch` on one node (D-024), written by the
apply of one entry of one Raft group. Nothing here is atomic across two Raft groups;
where the design needs two groups to agree, it orders their entries and re-checks every
precondition at apply, where every replica sees the same state. RAFT.md's own
assumption, a disk honest about `fsync`, holds for every group, and the sweeps keep
`p_durable = 1` for the same reason (D-026).

**What this document does not inherit.** Phase 2 has ended: tagged `v0.3.0` on
0d30df5, with `ananke-raft` at 0.3.0 (D-011). 0.3.0 has only the tag and was never on
crates.io (D-322).
Checking RAFT.md against the tree found three places where it describes what the code
lacks. RAFT.md §4 describes `Scan(range)` and a scan
check; `ClientOp` has `Put`, `Get`, `Delete` and `Cas` only
(crates/ananke-env/src/trace.rs:742-770) and `sim/lin.rs` checks single keys
(sim/lin.rs:15-24, 212-238). RAFT.md §5 lists `VoteBeforePersist` and
`ApplyNotAtomicWithIndex`; `Variant::BUGS` has sixteen arms and neither
(crates/ananke-raft/src/core.rs:159-176). RAFT.md §3 gives the frame as `kind | term |
from` and lists `src/read.rs`; the code writes `kind | from | term`
(crates/ananke-raft/src/message.rs:4, 383-385) and has no `read.rs`. The first Phase 3
commit corrects RAFT.md at each of them, with forward pointers as D-048 did, removing
`Scan` and its check from RAFT.md §4 with a pointer to SPEC §6 (Q1, Q35); until then
this document cites the code where the two differ. Paths below are relative to the
repository root; `core.rs`, `node.rs`, `store.rs`, `apply.rs`, `client.rs`,
`message.rs`, `types.rs`, `snapshot.rs` and `invariants.rs` are in
`crates/ananke-raft/src/`, `engine.rs`, `wal.rs` and `manifest.rs` in
`crates/ananke-storage/src/`, `trace.rs` and `moirae.rs` in `crates/ananke-env/src/`.

Sources of truth, in order: SPEC §4, which fixes the outline; RAFT.md and the entries it
names, for everything inside one Raft group, which this document changes only where it
says so; the paper and the thesis as RAFT.md cites them. SPEC §4 names "the
Spanner/CockroachDB pattern" (SPEC §4); for mechanisms it does not spell out,
CockroachDB's range design is the reference — descriptors with a generation, meta
records keyed by a range's end key, a subsume that freezes the right-hand range before a
merge, replicas that exist before they hold data, a snapshot refused when it overlaps
another replica, removed replicas collected by consulting a newer descriptor. A borrowed
mechanism is named as borrowed and holds here by its approved answer in §13, not as a
source. Where this document and SPEC disagree, SPEC wins. The approval amends SPEC §4 in
one place, in SPEC's own text: 10 000 ranges is a non-goal of Phase 3 (Q12). The right
half's "term 1" stands as SPEC says it (Q20).

## 1. Ranges, descriptors and the meta range

**Ranges and keys (SPEC §0, §2.6).** A range is a contiguous interval `[start, end)` of
the engine's key order over encoded keys, `tenant | table | user_key` (SPEC §2.6).
Ranges tile the addressable keyspace: every key outside tenant 0 belongs to exactly one
range at any applied state of that range. Tenant 0 holds each replica's own Raft state
(RAFT.md §3) and belongs to no range. A split key falls between user keys. In Phase 3 no
key carries a version, so every encoded key is a boundary; once Phase 4 writes the
`!version` suffix (D-023), a split key must carry no suffix, so the versions of one user
key never straddle two ranges.

**The layout (Q5).** Tenant 0 holds a table per range: a replica's Raft state is keyed
`0 / <range: u64 BE> / <purpose> / name`, where `<purpose>` takes the place RAFT.md §3's
table id has today (`0 / 0 / hard`, `0 / 1 / <index>`, `0 / 3 / snapshot`,
store.rs:65-127), so a replica's whole Raft state, its descriptor beside it, is the one
key interval under `0 / <range>`. Tenant 1 is the system tenant: it holds the root's and
the meta range's records, and later Phase 5's catalog (SPEC §6). User tenants start
at 2; today's user data, tenant 1 (apply.rs:23-24), moves to tenant 2. A range may span
tenants for now. This breaks 0.3.0's on-disk format, on three conditions: the on-disk
format version is bumped; a store in the old format is refused at open with an error naming
both format versions, never misread; and the break is recorded in the implementing
DECISIONS.md entry and in the release notes of the release that ships it. The reason is
the owner's: 0.x is a release with no users, and the correctness of the layout outlives
it.

**The descriptor.** Every range has one:

```
RangeDescriptor {
    range:      RangeId,         u64, never reused (§5)
    start, end: Key,             the span [start, end); the last range's end is the
                                 keyspace's end
    generation: u64,             rises at every split, merge and configuration change
                                 of the range (Q6)
    voters:     Vec<NodeId>,     the plain configuration the range last committed;
                                 joint configurations and learners stay Raft's
                                 (RAFT.md §1) and never appear here
    state:      Live
              | Merging { right: RangeId, right_generation: u64,
                          begun: Index }                                 (§6)
              | Subsumed { into: RangeId, into_start: Key,
                           begun: Index, index: Index }                  (§6)
}
```

`begun` is the index of the `MergeBegin` entry in the left range's log, which names one
merge attempt; `index` is the index of the `Subsume` entry in the right range's log.
`into_start` is the left range's start key, by which the right range's leader finds the
left range in meta (§6, D-208).

Generations carry the rule the rest of the design rests on: **along the ownership of any
key, generations strictly rise.** A split gives both halves the parent's generation plus
one; a merge gives the merged range the larger of the two generations plus one; a
committed configuration change gives the range its generation plus one (Q6). By
induction, a range that owns a key after any change of that key's owner carries a higher
generation than every range that owned it before. So among any set of descriptors, the
one with the highest generation whose span contains `k` names `k`'s owner or an owner no
older than any other in the set names, whatever order the set was learned in. The client
cache (§3) and the meta range (below) both merge by this rule, and check 10 of §8 folds
it over every write.

**Where descriptors live.** In two places, of which one is the authority (Q3):

- *Range-local.* Every replica holds its range's descriptor under tenant 0, in its
  range's table beside the range's Raft state (Q5), written in the same batch as the
  apply that changes it: a split, a subsume, a merge, the apply of a `C_new`. A replica
  serves, applies and answers `RangeMismatch` from this copy alone (§3). By state machine
  safety every replica of a range holds the same descriptor at the same applied index,
  and check 7 of §8 folds that.
- *Meta.* The meta range holds a record per descriptor it has been told, for addressing.
  It is written after the change it records, by a request to another Raft group, so it
  may lag; it never goes back.

The two cannot be atomic with each other without a transaction spanning two groups, and
Phase 3 has none (D-006). The range-local copy is the authority, and meta is an index
that lags and self-corrects (Q3).

**The meta range's state machine.** It applies one command, `MetaUpdate { descriptors
}`. For each descriptor `d` in it, every maximal sub-interval of `d`'s span that meta
names by a record of lower generation, or names by nothing, is from then on named by `d`
restricted to it; a sub-interval named at a higher generation is left alone. Records
live under the meta span, in the system tenant (Q5), keyed by their end key, each
carrying its start, range, generation and voters, and a record partly overwritten is cut
at `d`'s boundaries in the same batch (Q4). The state after
applying a set of updates is a maximum by generation per key and does not depend on
their order, so a `MetaUpdate` may be sent any number of times by
any holder of a real descriptor: a resend whose answer was lost changes nothing, and
D-026's rule against resending a write (DECISIONS.md:851-854) has nothing to protect
here. A lookup of key `k` reads the first record whose end key is above `k`, a bounded
seek the engine lacks (§11).

A replica computes a `MetaUpdate` from the records that the update overlaps. A node keeps the
records of the meta range in memory from its first apply on, so that an apply costs what it
changes and not what the range holds. Its `apply` task alone writes them. What it keeps names
the store and the applied index that it is of, and is read anew where one of the two is another:
after an install, for a replica that was removed and came again, after a write that failed, and
at a start (D-282).

All ranges of a node lie in one engine. A walk over the keys of one range enters only the tables
that can hold one of them, by the first and the last key that the manifest has of each table. An
install puts its tables into level 0, beside those of every other range, so it asks for a round of
merges once that level holds `EngineConfig::l0_after_installs` tables (D-282).

The leader of a range sends `MetaUpdate` after it applies a change of its descriptor —
both halves at a split, the merged range at a merge, the new voters after a `C_new` —
and the node that sent it resends until the meta range's leader acknowledges it, whether
or not it still leads the range (Q3). A leader also sends its
range's descriptor when it takes office, which repairs an update lost with a leader that
crashed between its apply and its send; a periodic repair is a later parameter (Q3).
Where a store that was built after a loss can vote again, a replica that asks for votes in vain
sends it too, each time that its node asks whether the replica is still of use (§5): ten longest
election timeouts without a leader lie before the first time, and ten between two. For a right half
whose update was lost with the leader of its parent may get no leader before the meta range knows
it (D-326). Such a replica need not lead. What it sends was so at its generation, and a record of
that generation or of a later one stays. A
record may name a range that no longer exists or replicas that no longer hold it; a
client routed by it is answered `RangeMismatch` with better descriptors (§3). Check 16
folds the meta range.

**Addressing (SPEC §4).** SPEC says range 0 is found through configuration and the meta
range through range 0 (SPEC §4). There are two groups (Q4): range 0, the root,
holds the meta range's descriptor, the range-id counter and each node's lease of a block
of ids (§5, Q17) and the node records (§2, Q8); range 1 is the meta range and holds the
records of every other range; neither splits nor merges in Phase 3. Both spans lie in
the system tenant, tenant 1 (Q5). A record is about 190 bytes for keys of up to 64 bytes
and three voters, so ten thousand ranges would be about 2 MB of meta, a small part of
one 64 MiB memtable (engine.rs:154), and one range would hold it; that is arithmetic
about the layout, and 10 000 ranges is a non-goal of Phase 3 (Q12).

## 2. Bootstrapping

**What configuration names.** A server's configuration today is its id, its address, an
address book, the voters a fresh store starts with, the core's and the engine's
parameters and an inbox size (`NodeConfig`, node.rs:122-142). A node's configuration in
Phase 3 names its id and address, the addresses of range 0's replicas, and whether this
node is one of them, a bootstrap node. A client's configuration names range 0's replicas
and nothing else.

**A fresh cluster.** Every bootstrap node whose store is fresh writes, in one synced
batch before its tasks run, the same initial state, computed from configuration alone
(Q7):

- range 0, the root span, and range 1, the meta span, both in the system tenant, and
  range 2, the rest of the keyspace (Q5), each at generation 1 with the bootstrap nodes
  as voters, a hard state of term 0 and no vote, an applied index of 0 and its
  configuration at index 0. This ties the number of bootstrap nodes to the replication
  factor: §7's moves are one-for-one and never change a range's voter count, so five
  bootstrap nodes would leave every range at five voters for good. There are exactly as
  many bootstrap nodes as the replication factor, three (Q7, Q32);
- in range 0's state, range 1's descriptor, the range-id counter at 3 with no block
  leased (§5, Q17), one node record per bootstrap node, and a digest of the bootstrap
  configuration (Q7);
- in range 1's state, the meta record for range 2.

This is `initial_voters` generalised: a fresh store starts with what configuration says,
and a store that holds a configuration already ignores it (node.rs:130-135; D-029,
DECISIONS.md:1105-1110). The trace already allows a configuration at index 0
(trace.rs:443). Each node traces `RangeCreated { cause: bootstrap }` for each range
(§8), which gives the checker every range's first descriptor, voters and floor instead
of `1..=servers` (invariants.rs:289-295), and `MetaApplied { index: 0 }` for range 1's
record of range 2, which gives check 16 its first record.

**A bootstrap node whose disk was replaced.** Without a name it looks fresh too, writes the initial
state again with no vote recorded, and can vote a second time in a term its old disk
voted in. D-041's `RAFT-STORE` marker was on the lost disk, and D-042 leaves a wiped
server outside Phase 2's model (DECISIONS.md:2064-2067). This is not accepted silently:
it is issue #43, which asks for a rule that tells such a node from one bootstrapping a
new cluster (Q7). The scenarios of `sim/disks.rs` show it on this node and on one that
bootstraps nothing: there the placeholder of a range that the node held votes with an
empty log. On both, two servers lead one term, and a write is gone although a client was
told that it is done (D-305). What stands on a node's disk can now say who the node is, and
a start that goes by it founds nothing on an empty one: it waits (D-306). `ananke-server node` sets
it always (D-309). The way back is `ananke-server replace` (D-324). The node draws a new store, and
becomes a member only once both others have that one on their disks in the place of the old one
(D-319, D-323). Its engine is marked as lost before that, so it has no vote until each range has its
word, and never one on an empty log. A second disk waits until the first new store is settled (D-320).
The two faults above are those of a server without a name, as the scenarios run it.

**Who a packet is from, and whom it is for.** A node that knows who it is puts a head of 52
bytes in front of each packet: the cluster, the node, its store and its start, and the store
that the packet is for (D-308). One for another store is dropped before anything else is
looked at. So a yes to a vote that is still under way counts for nobody when two nodes have
exchanged their addresses: without that rule both lead one term. A node that is no member yet
neither sends nor takes a packet of the server, and it refuses a client in words, as every
node does with a client of another cluster.

Inside such a node each node of the cluster has a name in place of an address, `0.0.0.N:0`
for node N. Range 0's first state, its digest, its records and the routes hold the names, so
two files that differ in an address alone found the same cluster. The socket turns a name into
the place where that node was last heard. A client keeps its address. Where the node's identity
is not set, nothing of this is there: no head, and addresses everywhere.

**Who hears whom.** `NODE` has a line for each node that this one knows: its number, how many
stores that number has had, the last of them, and where it is. A packet of the server counts only
from the store on its sender's line (D-314, D-327). The head has the counts of the three that
founded the cluster as well, and they have to be the receiver's own. It says nothing of a node
beyond the three. The lines travel in the answer `Here` to an open question: the three as a fixed
list, and behind it each node beyond them, with its place. Of two lines for one number the higher
count wins, and a number without a line gets the one that is told. It is on the disk before it
counts. So two nodes beyond the three need nobody to find each other after a loss of all power.
Only the three speak for the three. A node beyond them takes their list once two of them have given
it alike, and its own answers bring nobody a store of theirs.
Who sends to a name whose line or place it does not have asks the three for it, once a second.
Two stores under one count are not to be, and the node keeps the first one that it had.

**Which disk a number beyond the three has** is range 0's to say (D-330). Each of the three that
founded the cluster has its store on the list above. Range 0 has a record of each from its first
state on, which names no store, and it refuses each change of these. The record of any other node
can name its store: `NAME CHANGES store STORE count COUNT`, behind `draining` where the node is to
go. An `AddNode` that names a store is one compared write. It goes in where the number has no record
at all, with the count 1 and by the node's name. The same store hears the record as its answer, and
any other one is refused. Three rules hold for what a record has from then on. None is ever deleted,
and no number is given twice. The store `ffffffffffffffff` stands for a node that is gone for good:
no node draws it, and nothing takes its record back. And an `AddNode` that takes `draining` back
names the store on record: it brings back a node, never a disk.

No command adds a node yet. Where no store is named, the record and the command are those of before.
Range 0 takes a real address there too, and no node is reached by one.

**A founding.** Where nodes know who they are, a cluster begins with an operator's word and at no other
time (D-309). `init` goes to the smallest of the three founding nodes, *first*. It asks the two others,
draws the cluster's number, and collects the store that each of them has drawn. It writes the three stores
down, the *list*, makes its engine, and waits until both others have said that they have the same list and
a whole engine. Only then is it a member, and the others become members by a member's word. Until then no
node votes, holds a range or answers a client, and each second first says for whom it waits. A crash of any
of them delays that and changes nothing. After a lost disk, and once a wrong file is corrected, `init` is
typed again. The three files need the same `[cluster]` for it. A disk that has the list stays with the three
of that list until that founding is given up, whatever its file names later.

`--give-up C` with an `init` says that the first node of the founding C is gone *for good*: its disk is
lost, and no machine will start with it again. First asks for that word where its own disk, or that of one
of the others, has the list of C from another first node. **Look for that other machine before you say it,
and stop the one that is wrong.** If it lives, the word is wrong. No member leaves C by it, but a node
that has the list and is no member yet goes to the new founding. C can then be left with two of its three
nodes, and once one of these loses its disk, the data of C has no majority any more and an empty cluster
stands beside it. And if two machines run as node 1 and two as node 2, by copied files with wrong
addresses, such a word can make two clusters that both serve, each with its own data.

Two rare states need more than an order. In the first, two disks have the lists of two foundings whose
first nodes are both gone, and an order gives up one. In the second, a node became a member of C after it
had answered the order that gave C up, and the third node has left C. **Look at the other two nodes of
each list before you touch a disk.** As long as one of them still has that list, the disk stays where it
is. With the file that it had then it goes on in that cluster as soon as one of the two is a member or its
first node is there, and that cluster can have served clients. Only where no other node has the list any
more is the disk's data directory moved away. Delete nothing.

**A node that joins.** It starts with no ranges and knows range 0's addresses. It is
added by an operator's `AddNode`, a write to range 0 (Q8); the rebalancer then moves
replicas to it (§7). It creates a replica when a leader's message first names a range it
does not host, uninitialised until a split or a snapshot gives it state (§5). A server
that joins without a record in range 0, and that only configuration files name, has to
be in the file of every node (D-223).

**The register of nodes.** Range 0 keeps one record for each node: its address, whether it
is to go, and how often the record has changed. `AddNode` and `RemoveNode` name the count
that they were made for, 0 for a node without a record. One that names another count is
refused, so an old copy that the network brings late undoes no newer command. One whose
effect is there already is answered as before (D-277). A node whose address a leader does not
know is looked up in range 0. That is a confirmed read, but for one case: where range 0 can
confirm none, as with two of its three voters on lost stores, its leader still tells a node
the address that it has applied. An id never changes its address, so an old answer is right.
It never says in that case that there is no record, nor whether the node is to go (D-277).

**A client's first request.** A cache miss reads range 1's descriptor from range 0 and
then the record for the key from range 1, each a read served by that range's leader by
read-index or lease (RAFT.md §1). These lookups stay out of the linearizability history
(Q36) and are advisory (§3).

**What bootstrap does not cover.** Range 0's own replicas are fixed by configuration. If
the rebalancer moved range 0 or range 1, clients and joining nodes would need another
way to find range 0; so ranges 0 and 1 stay fixed on the bootstrap nodes, and a
bootstrap node is never removed (Q9).

## 3. Routing and the client cache

**What a request carries.** `tag | client | seq | range | generation | command`: the
range the client routed to and the generation of the descriptor it routed by (Q10). A
reply is `Outcome`, `NotLeader { leader }` or `RangeMismatch { descriptors }`.
`NotLeader` names a node (client.rs:50-59); with the range in the request it is no
longer ambiguous on a node that holds many ranges. A leader that hands its range over answers
a write so too and names the node that is to lead (RAFT.md §1, D-250). Until that node leads,
it names the old one, so a client can go to and fro between the two for as long as one minimum
election timeout.

**Where a server checks, and against what.** Always against its own descriptor, never
the client's, in three places:

1. *At receipt.* A node with no replica of `range` answers a keyed command
   `RangeMismatch` with every non-subsumed descriptor it holds whose span contains the
   key, often none; its `RangeMismatch` to a command that touches no key, such as a
   lookup, carries none; while it is creating `range`, its descriptor or store in place
   and its core not yet, it answers `NotLeader` with no leader (D-195). A replica whose
   descriptor does not contain the key, or is subsumed, answers `RangeMismatch` with its
   own descriptor and every other non-subsumed one it holds that contains the key — at a
   split, the right half it created in the same apply. Nothing is proposed.
2. *At a read's serving.* The core hands a read ready at an index and the server serves
   it from applied state (node.rs:2131-2150); the server checks the key against the
   descriptor at the applied index it serves at, so a split or subsume applied between
   receipt and serving answers `RangeMismatch`. A get never enters the log (RAFT.md §3),
   so this is its last check. Today the server reads the engine's latest state with no
   version pinned (`engine().get`, node.rs:2139) while the `apply` task keeps writing, so
   "the applied index it serves at" is not yet defined: the value, the descriptor and the
   applied index must be read at one engine version (§11, raft item 15).
3. *At apply.* A command whose key lies outside the span of the descriptor in force
   before its index, or whose range is subsumed, applies as nothing: the batch advances
   the applied index and writes no user key, and the outcome is `RangeMismatch`. Every
   replica applies that entry against the same descriptor, so every replica refuses it
   alike, and check 4 of §8 now compares the effect as well as the payload. Today a
   command for any key applies (apply.rs:244-274).

The receipt check is advisory: a leader's applied descriptor lags its log. The apply
check is what makes a split take effect for proposals already in flight — a write the
parent's leader appended after the split entry, before it had applied the split — and is
safety for writes. The read check is safety for reads.

**What `RangeMismatch` guarantees.** A delivery of a write that a replica answered
`RangeMismatch` did not take effect: refused at receipt, it was never proposed; refused at
apply, its entry applied as nothing on every replica. Another delivery of the same write
may have taken effect, or may yet, since the network can bring a request late or twice. A
client that wrote again under a new number then would write in both halves of a split.
Three rules keep it from that (D-249, issue #327):

1. *The server's.* A replica looks for a write among those that it has proposed before it
   looks at its span. A copy of a write that it proposed gets the original's one answer or
   none, and no refusal, as long as the original's entry can take effect. That ends when
   another entry is committed in its place. One that is not committed ends nothing, since
   a server that still has the original can lead later. The rule holds also when a
   compaction has dropped the entry, when the replica has proposed the write a second
   time, and when the node has given the range up: it keeps the records of the 64 ranges
   that it gave up last, and a later replica of the range takes its record back.
2. *The client's.* A refusal or a `NotLeader` counts only from the server that the last
   send went to, and only for the range that this send named. An outcome counts from any
   server.
3. *The client's.* It takes a new number only if every send of the old one went to the
   server that refused it. Any other server that the write was sent to may have done it,
   or may do it yet: one that answered `NotLeader` can have come to lead before the split,
   and have proposed a late copy then.

So where the refusal is final (below) and every send went to the replica that refused it, the
client sends the write again to the range the descriptors name, under a fresh sequence number that the history pairs
with the original's (§9), and the leader keeps its record of the original (Q10). Where a
send to another server is open, the client sends nothing more, waits out the write's
deadline for its outcome from any server, and abandons it as pending if none comes. To go
on at the other half under the old number would write twice as well, since that range has
no record of what this one did. What is left open is a proposer that has lost its record:
by a restart, because the record was full, or because the node has given up 64 other
ranges since. It refuses a copy of a write that took effect, and the client writes again
(issue #21).

A refusal from a node with no replica of the range is likewise definite for that delivery
alone. At each such refusal, and nowhere else, the client asks whether the write goes on
under its number. It does, to the same range only, if every send of that number so far was
refused by such a node. Otherwise it sends nothing more, and waits in the way above. A
replica's `NotLeader` is followed as it is where no such node answered, before such a
refusal and after it. A replica's `RangeMismatch` after such a refusal ends the write's
sends too, and the write waits in the same way. With nothing to wait for, the client
abandons the write as pending at once when the key has moved to another range or every
server has refused it (D-195).

A write that goes on past such a refusal can take effect twice, where a client that
stopped at that node would have applied it at most once. The network's late copy of one
of its sends reaches the server that send went to, which leads the range by then and has
no record of the write, so it proposes it again. That server can be:

- a replica that had answered the send `NotLeader`;
- the node that had refused it, or had answered it while creating the range, once that
  node holds the range, as a voter does that had not applied a split yet;
- the replica that proposed the write, if it has restarted: it holds its record in memory.
  It also drops the oldest records once it holds more than 4,096.

The client can also send the second copy itself, while it waits on the replica that
proposed the write. If that replica has lost the lead with its record, it answers a late
copy `NotLeader`, and the client sends the write on to the leader, which proposes it
again. If the node has lost the range as well, it refuses the copy, and the client goes on
where nodes with no replica refused every other send of the write too. While the range is
being created again the node answers `NotLeader`, and the client goes on in the same way. So
it does when a `NotLeader` that the replica gave before it led comes late. Wherever the
client is still waiting when the write is proposed again, a `Cas` can answer that it failed,
though it took effect. Client sessions close all of these (issue #21; Q10).

A write that gets no answer is abandoned as pending, as today (D-026; client.rs:12-19),
because a retry across that ambiguity is a second write until client sessions exist,
issue #21 (Q11). The history treats `RangeMismatch` as it treats `NotLeader`: followed
inside the client, never a return (§9).

**Duplicates across ranges.** A leader's record of what it proposed, by `(client, seq)`,
is per server and per log (node.rs:952-957, 2031, RAFT.md §3). Because a request names its
range, a copy the network delivers to another range's leader is refused at receipt and
never proposed there, and a range's map needs no knowledge of another's.

**Why a resend takes a fresh `seq` (Q10).** A leader skips a request whose `(client,
seq)` it recorded while that entry is still in its log, and answers it only "when that
entry applies, once" (node.rs:873-879). A `MetaUpdate` (§1) and a refill of a node's block
of range ids (§5) are the exception: once the entry has applied, the leader proposes a copy
of it again. A node sends either until it is answered, the network can lose the one answer,
and either may apply twice (D-210). Suppose a write is refused at apply in P after a
split, R later merges back into P, and the client follows R's `RangeMismatch` back to P.
Resent under the same `seq` to a leader of P that has not changed, with the entry not
compacted, it finds the record, proposes nothing and never answers, and the client
abandons a write that never took effect. Having the leader forget a record once its
entry applies with an effect other than `applied` opens a worse hole, which review
found: the refused write, forgotten, is resent and applied in R; R merges back into P;
and a delayed network copy of the original reaches P's leader, which no longer
remembers it and proposes it; it applies, and one operation has taken effect twice. That
hole is the same class as the duplicate proposal seed 42 found in Phase 2, a request the
network duplicated proposed twice and a compare-and-set applied twice (D-026,
DECISIONS.md:872-876). So
the leader keeps its record of the original, which goes on deduplicating copies of it
as D-026 does (DECISIONS.md:856-857), and the resend goes under a fresh `seq`, which the
history pairs with the original's (§9).

That is so where the refusal is final. After one that is not, the client goes again under the
number that it has, and a leader that kept its record would never answer it. So an entry that was
refused at its apply leaves the record then, and only its own place in the log does. The late copy
above gets in by that no more: R comes back into P by a merge, and a request from before a merge is
refused (the fence, below; D-267).

**The client cache.** An ordered map from end key to descriptor, with a leader hint per
range. It merges by the generation rule of §1: a descriptor learned replaces the cached
entries it overlaps that carry a lower generation, and where an entry of a higher
generation overlaps it, the entry stays and the learned descriptor is dropped for that
part. Descriptors are learned from meta lookups and from `RangeMismatch`. A
`RangeMismatch` that carries nothing keeps the entry and evicts nothing: the client,
where it goes on, tries the range's hint, then its cached voters, then every other
server, passing over each that refused it, and once every one has, the range is looked
up, at once for a get, and for a write, which is abandoned, at the client's next route to
it (D-195); `NotLeader` updates the hint; a get with no answer
tries another replica, a write with no answer is abandoned, as the sweep's client loop
does today for one group (sim/raft.rs:3015-3042), which has no cache, no lookup and no
`RangeMismatch` to follow
(§11, raft item 16). The cache is advisory: with the three checks above, a stale cache
costs a round trip and never a wrong answer. That is the
rule §10's `TrustStaleDescriptor` breaks.

**How routing converges.** After a split a client with the parent's descriptor sends a
right-half key to the parent, whose `RangeMismatch` carries the right half's descriptor:
routing converges without meta. After a merge a client sends a right-half key to the
subsumed range; a node that still holds it frozen answers with its own descriptor and
the merged range's if it holds that; a node that holds neither answers with nothing, and
the client goes on to the other servers and reads meta once every one has refused, as the
client cache above says (D-195); meta names the merged range once its leader has sent the
update (§6). After a move the client's replicas may have left; a node that no longer holds
the range answers with what it holds, and the client moves to another replica (D-195);
`NotLeader` hints reach the new ones, and `RangeMismatch` with the new voters corrects
the cache.

**A frozen range holds the key and serves nothing** (§6), so its refusal names the range
itself, and a client that only routed again would come straight back. The client waits for
20 ms, as after the refusal of a replica that lags: a merge that goes well ends in a few
round trips. Then it asks meta where the key is, and goes on to another voter of the range
that it knows then. It does the same after each such refusal, until the range serves again
or meta names another. It goes to another voter because a replica refuses by its own
descriptor whether it leads or not: one that is cut off from the others stays frozen when
the freeze has ended.

So a read goes. A write does not, because a frozen range's refusal is not final: a
freeze can end, and the server keeps no record of the write that it refused. The network
can bring a copy of the request after the freeze, and the server would propose it,
beside the write under a new number. So a new number needs a final refusal: the range's
own descriptor in it is at least as new as the one that the request named and does not
hold the key, or another range in it holds the key at a newer generation. And as before,
every send of the number went to the server that refuses. Until then the write keeps its
number and the range, waits as above, and goes back to the server that refused it. After
a completed merge that server gives the final refusal, or none if it has proposed the
write itself: between two freezes, or before the freeze, which then made the entry
nothing at its apply. Such a write is refused once and hears nothing after that, so its
client abandons it as pending. An operation ends at its deadline and is sent nowhere
after it. A write that is still waiting then is abandoned as pending, and the client's
next operation on the range asks meta first.

**The fence: a range refuses the writes from before a merge** (D-267). A split takes a key from a
range, the range refuses a write of it, and the client writes again in the right half. A merge can
give the range the key back. Then a late copy of the first request finds the key and no record, and
the write would take effect twice. (A request whose write had an entry behind the split was refused
where that applied. Its leader keeps the record while the entry stands in its log, and answers no copy.
Once it has failed, it has no record either.) So a descriptor has `since`, the generation at which its
range
last gained keys by a merge. A write that names a lower generation is refused, whatever its key:

- when it is received, by the generation in the request;
- and again when its entry applies, since a leader can take it in before it has applied the merge. A
  range that has merged writes the client's generation into the entry for that. The log of a range
  that never merged has the bytes that it always had.

The refusal shows `since`, which never falls, so it is final for a request that named less. The
client goes on in the same range under a new number, if every send went to that server.

It is not final for a client that knew of the merge before its leader had applied it: that leader
wrote no generation into the entry. The write keeps its number, waits as above, and goes back to the
server that refused it, whose range is as new by then as the client's descriptor. A replica that lags
shows an older one, and from there the client goes on to the next voter.

## 4. Multi-raft: one ticker, batched frames, and what breaks at 1 000 and 10 000 ranges

Phase 3 builds batching per peer and proves it at 1 000 ranges. 10 000 ranges is an
explicit non-goal of Phase 3, and SPEC §4 says so (Q12). The figures below for 10 000
ranges are arithmetic from today's constants, kept as the analysis behind that
decision; nothing in Phase 3 promises that 10 000 ranges run.

**Today's unit is a group.** One server is one Raft group. `run` binds one socket and
spawns `net` (node.rs:349, 357), `apply` (node.rs:1088) and `snapshot` (node.rs:617-618),
and runs the `raft` loop itself, racing its inbox against one `sleep_until` per tick
([node.rs:1032–1044][single-group-ticker]); its engine spawns a `flusher` (engine.rs:969) and a `wal-writer`
(wal.rs:647). Each `run` takes its own listen address and engine directory
(`NodeConfig`, node.rs:122-142), so N groups in one process are N `run` calls, each with
all of that. Nothing on the wire, in the store or in the trace names a group: a frame is
`kind | from | term | fields` (message.rs:1-8), the Raft keys are fixed names under
tenant 0 (store.rs:65-127), and every `Raft*` event names a server alone
(trace.rs:368-652).

**The constants the arithmetic uses.** A tick is 10 ms (core.rs:377); a leader
heartbeats every 2 ticks, 20 ms (core.rs:374); election timeouts are 10 to 20 ticks
(core.rs:373); the sweep uses the same, `ELECTION_MIN` 100 ms and `TICK` 10 ms
(sim/raft.rs:106-108). A heartbeat is an AppendEntries with no entries: kind, sender and
term, then previous index, previous term, commit, `sent` and an entry count of zero,
53 bytes; its response is kind, sender, term, a success byte and six u64 fields
(previous index, match index, hint, echo, local clock, incarnation), 66 bytes
(message.rs:381-440). A step that appends nothing and changes no term, vote or
configuration persists nothing (core.rs:1278-1298), so an idle follower never syncs. An
engine's memtable is 64 MiB and its log segments 16 MiB (engine.rs:154-155). The log
above the last snapshot lives in the core's memory (D-025, DECISIONS.md:811-812) until
the leader's log is `snapshot_threshold`, 4096 entries, past its last take
(core.rs:381). Only a leader compacts: `maybe_compact` returns at once on any other role
(core.rs:1830-1833), and a follower's log shrinks only by truncation (core.rs:1693) or
when an install replaces its store, since `RaftStore::open` deletes log keys only at or
below the snapshot record (store.rs:686-690). A follower's in-memory log therefore grows
without bound while its range takes writes. An entry of a 64-byte command is 85 bytes on
the wire (message.rs:347-354); in memory an `Entry` is two `u64`s and a `Payload` whose
largest arm is a `Configuration` of three vectors (types.rs:23-30, 67-88), about
88 bytes by its field types (not measured), plus the command's 64 heap bytes, so at
least 152 bytes, and on a follower the command is a slice of its whole AppendEntries
frame (message.rs:324), which it keeps alive. 4096 such entries are at least 608 KiB. A
leader remembers up to 4096 proposals (node.rs:2031). A snapshot chunk is 256 KiB
(core.rs:382), one outstanding per
stream, and a leader streams to every designated follower at once (D-043). The sweep's
inbox holds 128 messages (sim/raft.rs:2859) and drops the oldest heartbeat of any sender
first (node.rs:1952-1999). `RealEnv` queues 1024 frames per destination
(crates/ananke-env/src/real/net.rs:30); `SimEnv` bounds nothing
(crates/ananke-env/src/sim/net.rs:271-275). A frame is at most 16 MiB
(crates/ananke-env/src/net.rs:25). Every frame the simulator carries is a `MessageSent`
record holding its payload and a `MessageDelivered` record
(crates/ananke-env/src/sim/net.rs:150-158, 271-285); a raft sweep run stops at
400 000 records (`TRACE_CAP`, sim/raft.rs:136).

The tables assume three replicas per range, leaders spread evenly, and ranges with no
client load; a per-node figure assumes ten nodes, the balance scenario's count (Q30). A
loaded case follows the tables. Nothing below is measured.

**Today's shape at scale**, R ranges as R groups of three `run` calls:

| | per range | 1 000 ranges | 10 000 ranges |
|---|---|---|---|
| heartbeats and responses | 200 frames/s | 200 000 frames/s | 2 000 000 frames/s |
| their bytes | 11.9 kB/s | 11.9 MB/s | 119 MB/s |
| core ticks, each a timer wake | 300/s | 300 000/s | 3 000 000/s |
| tasks, six per replica | 18 | 18 000 | 180 000 |
| sockets (`RealEnv` TCP connections, two peers each) | 3 (6) | 3 000 (6 000) | 30 000 (60 000) |
| WAL writers, each its own fsync stream | 3 | 3 000 | 30 000 |
| memtable budget | 192 MiB | 187.5 GiB | 1.83 TiB |
| sweep records from idle heartbeats alone | ≥ 400/s | ≥ 400 000/s | ≥ 4 000 000/s |

At 1 000 ranges this shape does not fit a process, and a sweep run reaches `TRACE_CAP`
within one virtual second of idle heartbeats.

**The unit is a node.** A node owns the tasks, the socket and the engine, and hosts many
groups (Q2, Q14):

- One socket. `net` decodes a frame into messages each tagged with its range. One inbox
  per node takes them, bounded in bytes, with admission in constant or logarithmic time
  (Q14; §11, raft item 11).
- One `raft` task holding every core on the node, keyed by range, driven by one ticker:
  each tick steps a `Tick` into every core, and each message steps into its range's
  core. A round is a tick's steps, or the messages drained since the last round. The
  task keeps the order RAFT.md §3 and D-026 fix for a step's outputs — the `raft` task
  "executes every output in order, awaiting each `Persist` before the `Send`s that
  follow it" and traces a step's events once they are durable (RAFT.md:562-564;
  DECISIONS.md:831-834) — per core, and needs no superseding entry (Q41). In each round
  it:
  - flushes, before the round's sync, every send RAFT.md §3 already lets leave early:
    the sends that precede a core's `Persist`, and all sends of a core that persisted
    nothing. A step's `Persist` is the first of its outputs (`finish`,
    core.rs:1277-1300), so the sends that precede one are those of the core's earlier
    steps in the round;
  - submits the round's persists together, so the WAL writer's group commit syncs them
    once (wal.rs:16-20, D-018);
  - flushes each persisting core's later sends when that core's own persist resolves,
    and steps that core no further until then.

  The order covers every output, not only sends. Every output that follows a core's
  `Persist` — its sends, `Apply`, `ReadReady` and `ReadDropped`, snapshot actions and
  the step's trace events — is executed only when that core's own persist resolves, as
  `execute` handles each of them only after `store.persist(..)` returns today
  ([node.rs:2447–2559][single-group-outputs]). Before the sync go only the outputs that precede a core's
  `Persist` and all outputs of a core that persisted nothing. An `Apply` handed out
  early would let the `apply` task make an applied index durable above the durable log,
  since a follower's step appends entries and pushes `Apply` for them in one step
  (core.rs:2514-2522) and the apply job is built from the core's memory
  (node.rs:2062-2071); a trace event handed out early would put a `RaftAppend` or
  `RaftCommit` in the trace before it is durable, which D-026 keeps from happening even
  under `SendBeforePersist`, "so the trace says what is durable" (DECISIONS.md:832-834).

  A `ReadReady` does not serve its read there and then. The read joins a row, and the task
  serves the row once the event's other outputs are out and before it takes the next event,
  one read at a time and in the order in which the cores confirmed them. Before each read it
  steps every tick that was due when that read's turn came, so a row of reads holds up no
  heartbeat and no election timeout of the node's ranges, however long it is. When its turn
  comes the task asks once more whether the node leads the read's range and whether the range
  stands still for a removal, a merge or an install. If the node does not lead it, or the
  range stands still, the read is given up, as `ReadDropped` gives one up. The host looks up
  the descriptor at that turn too, so a split applied meanwhile answers `RangeMismatch` (§3).
  All other messages wait for the end of the row, as they always did (D-279).

  A message for a core whose persist is outstanding is still taken from the inbox, and
  is held for that core, counted against the node's byte bound (Q14); a tick that
  falls due meanwhile is held as one tick. Once the persist resolves, the held messages
  and ticks are stepped in the order they arrived or fell due, every missed tick
  stepped, none collapsed, as today's loop steps each tick it missed while `execute`
  awaited a persist ([node.rs:1032–1044][single-group-ticker]). With `copies_on_demand` one word
  goes before all of them: that a record of the range is on the disk, so that its log may be cut
  (RAFT.md §1, D-301). Each append that was held persists again, and a leader has the next one on
  its way. Behind them that word would wait for as long as entries come in at the speed of the
  disk, and the log would grow meanwhile. The task itself is late if
  its process did not run for a while. Then a round waits for the ticks that were due when the
  task took it, all but the last, if an append in it is of its core's own term or of a later
  one (RAFT.md §1, D-215). Before a tick that would end the office of a range which the node
  leads, for want of answers, the task steps the answers to that office which wait: those in
  the round in hand first, and then those in the inbox (D-279). A range that is held keeps its
  order, and nothing is taken for it. Sends leave through a per-peer outbox, one frame
  per peer per flush, cut under `MAX_FRAME_LEN`, less the head of a node that knows who it is
  (§2, D-308). Figure 2's discipline (RAFT.md §1)
  holds per group: no output of a core is executed before a persist that precedes it
  in that core's outputs is durable, and no step of a core runs on state its own disk
  does not yet hold. No output of a core that persisted nothing waits on a sync. Each
  step still stamps its own decision time (D-047).
- One `apply` task per node, applying every range's entries, snapshot takes and
  structural batches one at a time; if that is too slow, several ranges' ready applies
  are grouped into one synced batch inside that task, never more tasks (Q14). Under
  D-036 a take is a job between two applies and "applies wait behind the take"
  (RAFT.md:177-181), so one range's take stalls every range's applies on the node. So does a
  job that waits for an install of its range (§5, D-220). Takes do not stall it in a row: after a
  take each range has up to four of its jobs that wait then done before the next one begins. A job
  may so be done before a take of its own range that was asked for sooner, and the take is of a newer
  index. Two orders stay behind the takes of their own range: the deletion of a replica, and the
  word that a replica stands still for the install that ends it. A merge stays behind the jobs of the
  range that it takes in, but for its takes. What comes while those jobs are done waits behind the
  next take. So no take waits for ever, or for the whole line of one busy range, and the first four
  jobs of a range wait for no more than one take, but for those two orders, and but for such a merge
  with what stands behind it in its own range (D-278). One
  `snapshot` task whose streams are keyed by range and follower, with per-node caps on
  the streams received and assembled, one assembly per (range, sender), and no per-node
  cap on streams sent that would stop a leader feeding all of a range's designated
  followers at once (Q14; D-043). The `snapshot` task sends its chunks on its own socket
  handle, as today (node.rs:617-630), in frames of their own and not through the
  per-peer outbox (Q41), so a chunk never shares a frame with a heartbeat.
- One engine, each range's Raft state under tenant 0 in a table of its own (Q2, Q5).
- A core's private generator is seeded from the node's protocol stream when its
  incarnation starts (node.rs:566, core.rs:932). With many cores on a node a core's seed
  would depend on how many drew before it, so a split would move every later range's
  election timeouts, which D-017 exists to prevent (DECISIONS.md:336-341). Each core
  draws instead from a named stream per node and range, `n{id}/r{range}/protocol`,
  through a new `Environment` method, decided before the stage that first pins Phase 3
  seeds (Q13).

**Heartbeats (SPEC §4).** SPEC asked that ten thousand ranges not mean ten
thousand heartbeat streams; as amended with this approval it keeps the shared ticker and
the batcher per peer pair and makes 10 000 ranges a non-goal of Phase 3 (Q12). There are
three ways to share heartbeats, not exclusive, and Phase 3 builds only the first:

- *Batching*: every group's AppendEntries and response stays as it is, many to a frame.
  The lease's `sent`, `echo` and `local` (RAFT.md §1, as built, D-028), read-index
  rounds, check quorum's per-follower marks and D-049's rule for refused followers stay
  per group and unchanged. Frames per node pair stop growing with ranges; bytes and core
  steps do not.
- *Coalescing*: one heartbeat per node pair per interval carrying each range's term and
  commit. A follower's lease promise is made per request and per group, measured from
  that request's `sent` (RAFT.md:99-106, 126-140); a coalesced heartbeat must carry
  every group's `sent` or restate the promise per node pair and show that sufficient,
  and no argument in RAFT.md or DECISIONS covers that. If a heartbeat entry is range,
  term, commit and `sent`, 32 bytes, and a response entry range, term, a success byte,
  `echo` and `local`, 33 bytes (an assumed layout, with the store incarnation once per
  frame), a range's idle traffic is 100 × 32 + 100 × 33 = 6 500 bytes a second against
  batching's 13 500: 6.5 MB/s over the cluster at 1 000 ranges and 65 MB/s at 10 000, a
  factor of about two. Unless the receiving node answers for its cores without stepping
  them, core steps do not change.
- *Quiescence*: a range whose leader has nothing to send and whose followers have all
  matched stops heartbeating and ticking. A quiesced range's idle steps and bytes go to
  nothing, so an idle node's 500 000 steps a second at 10 000 ranges fall to those of
  the ranges not quiesced; its first proposal pays a wake, the leader's next
  AppendEntries. But a quiesced follower has no timer to notice its leader's death, a
  quiesced leader runs no check quorum ([RAFT.md:375–389][raft-check-quorum]) and holds no lease, and noticing
  a dead leader needs a signal the tree does not have; CockroachDB uses a node-liveness
  record for it.

Coalescing and quiescence get their own decision in a later phase, and no lease or
check-quorum redesign happens inside Phase 3 (Q12). The rest of this section says where
batching alone stops holding.

**The shape at scale**, batching only. The ranges led on node `a` with a
follower on node `b` number 2R / (N(N − 1)) for N nodes: 22 at 1 000 ranges and 222 at
10 000 on ten nodes. A leader heartbeats on one phase of the two-tick interval, set by
when it took office, and nothing assigns phases, so all of a pair's ranges may share one.
Under Q41's round, a round flushes once before its sync and again as each persisting
core's persist resolves. A round in which no core persists flushes once, and an idle
step persists nothing (core.rs:1278-1298), so an idle tick's round sends each ordered
pair at most one heartbeat frame; the responses to one arriving frame leave in one frame
if one round drains the whole frame, and in several if the inbox splits it across drain
rounds, which an inbox of the sweep's 128 messages against 200 arrivals a tick at 1 000
ranges can do. So an idle ordered pair carries one heartbeat frame and one response
frame per tick, 200 frames per second, 18 000 over ten nodes, whatever the range count,
only while frames are drained whole. A round with persists adds, per peer, a frame for
each later flush that has sends for it; how many flushes that is depends on how the
group commit resolves the round's persists, which the node's stage measures. A node that
is asked to traces each round, and then a check holds it to one frame for a peer and one
more for each persist (§8, `NodeRound`; D-274). A range id adds 8 bytes to each message
(Q10): 61 and 74 bytes.

**A disk that is slower than the clients** makes them wait (D-334). The engine lets four full memtables wait for its
flusher, and a node asks it for room before each write of a client is proposed, before the step of each append that
brings entries, and before each entry is applied. The `raft` task itself never waits, so the node goes on with its ticks,
heartbeats, votes and reads, and a slow disk costs no leader its office. The writes that wait take as many bytes as the
inbox may, and the appends half as many.

| | 1 000 ranges | 10 000 ranges |
|---|---|---|
| frames per second, ten nodes, frames drained whole | 18 000 | 18 000 |
| messages in a frame, phases spread evenly / all on one phase | about 11 / 22 | about 111 / 222 |
| largest frame, all on one phase (22 or 222 responses of 74 bytes) | 1 628 B | about 16.4 kB, against 16 MiB |
| bytes per second over the cluster | 13.5 MB | 135 MB |
| bytes out of one node | 1.35 MB/s | 13.5 MB/s, about 108 Mbit/s idle |
| replicas per node | 300 | 3 000 |
| core steps per node per second: ticks, heartbeats as follower, responses as leader | 30 000 + 10 000 + 10 000 | 300 000 + 100 000 + 100 000 |
| steps in one tick of the one `raft` task: ticks and arriving messages | 300 + 200 | 3 000 + 2 000 |
| messages arriving at a node per tick | 200 | 2 000 |
| tasks per node | 6 | 6 |
| memtable budget per node: the one that is filled and four full ones (D-331) | 320 MiB | 320 MiB |
| in-memory logs of the node's leader replicas, each at the threshold with 64-byte commands (100 or 1 000 × 608 KiB) | about 59 MiB | about 594 MiB |
| in-memory logs of the node's follower replicas under writes | unbounded | unbounded |
| payload bytes a run of an assumed 20 s holds in `MessageSent` records (a run's length is its schedule's, sim/raft.rs:777-790) | about 270 MB | about 2.7 GB |

If a step costs `c`, an idle tick costs 500 `c` at 1 000 ranges and 5 000 `c` at 10 000, and
the task falls behind its ticker once that exceeds a tick of 10 ms: at 10 000 ranges, once
`c` passes 2 µs. A core alone steps in 27 to 373 ns while its range is idle (D-073). On a
whole simulated node that holds a thousand replicas a tick takes 0.8 to 1.3 ms, with what
the `raft` task does around its cores, and without the reading of the frames that come,
which is another task's. Three such nodes send each other the 200 frames a second for each
ordered pair, and 14.3 MB a second in all (D-273).

**The loaded case.** Suppose some ranges on a node take writes. Under Q41's round a
core's sends wait only on its own persist: the sends of a core that persisted nothing,
and the sends that precede a persist, leave before the round's sync, as RAFT.md §3 lets
them today. A core that persisted sends nothing more and steps nothing more, ticks
included, until its persist resolves. The round's persists share one sync through group
commit (wal.rs:16-20), so a persisting core waits on a sync that carries other ranges'
writes too, but a range that persisted nothing waits on no sync. The WAL writer takes
everything queued as one group and syncs it once, so records queued while it syncs form
the next group (wal.rs:16-20); since the task goes on stepping cores that persisted
nothing while a sync is outstanding, a later round's persists can be submitted behind
it. So the delay syncs add to a persisting range is up to two syncs, the one in progress
when its persist was submitted and its own group's, each 100 µs to 2 ms per disk
operation on the sweep's disk (sim/raft.rs:2807-2808); the tree records no real disk's
`fsync` latency, and a shared or failing disk can take far longer. The delay is the same
at 1 000 ranges as at 10 000; what grows with ranges is how many groups persist while
one slow sync is outstanding. Against it: heartbeats every 20 ms and a minimum election timeout of 100 ms
(core.rs:373-377); a lease promise measured from `sent` and so shortened by any delay
after the request is built (RAFT.md:126-137); check quorum every minimum election
timeout; and the drift guard's window of 400 ms (core.rs:379), whose fastest response
per window absorbs the delay only if some persist in the window resolved quickly. A sync
of a few milliseconds costs little. A sync longer than about 80 ms, a minimum election
timeout less a heartbeat interval, is to every range led on that node that persisted
while it was outstanding what a crash is: its leader steps no tick and sends no
heartbeat, and its followers' timers fire together. A range led on that node that
persisted nothing keeps heartbeating.

**What breaks at 1 000 ranges**, batching only:

- Nothing on the wire or in the process while idle: 13.5 MB/s over the cluster and
  50 000 core steps per second per node.
- Under load, a slow sync on one node: one sync past about 80 ms starts an election in
  every range the node leads that persisted while the sync was outstanding, up to about
  100, and every leader elsewhere whose majority needs that node's responses for a range
  that persisted waits with them; check quorum steps down any whose other follower is
  also slow.
- The sweep's trace. Ten nodes' frames alone are up to 36 000 records a second, so an
  assumed 20 s run passes 400 000 records at any range count once every pair carries
  traffic; 270 MB of payload sits in `Sim`'s trace and is copied at the end
  (sim/raft.rs:3552, 3573), once per seed running in parallel (D-040); the JSONL export
  of every record was already 6.9 % of the raft binary's time at D-046
  (DECISIONS.md:2856-2866).
- The inbox. 200 messages a tick against a capacity of 128: unless the `raft` task
  drains it within the tick, the policy drops the oldest heartbeat of any range
  (node.rs:1952-1999), which costs a follower its timer reset and a leader a promise.
  Each admission also scans the whole queue, once to count its messages and up to twice
  to find a victim (node.rs:1968-1990; queue.rs:103-110 in `crates/ananke-raft/src/`),
  so a tick's admissions cost arrivals × capacity; the node's inbox is bounded in bytes
  and admits in constant or logarithmic time (Q14; §11, raft item 11).
- PCT's hint. It counts one poll per node per millisecond
  (crates/ananke-env/src/sim/mod.rs:155-164), which sets the change-point rate (D-016,
  DECISIONS.md:314-318); a node's work grows with its ranges and the hint does not.
- Recovery. With one engine per node (Q2) a lost table refuses every replica on the node
  (store.rs:648-650; engine.rs:1127-1136; Q15): 300 re-seeds, each a stream from its own
  leader, up to 300 × 256 KiB = 75 MiB of chunks outstanding toward one node, less where
  the node's cap on streams received holds some back (Q14), and the install silence
  D-049 measured at a median of 185.6 ms (DECISIONS.md:3414-3433) falls on every range
  with a replica there. As built the 300 streams cannot run at once: a node's receiver
  stages under one directory and holds one stream, and a chunk of another identity
  abandons the stream in progress (snapshot.rs:92-94, 859-915), so they restart each
  other until §11's raft item 14 keys staging by range.
- Quarantine. Each of those 300 replicas is then on a re-seeded store and never votes
  again (D-035; RAFT.md:530-533). Where rebuilt stores vote again, as on the nodes of the program
  (D-316), this holds of a replica only until its leader has told it so. Once two nodes have each lost a table, the ranges with
  replicas on both, 8 of every 120 placements of three replicas on ten nodes, about 67,
  have one replica that can vote: each can keep a leader it has and cannot elect one, and
  those whose leader was on either refused node have none. The rebalancer moves
  quarantined replicas off (Q33), but a move needs the range's leader: a range with two
  quarantined replicas and no leader can neither elect nor be moved. That is not
  accepted silently; it is issue #44 (Q33).
- A node's crash starts about 100 elections, one per range it led, within one election
  timeout.
- Follower logs. A node's 200 follower replicas compact only by install (above), so under
  steady writes their in-memory logs grow until something re-seeds them (§11, raft
  item 13).

**What breaks at 10 000 ranges**, batching only, and why 10 000 ranges is a non-goal of
Phase 3 (Q12):

- The wire and the CPU of ranges with nothing to do: 135 MB/s over the cluster and
  500 000 core steps a second per idle node. This is the cost SPEC's first wording named,
  and batching does not remove it: coalescing halves the bytes, to about 65 MB/s, and
  leaves the steps; quiescence removes both for quiesced ranges and needs a liveness
  signal. Neither is built in Phase 3 (Q12).
- The `raft` task's tick: 5 000 steps per 10 ms tick while idle, more than it can take
  at a step cost above 2 µs.
- Under load, a slow sync on one node: one sync past about 80 ms starts an election in
  every range the node leads that persisted while it was outstanding, up to about
  1 000.
- The inbox: 2 000 messages a tick, each admission a scan of the queue as built.
- A node refusal: 3 000 re-seed streams toward one node, up to 3 000 × 256 KiB =
  750 MiB of chunks outstanding; a node crash: 1 000 elections.
- Quarantine: after two nodes have each lost a table, about 667 ranges with one replica
  that can vote, unable to elect a leader, and those with no leader unable to be moved
  (Q33, issue #44).
- In-memory logs: about 594 MiB per node for its leader replicas at the snapshot
  threshold (four times as much for each that streams its last snapshot meanwhile, D-250), and its 2 000 follower replicas' logs unbounded under writes.
  With `copies_on_demand` each log has a bound on its bytes too, a follower's as well (RAFT.md §1, D-301). There is none for the node.
- The simulator: 2.7 GB of payload per run. SPEC asks the simulator for 1 000 ranges
  (SPEC §4); no scenario runs 10 000 (Q12).

## 5. Split

**The proposal (SPEC §4: "leader proposes split at key `k`").** The parent range P,
`[start, end)` at generation g, is split by its leader, asked by an operator's
`Command::Split { key }` or by the sweep's driver; size-triggered splits wait for the
span size estimate (Q18; §11, storage 7). The leader first takes a range id for the
right half from its node's block (Q17). It then checks, for liveness only:
`start < key < end`, P's descriptor `Live`, the configuration in force plain and
committed, and no change in flight, catch-up included (Q23; one change in flight,
DECISIONS.md:1099-1104). It proposes `Split { key, right }`, an entry like any client
command: an arm of `Command` (apply.rs:35-77) the state machine applies, not a `Payload`
kind, since the protocol has no need to know it (types.rs:21-30). The left half keeps
P's id and the right half takes the new one (Q19).

**Range ids, leased in blocks (Q17).** Range 0 holds a u64 counter and, beside it, a
lease record per node naming the block of ids last granted to that node. A node asks for
a refill when the ids left in its block fall to the refill threshold, and a split takes
the next id from its node's block with no write to range 0. So range 0's availability
gates refilling a block, not performing a split: a split never waits on range 0 while
its node's block holds an id. The block size and the refill threshold are tunable
(Q17). What is kept is that no id is ever taken twice, and three rules keep it:

- *Blocks are disjoint.* A refill is one command to range 0 carrying the asking node
  and its run nonce (below). Its apply grants the block that starts at the counter,
  records that block and the nonce in the node's lease record, and advances the counter
  past the block, in one batch, and traces `RangeIdsLeased` (§8). The counter only
  rises and every replica of range 0 applies the same entries, so each block is granted
  once and shares no id with any other. A copy of a refill that applies again grants a
  second block, which is only a gap; so a refill whose answer was lost may be sent
  again, which D-026's rule against resending a write (DECISIONS.md:852-854) does not
  forbid, for the reason §1 gives for `MetaUpdate`: the second effect harms nothing.
- *A node takes ids only from a block of its current run.* At every start a node draws
  a run nonce from its generator, as a re-seed draws a store incarnation (node.rs:1902),
  and every refill it sends carries it. It adopts a block only from a grant carrying its
  current nonce, whether the grant is the refill's answer or read back from its lease
  record after an answer was lost, and adopts each block at most once in a run. A grant
  made before a restart, delivered late by the network or read from the lease record,
  carries another run's nonce and is never adopted.
- *A node's position in a block is volatile.* It takes the ids of an adopted block in
  order, each once, from memory, and writes nothing about its position; a restart
  abandons the rest of every block the node held.

An id taken and never used — by a split that fails, a block a node stopped using, a
second grant, or a block abandoned at a restart — is a gap and harmless (Q17). Range ids
are therefore unique, but neither dense nor ordered by creation, and nothing may build on
either (§13, decided after the approvals). The three rules were this document's and are
now decided: Q17's answer states the guarantee, not how it is kept. Check
18 of §8 folds the guarantee, and §10's `IdBlockResumed` breaks the second rule. What a
split does on a node whose block has run out while range 0 was unavailable is not
settled by Q17's answer, and the stage that builds the lease states it.

**The apply.** Every replica of P applies the split at the same index `s` and re-checks
there what the leader checked, against state every replica shares: the key inside the
span of P's descriptor in force before `s`, that descriptor `Live`, and the latest
configuration entry at or below `s` plain. A split that fails any check applies as
nothing. Otherwise one synced batch on each replica holds:

- P's applied index, `s`;
- P's descriptor, `[start, key)` at generation g + 1;
- the right half R's descriptor, `[key, end)` at generation g + 1, P's voters, `Live`;
- R's Raft state in R's own table under tenant 0 (Q5): a hard state of current term 1
  and no vote (Q20); an applied index of `s`; a snapshot record of last index `s`, last
  term 1 and P's configuration at `s`, naming no checkpoint; the configuration key; and
  an incarnation drawn fresh for R's replica, with no quarantine flag, since a split does
  not copy P's quarantine to R (Q26) except where this replica of P is quarantined, when
  the batch carries R's flag too (D-130) unless P votes again and `s` lies behind its word
  (D-316);
- no user key: with one engine per node R's data is already where it is (Q2).

R's Raft state is written only on a node that is a voter of P's configuration at `s`, and
that has not left R at a later generation since (D-211, below). A replica of P that is no
voter — a learner P's leader is catching up (D-032), which replays `s`
from P's log like any follower — gets P's shrunk descriptor and, in place of R's state,
a range delete of the right span's keys on its node (§11): otherwise it would hold an R
outside R's configuration, of which no leader of R knows, until its own collector asks about
it (§7, step 5; D-166). A node that has left R gets the same. It replays `s` after a loss of
its store, and an R made there would vote in the configuration of the split. The choice between
the two is a function of shared state, P's configuration at `s`, and of the node's own mark
of R, and each node's P descriptor is the same either way. The proposer's
refusal while a change is catching up (Q23) makes this rare; it does not make it
impossible, since a learner added after the split may still replay `s`. A node that holds R
initialised already, or a range that R has split into since, takes neither: its batch holds
P's applied index and descriptor alone, and what is there stays as it is (D-214).

The node then starts R's core from that floor with `Raft::restore_compacted`, which
takes a snapshot index, term and configuration and sets commit and applied to the floor
(core.rs:867-942), and traces, in this order, `RangeSplit`, `RangeDescriptor` for P and
`RangeCreated { cause: split }` for R, then the entry's `RaftApply` (§8). A crash before
the batch is durable re-applies `s` from the log at the restart, exactly once, as every
apply is (RAFT.md §3); a crash after it restarts both replicas from their keys.

**What the two halves inherit.**

| | left half, P's id | right half, R |
|---|---|---|
| span | `[start, key)` | `[key, end)` |
| generation | g + 1 | g + 1 |
| Raft group, log, term, vote | P's, unchanged | a new group; nothing in the log above `s`; current term 1 and a floor of `(s, 1)` (Q20); no vote |
| leader | P's | none until elected (Q21) |
| lease | P's leader keeps it; a read for a right-half key is refused at serving (§3) | none; a new leader serves by read-index for two guard windows before its lease (RAFT.md:131-133) |
| configuration | P's; a change catching up on P's leader stays P's (D-032) | P's plain configuration at `s`, no learners |
| data | `[start, key)`, in place | `[key, end)`, in place (Q2) |
| applied index | `s` | `s`, recorded as its snapshot, as SPEC says |
| snapshot record | P's last take, which covers P's whole span | the floor at `s`, with no checkpoint behind it: the first stream asks for a take (node.rs:1759-1766) |
| proposals remembered (node.rs:952-957, 2031) | P's; entries above `s` for right-half keys apply as nothing (§3) | none |
| pending reads | right-half keys refused at serving | none |
| store incarnation (D-042), quarantine (D-035) | P's replica's | an incarnation drawn fresh; no quarantine, P's replica's not being copied (Q26), except that a replica of R made on a quarantined replica of P takes its quarantine (D-130), unless `s` lies behind the word that P votes again (D-316) |
| abort records of merges (§6) | those whose L starts below `key` | those whose L starts at `key` or above, in the split's batch (D-243) |
| meta record | P's until the leader's update | none until then; P's record still names R's span at generation g, so meta has no gap (§1) |

The quarantine is not copied (Q26), except where P's replica is quarantined (D-130). A
replica is quarantined because its store may have lost a vote in some term of its group
(D-035). R is a new group whose terms start at 1 at the split's apply, and no store held a
vote of R's before that apply, so a re-seed of P's replica before the split lost nothing
of R's. A re-seed after it can have: P's replica comes back by a snapshot from below `s`,
applies `s` and makes R a second time, and the replica of R the node lost may have voted.
The apply cannot tell that replay from a first apply, since what would tell them apart was
in the engine the node lost, so a replica of R made by the apply of `s` on a quarantined
replica of P takes the quarantine, in the same batch, and is stated quarantined at its
creation (D-130). Where that replica of P was told that it votes again, the index that it keeps with the
word tells them apart: an `s` behind it was made after the loss, and R has no quarantine (D-316). An install that makes R there
gives it one, unless what installs took from the node's replicas shows that R was made after the loss. Then the
placeholder of R votes too, and a replica that has R's key and is not frozen shows it as well (D-326). Q15 refuses a whole node at a loss and
re-seeds each of its replicas from its own leader, so each re-seeded replica draws its
own incarnation and carries its own quarantine flag; that is why both are per replica
(Q26). Kept per node store, a node that lost one table would be quarantined in every
range for good, replicas added later included (§4). A merge does not take R's quarantine
either (§6).

**How the new group starts.** On each replica at its own apply of `s`, with no message
between replicas. Every replica of R starts from the same state, since each applied the
same entry at the same index. SPEC says the new group "starts at term 1 with the
parent's applied index recorded as its snapshot" (SPEC §4). Each replica's
applied index when it applies the split is `s` itself, so "the parent's applied index"
is unambiguous. "Term 1" is not: a snapshot records an index and the term of the entry
there (RAFT.md §1; the record under `0 / 3 / snapshot`, RAFT.md §3), the split entry's
term `t_s` is whatever term P's leader proposed it in, and a server's current term is
never below the last term in its log (paper Figure 2: a server that sees a higher term
adopts it). A floor at `(s, t_s)` under a current term of 1 is a state no Raft server
reaches. So R starts at current term 1, with no vote and a floor of `(s, 1)`, which keeps
SPEC's "term 1" with no superseding entry (Q20). R's floor term is not `t_s`: R is a new
group, the floor is compared only against R's own terms, and a current term of 1 is not
below a floor term of 1. The floor is the same on every replica of R, since each writes
it from the same entry.

R has no leader at birth, so its keys are unavailable until some replica's election
timer fires, 100 to 200 ms, and the pre-vote and vote rounds after it. The replica of R
on the node whose replica of P led at the split's apply starts its pre-vote at once
instead of waiting for its timer (Q21). That first pre-vote usually fails: it reaches
the other replicas of P within a disk operation or two of the leader's apply, while they
learn that `s` committed only from P's next AppendEntries, up to a heartbeat interval
later, and until each applies `s` its R is a placeholder, which grants no pre-vote
(below). So it repeats the pre-vote every heartbeat interval until it hears from a
leader of R or its own timer fires; a pre-vote changes no term, so a repeat disturbs
nothing. The other replicas of R wait for their timers. A pre-vote that reaches an
initialised replica of R is granted, since no replica of R has heard from a leader of R
(RAFT.md §1, pre-vote) (Q21). A replica whose node has started again since the split cannot
know that, and it grants none for one minimum election timeout, as any server that starts
(D-215).

**The uninitialised replica (Q22).** A node can receive R's messages before it holds R:
its replica of P lags behind `s`, or R is being moved to it (§7). The node creates a
placeholder for R with no descriptor, no span and no Raft state, and traces
`RangeReplicaCreated`. A placeholder votes only where the node's engine has never held R
(below), acknowledges nothing, and takes only a snapshot that the overlap rule allows, and the node's mark of R where it
has one (both below); it becomes a replica at its node's apply of `s` or at such an
install.

It votes by the usual rules of a server with an empty log (RAFT.md:163-168), where no
re-seed built the node's engine, the node has no mark of R, and no replica of R is on the
node or being made there. Everywhere else it is silent. If a start finds something of R
that is neither a replica nor a promise, which no correct node writes, that counts as a
replica here. The term and the vote are on the disk, under R's own prefix, before the
answer leaves, and the replica that takes the placeholder's place starts from them. So the
node votes once in a term, over a restart and over the making of its replica too. A
pre-vote is granted for a later term, unless the node has heard a leader of R within a
minimum election timeout or has not run for that long (D-215). The node traces what it has
promised as `RangePromised`. A request for a vote that comes while the node makes its
replica of R waits for that replica's core, which takes it before its first tick: a
candidate asks once in a term, and a lost request would cost the election a whole timeout.
It is dropped where no replica comes of it. Until D-251 a placeholder voted for nobody, and
one lost store could leave R without a leader for good (#220).

A placeholder must still ask for its snapshot, and silence does not ask. A leader adds a
learner at `next = last + 1` (core.rs:1930-1937), where the no-op of its change then stands
(D-196), and feeds a snapshot only to a follower
designated snapshot-fed or whose `next` is at or below the compacted prefix
(core.rs:2071); designation needs the follower more than `snapshot_threshold` entries
behind its match and quiet for two minimum election timeouts (core.rs:1446-1455;
[RAFT.md:338–346][raft-snapshot-fed]). A silent placeholder of a range whose last index is at most 4096 is
never fed, and any other waits at least two minimum election timeouts. A placeholder
therefore answers every AppendEntries as a refused server does (RAFT.md:507-511): a
rejection with a hint of 1, an echo of zero and store incarnation 0. The hint moves the
leader's `next` for it to 1, which feeds it the snapshot once the log is compacted and
otherwise draws the previous-index-0 rejection that designates it (D-037). On a node whose
engine a re-seed built it carries the re-seeded mark as well (RAFT.md §1, D-212): the
engine that the node lost may have held a replica of the range, and that one may have
voted. On any other node nothing was lost, and it carries none. Its answers
count for nothing in a lease or read-index round, as a zero echo does, and for check
quorum only as D-049 counts a refused server's (Q22). A leader counts it as unable to
confirm a read until an install's answer and an echo say otherwise (RAFT.md §1, PROPOSED
D-129). A placeholder on a node whose P
still covers its span has its install refused by the overlap rule until P moves on, so
such an answer can start streams that are refused; that cost is accepted with Q22.

**Where an answer goes (D-180, D-230).** An answer goes to the server that asked, the way
every message does: to the address that the node's own file names, or the one that a
configuration of a range on this node carries (§7, D-223), or the one range 0 registered
for that server (§2, Q8; D-159). But a server that this node holds no route to can ask it
something. The node may have been away while that server joined the range, it may hold only
a placeholder of the range, or it may be cut off from every replica of range 0. If it then
kept the answer back, a voter's grant would never reach the candidate, and with range 0
silent nobody would be elected (#320). A placeholder would be silent, and the leader would
count it able to confirm reads it never can (D-129). So where the node has no route to the
server that asked, the answer to a pre-vote, a vote, an AppendEntries or a snapshot chunk
goes to the transport sender of the frame that carried the request: the address `recv` gave
that frame (D-015) or, once Phase 6 authenticates peers, that peer.

A route is preferred where there is one, and looking for it has range 0 asked, so later
answers take the route. The sender's address goes with the one answer and with nothing
else: no request of this node's own goes there, and nothing is learned from it. An answer
that waits for the disk (D-026) or for an install goes back to the sender of its own
request, whatever came meanwhile. A snapshot stream from a server without a route is
answered chunk by chunk like any other, and takes and gives back a receive slot like any
other. The `Waiting` that the `net` task gives a chunk while an install is made (D-127)
always goes to the sender of the chunk, in an ordinary frame. At another server it ends
no stream and moves none.

Every other frame that goes back says which server it is for, and a server drops one
that is for another. A route is one server's address, and a sender's address has no such
promise: another server may have it by now. If two candidates of one term both counted
one vote, one of them could lead without an entry that is committed.

R can still elect: R's voters are P's, P's leader keeps bringing P's replicas up to date,
and each of them applies `s`. There are four exceptions. The first is a
replica of P removed before it applied `s`: its node's R is then initialised only by a
snapshot, after the stale P is collected (Q27). The second (PROPOSED D-113, #220) is a
replica of P installed past `s`, which never applies `s`, so that its R is a placeholder
only R's leader can end, or a voter that holds no P at all, which has nothing to apply `s`.
Where R's other voters are one that was refused and one that is initialised, the
placeholder's vote elects the initialised one (D-251), and its streams bring the others
their replicas. Before D-251 nobody voted for it. R had no leader and could get none, no
data was lost, and §8's meta convergence bound excused exactly that shape, by the owner's
ruling of 2026-11-09 recorded in #220 and D-113 §6. By the owner's ruling of 2026-11-15
(D-142) that exception and nothing else counts a voter holding a replica of R quarantined
under D-130, one a split's apply made on a quarantined replica of P, as one that cannot
vote, as it counted such a placeholder, where the voters able to vote and the placeholders
are a majority. Of all that the bound still excuses an R where the votes of its
placeholders do not make a majority either: two voters lost their stores, or one did and
the other had left R, or no voter has R. It asks of every other R what it asks of any
range.
The third is a replica of P that applies `s` on a node which holds a range that R has split
into, and no R (D-214). That apply makes no R, so there too only R's leader can bring one. Since
D-225 no node comes to that: its P has a descriptor from the start, which keeps such a range out,
and only a merge could bring the case back. Where that replica of P is quarantined, the exception
counts the voter as it counts one that holds an R quarantined under D-130. Its node has lost a
store, so its placeholder votes for nobody. The fourth is a replica of P that applies `s` on a
node which has left R since (D-211, below). It makes no R either, and the exception counts its
voter in the same way.
Since D-262 the first two are left for a replica whose log has no `s`, and for a split that is
open no more: a replica whose log has `s` learns from the name of an open split that `s` is
committed, and applies it before it is removed or installed (below).

**The overlap rule (Q27).** A snapshot is installed on a node only if its span overlaps
no other initialised replica there; otherwise it is refused and asked for again later.
After a merge the replica of a range that has ended gives way (§6).
It keeps one owner per key per node (check 8 of §8). Without it, a lagging replica of P
that still covers `[key, end)` applies P's entries below `s`, which write right-half
keys over the newer state R's snapshot put there (§10, `SnapshotOverlapsReplica`). The
same rule refuses P's pre-split snapshot, whose span is P's whole span, on a node where
R is initialised; P's leader must then stream a newer one. How the refusal reaches the
leader, and what the leader does, are new protocol steps RAFT.md does not have (Q27).
Today a retake starts only on the sender's side, when the leader finds no complete
version to stream (`StreamFailed { retake: true }`, node.rs:1737-1798), and a receiver's
ask to start over marks a checkpoint unusable only at its third ask ([RAFT.md:231–235][raft-stream-restart]).
An install is refused with a new answer, `Overlaps`, on which the leader ends the stream
and, after a minimum election timeout, streams again: from a fresh take if its
checkpoint lies below the last split or merge its range applied, since only a newer
snapshot can stop overlapping, and otherwise from the same checkpoint, since the overlap
is the receiver's to clear (Q27). Where the install was to make a replica, the receiver
asks at once whether the old one in its way has left its range (§7, step 5; D-255).
A snapshot that installs onto a replica that is already
initialised, P's post-split snapshot onto a lagging P for instance, changes that
replica's descriptor and is traced as a `RangeDescriptor` at the snapshot's last index
(§8). Its switch replaces the span the host's descriptor names at the switch, not the span
the node held when the stream completed: a split applied through the log in between has moved
it (D-132). That switch and every job that the node's `apply` task has of the range exclude
each other, an entry's apply, a take and a compaction record. The job ends before the switch
reads the table and the store, or begins after the switch has moved the store. It never runs
between the engine's numbering of the switch and the switch: what it wrote there would lie
over the snapshot (D-133, D-220). After a wait the task asks the applied index again. So an
entry that the snapshot covers is not applied, and one past it is applied once. The removal of
a collected replica (§7) is such a switch too. From the switch on the host's descriptor is the
one installed (D-220). Every replica of a user range has a descriptor from the moment it is
made: a bootstrap, a split's batch or an install writes one, and a node that lost its store
makes no user range from configuration (D-225). So the table names every span that a range of
the node claims, and the rule keeps R out until P has applied `s`. A node's replica of P that
already applied past a snapshot answers it installed without switching
([RAFT.md:288–290][raft-installed-without-switching]), asked at the switch as well
as when the stream completes (D-132), so a replica of P that applied `s` is never set
back below it. The same rule makes the apply's "R already initialised here" unreachable: R could
have been installed on the node only if P's descriptor did not cover its span, and P's log
narrows that span and never widens it, until a merge does (§6). An install of P gives it no
wider one either, since the rule refuses P a span that R has. The apply asks all the same
(D-214), and a merge will have to be read against this again. Before it makes R, it looks in
R's span for a range of a later generation than P's (§1), and leaves what it finds there as it
is. It holds that span meanwhile against an install into a placeholder and against the
collection of a range in it (§7, D-167). Such an install asks the overlap rule once more under
the same hold, right
before its switch. So a node makes R once, and over no range that R has split into. Check 8
asserts it, of the
trace and whatever made either creation: a `RangeCreated` of a range on a node that holds it
initialised is a violation (§8). The node does not fail on it, which would stop every voter
of a split whose right half's id was taken twice before check 18 read the reused id (D-109,
D-116).

**A right half keeps its majority (D-262).** Each voter of R makes its replica when its own
replica of P applies `s`, so the first node that does has the only copy for a while. A split
is *open* on a node until that node knows that R has committed an entry of its own: its
replica of R has one past the split, or the node has left R (§7). A majority of R's voters
have R then. Every replica of P that has applied `s`, or was given P from after it, keeps a
durable record of its open splits. The split's batch writes it, or the install's, and a start
reads it again. A snapshot of P names the open splits of the node that sends it. So does the
answer by which a node may delete its replica of P (§7, step 5). A node whose log of P has
such an entry, in that term, and has not applied it, learns from the name that the entry is
committed (RAFT.md §1). It applies its log up to there, and has R, before the snapshot is
installed or the replica deleted. Until then the sender hears that it has to wait. P's log and
P's voters are not held for any of this. So a node that had `s` does not lose it without
having R. A replica that stands still at a merge (§6) applies no split behind that. The last
chunk of a snapshot says what is open as far as the sender's node knows when it sends the
chunk, and such a replica goes by that. It takes the snapshot, or is deleted (§7, step 5),
once R has an entry of its own, and gets R by a snapshot too (D-276). A sender that has begun
its stream anew meanwhile is told to go on with the last chunk, and one that has a later
snapshot by then has that take the place of the one that waits. While P's leader has `s` open,
P neither merges nor is frozen for a merge (§6).

**A range comes back no older than it left (D-211).** A node that deletes its replica of R
keeps a *mark* of R: the generation of the descriptor that told it that it was out, and
the replica's last term and vote (§7). The mark lies outside the engine, so a loss of the
store does not take it along. From then on the node makes a replica of R only from a state
whose own descriptor is of the mark's generation or a later one. An older state holds the
configuration of before the removal, and lacks entries that committed on the deleted
replica's word. Everything that makes a replica asks the mark: an install on a
placeholder, and the apply of a split, which a node can replay after it lost its store. A
start opens what the engine holds and makes nothing, and a first start or a re-seed makes no
range that has a mark. The mark is asked when the replica is made, since a stream can begin
before the removal and end after it. An install that it refuses is answered `Overlaps`,
and the leader does what it does for an overlap; its checkpoint is not of the range's
generation, so it takes a new one. The receiver's own event says `outdated`. A split whose R
it refuses makes none, as on a node that is no voter of P (above). The mark's own
generation is let in, since a node that is added back at once is fed exactly that. The new
replica starts in the mark's term with its vote, or in the stream's term where that is
higher. The mark's numbers never fall, and it never goes, not when R comes back either. While
the node holds a replica of R nothing asks it.

**What is atomic with what.**

- Atomic, on each replica, in the apply batch of `s`: P's applied index, both
  descriptors, and R's Raft state. With one engine per node that is the whole split
  (Q2).
- Not atomic, and safe by order and by the checks of §3: the id taken from the node's
  block, before, and the block's refill, earlier and in range 0 (Q17); R's core and its
  first election, after, volatile, and restarted from the batch at a crash; the meta
  update, after, idempotent, and repaired
  when a leader takes office (§1); every client's cache.
- Across replicas nothing needs to be atomic: each applies `s` to the same state.
- Split with the descriptor update is the atomicity §10's `SplitNotAtomicWithDescriptor`
  breaks. Split with meta is not atomic by design (Q3).

## 6. Merge

**The preconditions (SPEC §4: "only adjacent ranges with identical replica sets").** A
left range L, `[a, k)` at generation g_L, and a right range R, `[k, b)` at generation
g_R, merge into L only if: L's end is R's start; both descriptors are `Live`; the
configurations in force on both are plain, with the same voters and no learners; and
neither has a split or a change in flight. *Identical* means the same voter set in the
configuration each range has committed, and no joint configuration or learner on either.
SPEC's "two-phase with a subsume command" leaves the phases to this document, which uses
three entries and an abort (Q24).

**The coordinator.** L's leader, asked by an operator's
`Command::RequestMerge { right }` or by the sweep's driver (Q24, Q25). It reads R's
descriptor from R's leader, not from meta, which may lag. Where the two voter sets
differ it refuses the merge, and its answer names both sets, so that the operator knows
which replica to move (D-208). The number of a request begins one attempt at most, as a
write's number writes once (D-249): L's leader remembers it with the entry that began the
attempt, and a copy that comes later hears how L stands. A request under a new number is a
new try (D-261). All requests for one merge that wait share one question to R's leader,
however fast they come (ananke#420). Its answer can be older than a request that came while
it was out. A merge may begin on it, since all that it says of R is asked again before R is
taken in. A refusal may not, so such a request waits for the next answer.

**1. `MergeBegin { right: R, right_generation: g_R, boundary: k, voters }` in L's log.**
Each replica of L re-checks at its apply, at index `h`, that L is `Live`, that it still
ends at `boundary`, and that its configuration at `h`, the latest at or below `h` in its
log, is plain with exactly `voters`, and sets L's state to `Merging { right: R,
right_generation: g_R, begun: h }`. `h` names the attempt, and every later entry of the
merge carries it. If L was split after the coordinator looked, it ends before `boundary`
and the entry applies as nothing. Without the key, R would be frozen for an attempt that
must abort (D-208). A merging L refuses splits, and its node refuses `Change` for it;
writes to L go on. The coordinator proposes `MergeBegin` only while its core has no
change in flight. From that proposal on it accepts no `Change` and no split, until the
entry applies as nothing, the attempt ends or it leaves office. It checks again that its
core has no change in flight before it proposes step 3; a joint entry that reaches L's
log after `MergeBegin` anyway is caught at step 3's apply. A new leader of L can have
`MergeBegin` in its log and not have applied it, and then does not know of it. It may
take a split, which stands above `MergeBegin` in the log, so that its apply finds L
merging and refuses it. It accepts no `Change`, since it has not yet applied its own
term's first entry, which lies above `MergeBegin` too (D-259). A copy of `MergeBegin`
that applies after an attempt has ended begins a new attempt, which a leader of L
carries on or aborts like any other it finds.

**2. `Subsume { into: L, into_start: a, begun: h, right_generation: g_R, voters }` in
R's log.** Proposed to R's leader by the coordinator, and only once `h` has applied on
the coordinator's own node and L is `Merging` there. Before that the attempt may still
come to nothing: `h` can be overwritten, or apply as nothing after a split. R would then
stay frozen for it, and no abort record of it would ever be written. Each replica of R
re-checks at its apply, at index `f`, that R is `Live` at generation `right_generation`
and that its configuration at `f`, the latest at or below `f` in its log, is plain with
exactly `voters`, and sets R's state to `Subsumed { into: L, into_start: a, begun: h,
index: f }` in the apply batch. It does not check `into_start`, which it cannot know: with
another one the coordinator does not take the freeze for its own and gives the attempt up
at its bound, and R's leader frees R by the abort record on its node, or asks with that key
and R's own (below). Check 12 of §8 holds it against L's descriptor at `h`. From `f` on, R applies every command as nothing, serves
no read, refuses splits and changes, and answers requests `RangeMismatch` (§3). Only a
copy of a write that the replica has proposed itself gets no answer: the freeze can end,
and a server that still holds the write can lead then (D-259). R's Raft group keeps
running, so its lagging replicas still reach `f`. The coordinator then asks R's leader
how R stands, by the read `MergeStatus { left: L, begun: h }`. It goes by that answer
and not by the answer to its `Subsume`, since a copy of `Subsume` applies as nothing
where the first took effect. R's leader looks first at whether R is frozen for this
attempt and whether its core has a change in flight. After that it reads R's descriptor
as it stands, by a linearizable read, and answers with all three. It takes all three
looks in one term of its office. One that lost its office in between begins again.

**No open split on either side (D-262).** A range whose split is open (§5) neither
merges nor is frozen. L's leader proposes no `MergeBegin`, and R's leader no `Subsume`,
while its node has a split of the range open: one that is on the node's list, and whose
right half the node has not left and does not hold beyond the split's own entry. Nor
does a leader propose an entry that names the range as a split leaves it that its node
has not applied: a `boundary` inside the span that it has, or a `right_generation` above
its own. Such a split is on no list yet, and the entry would come after it.

The operator hears `split-open`, of R as of L: `MergeStatus` also says whether R's
leader has a split of R open, looked at after the descriptor, and L's leader asks before
it begins. By the time of the `Subsume` R can have another leader, with the split still
on its list. That one refuses the entry and says so in its answer, and the coordinator
gives the attempt up at its next tick. An answer that finds R frozen for the attempt
does not count. Whoever proposed the entry knew that the split had closed, a split that
has closed stays so, and a range that merges or is frozen takes no new one. So where a
snapshot names a split of such a range, its sender did not know yet, and the merge goes
on.

**A limit: a record that nothing on the node ends.** A node that was given a range P
between a split of P and the first entry of the right half's own, and that holds no
replica of that half, does not learn that the split has closed. This is rare: the right
half's first leader proposes such an entry as soon as it is elected. The record costs two
things.
- While the node leads P it refuses every merge of P with `split-open`. The operator
  hands P's lead to a voter that has the right half, and asks again.
- The right half can end, taken in by a range that is not P. A node that is behind on P
  and is told of the split by this one can then make that range again, although it has
  ended. An install of the range that has its keys now replaces it.

The node does not ask anybody, and that is a decision. To find the right half after later
splits and merges the record would need that half's start key, which is more bytes in
every split. How often a merge is refused for this is counted in every run of one.

A configuration entry takes effect when it is appended, not applied (RAFT.md §1), and a
change's catch-up lives in the leader's core, where no apply can see it (D-032). So a
change R's leader accepted before `f` could still append a joint entry after `f`. It
could also end there: R has other voters then, and a higher generation than at `f`, and
nothing is in flight. The coordinator therefore proceeds only on an answer from a leader
of R that has applied `f` and has no change in flight, and only if the descriptor in the
answer is still `Subsumed { into: L, into_start: a, begun: h, index: f
}` at generation g_R with `voters`. If R has another generation or other voters, it
aborts. Otherwise the merged range could get a generation that R has already, and meta
and the clients keep the first of two equal ones (§1). The read is linearizable because
a leader that has applied no entry of its own term cannot tell whether a joint entry
that its predecessor left above `f` will commit. From then on the node refuses `Change`
for the subsumed R; a later leader starts with no catch-up (D-032) and, by a rule this
design adds to every range, accepts no `Change` before it has applied its own term's
first entry, which lies above `f`, so it sees R subsumed before it could accept one. R's
configuration no longer changes. L is held the same way from `MergeBegin` on.

No read of R is served stale after `f`. A read R's leader serves from applied state at or
above `f` is refused (§3, check at serving). A read it serves from applied state below `f`
is a read of R's history before the freeze, and L writes R's keys only after step 3, which
follows the commit of `f`. Any other replica of R serving a read would have to be a
leader: an older leader's lease ended before a newer one could be elected, since it ran
out, or that leader had handed over or left its office (RAFT.md §1, leases; D-215), and a
newer leader holds `f` (leader completeness) and serves nothing before it has applied past
its own no-op, which lies above `f`.

**The wait for every right replica.** The coordinator asks each of R's replicas for its
applied index and proposes step 3 only when every one has applied at least `f`. Every,
not a majority: with one engine per node each node's replica of L takes over its own
node's copy of R's data in place (Q2), and a replica of R below `f` would leave its
node's merged range without writes R committed below `f`. A replica of R that never
reaches `f`, its node down, holds the merge until the coordinator aborts it (below). The
check is repeated at step 3's apply on each node, against that node's replica of R.

**3. `Merge { right: R's descriptor at f, begun: h, right_index: f }` in L's log.** Each
replica of L applies it at index `m`. If L is not `Merging` with `begun: h`, the attempt
has already ended, by a merge or an abort, and the entry applies as nothing. Otherwise
it re-checks: the carried descriptor is R's, `Subsumed { into: L, into_start: a, begun:
h, index: f }` at generation g_R; L's end is R's start; L's configuration at `m`, the
latest at or below `m` in its log, is plain with R's voters. These checks read only
state every replica of L shares, and if any fails the entry applies as an abort, as
`MergeAbort` does below. The last check is this node's own: its replica of R is
initialised, subsumed at `f`, and has applied at least `f`. Otherwise one synced batch
holds:

- L's applied index, `m`;
- `m` once more, as the index of L's last merge, for a server that joins L later (§7,
  step 2);
- L's descriptor, `[a, b)` at generation max(g_L', g_R) + 1, where g_L' is L's
  generation at `m`, `Live`;
- the deletion of R's descriptor and Raft state on this node: its hard state, applied
  index, log keys, configuration key, snapshot record, incarnation and quarantine flag
  (Q26), which is the one key interval of R's table under tenant 0 (Q5), a range delete
  the engine lacks (§11);
- every abort record that R's table holds, also those that R took over from a range
  which it had merged itself, written under L's keys (below);
- L's record of its open splits (§5) without the split that made R, if that one is on it
  still. R has ended. A node that applied that split first, because L's snapshot or
  answer named it, would make a replica of R whose keys stand in the way of every
  snapshot of L;
- no user key: R's data is already where L now serves it (Q2).

R ends for good, so before the batch the node's mark of R (§5) is raised, durably, to a
generation that refuses every state: *never* (D-211).

The entry applies while the node's core of R stands still. The `raft` task holds that core
before it hands the entry to the `apply` task. L's entries from `m` on wait until then. The
question for the core goes out when all of L before `m` has applied, for a split among it can
be what makes R here, and it goes through R's own queue, behind a persist, an install or a
removal of R. L's entries wait no longer where the node has no R, where its R is collected first,
or where an install of L reaches `m`. The `apply` task never waits for a core: it has L's
hold then, and L's and R's installs could be queued behind that (D-260). Once the batch is
durable, R leaves the node as a collected replica does, and only then its core goes. Where
`m` has not applied, R's leader goes on and can still write to this node. The mark at *never*
lets no message and no chunk of R make anything here again.

A client that waits on this node for an answer of R gets L's descriptor as its refusal when
R's core goes. That holds for a read, and for a write that this node proposed at no place at or
below `f`: an entry above `f` takes effect on no replica. A write can have two entries, where the
node led twice and lost the first one's place in between. Of a write that may stand at or
below `f` the node says nothing. It waits because a snapshot of R brought what stands there,
and no apply of this node ended the wait. So the write may have taken effect, and a refusal,
which a client takes as final, could be false. Its client hears nothing and abandons it as
pending, as after any answer that is lost (D-267).

The node traces, in this order, `RangeMerged`, `RangeRemoved { cause:
merged }` for R and `RangeDescriptor` for L at `m`, then the entry's `RaftApply` (§8).

**A replica that fails only its own node's check.** The coordinator's wait excludes it,
with two exceptions. A node whose replicas are re-seeded between the wait and its apply
of `m`, as Q15 re-seeds every replica of a node that lost a table, can replay `m` from
L's log with its R uninitialised or below `f`. And a node that is no voter is not asked.
One that has kept a replica of L from an earlier change can get the log with `m` in it,
when a later change adds the node (§7, step 2). Such a replica of L does not apply `m`:
it stops applying L at `m − 1`, traces `RangeMergeStalled`, and waits for a snapshot of
L at or above `m` (Q24). This is not RAFT.md §3's refusal and borrows none of it:
nothing was lost, so no marker is written (D-044), no engine is quiesced and the node's
other replicas run on, and no quarantine follows, since D-035's reason, a vote the store
may have lost, does not arise. Its log and hard state stay, and it keeps nothing
volatile that a restart needs: restarted, it re-applies up to `m − 1` and stalls again.
To be fed, it answers L's AppendEntries as a placeholder does (§5), with a rejection
hinting index 1, an echo of zero and incarnation 0. The leader then forgets what it knew
of that log, and takes a snapshot for it even where its own log still reaches back to
index 1. While it waits the replica grants no vote and no pre-vote, and it does not stand
for election. A leader that comes to `m` like that hands its lead over, and steps down
after one shortest election timeout in any case. None of this is written down, since a
start brings the replica to `m` again. Where L has split behind `m` and the replica's log has
that entry, the snapshot is let in once the new right half has an entry of its own (§5). The
wait has a bound (§8, D-276).
The snapshot's span `[a, b)` overlaps this node's replica of R where that replica is
initialised below `f`. The overlap rule has an exception for it (Q27, D-272). The
descriptor of a range other than R that holds R's start key, at a generation above that
of the node's R, proves that R has ended, and a snapshot with such a descriptor replaces
that R. A snapshot of L at or above `m` always has one. The install first gets R's core
and the holds of both spans. Then the node's mark of R becomes *never* (D-211), and one
switch puts the snapshot in the place of L's old table and span, R's table and R's whole
span. The trace has `RangeRemoved { cause: replaced }` for R before L's new descriptor,
and a client that waits at R is told of L. No leader opens a stream of a checkpoint from
before the last merge that it has applied, since the log behind it would lead a node
without R to `m`. A stream that is open at the merge goes on, unless it names R among
the open splits (§5): that one ends with R, for its receiver would first make a replica
of R. The stall is chosen over refusing the whole node as RAFT.md §3 refuses a store,
which with one engine per node would quarantine every replica on it (D-035) although
nothing was lost (Q24).

**A replica of R that the merge left behind.** L can be split again after the merge, at
`k` or below it. A node that was cut off all the while has a frozen R, and the snapshot
of L that it gets now ends before R begins, so it leaves R there. The new right half
would overlap that R, and the overlap rule would refuse each of its snapshots. No
collector could help either: the node is a voter of the new range. The same proof serves
here. The new range holds R's start key, at a generation above that of the node's R, and
a range holds its start key as long as it lives, so R has ended by then. But a snapshot
of a range other than L does not replace a frozen R that the node's own initialised
replica of L may still need, which is one below `h` or `Merging` with it, unless the
same snapshot replaces that replica too. That replica applies the merge itself, gets a
snapshot of L first, or is collected (Q27, D-208).

**Abort and unfreeze.** The coordinator proposes `MergeAbort { right: R, begun: h }` to
L when it has read that R's generation or voters are not those of the attempt, or when
the wait for R's replicas passes its bound (Q24). The bound is a setting of the node, in
ticks. It is counted from the coordinator's first ask to R for this attempt, `Subsume`
included, answered or not. For a leader that finds the attempt and resumes it, it is
counted from its taking office, or from its own apply of `MergeBegin` where that comes
later. A node that was given no bound refuses to merge, and gives up at once an attempt
that it finds (D-191). It applies only while L is `Merging` with `begun: h`: then L
returns to `Live`, the batch writes an abort record under L's tenant-0 keys, and the
node traces `RangeMergeAborted`. The record names the attempt by L's id and `h`. It
needs both: `h` is an index of L's log, and an heir of L has attempts of its own in a
log of its own. The record is kept while L lives. It follows L's start key when L is
merged into another range, and when the range that holds it splits. So it holds that key.
The batch of a merge writes the records of the range that ends under the keys of the one
that takes it in, and the batch of a split writes each record into the half that holds
its key (D-243). If L is not `Merging` with `begun: h`, the attempt has already ended and
`MergeAbort` applies as nothing. The same holds for a `Merge` whose shared checks fail.

**When a coordinator may propose.** It proposes `Merge` or `MergeAbort` only once it has
applied an entry of its own term, as a leader accepts a `Change` (D-158). And one that has
proposed `Merge` proposes no abort of the same attempt in that term (D-208). This costs
next to nothing, since nothing that a new leader appends commits before the first entry of
its term. A leader that takes office with a `Merge` in its log has then applied it before
it proposes anything, so no abort stands above a merge of the same attempt in L's log.
Every run asserts both rules from its trace. `RaftProposed` names the client, the request
and the entry's place, and `RaftAppend` has only a hash of the entry, so neither says which
command a proposal is. The node traces `RangeMergeProposed` for that once its core has
appended either of the two entries (D-261).
The checks at apply do not rest on them: they are the first line, and this is the
second.

The coordinator proposes `Unfreeze { from: L, begun: h, index: f }` to R only once it has
seen the abort take effect: its own node's apply moved L from `Merging` with `begun: h`
to `Live` and wrote the abort record. That the abort committed, or that an entry named
`MergeAbort` applied, is not enough. Take a coordinator without the rule above. Leader W
proposes `Merge` at `m` and loses office; a new leader X takes office with `m` in its log
and not yet applied, sees L `Merging`, finds one of R's replicas down, and proposes
`MergeAbort` at `i > m`. `m` applies as a merge and `i` as nothing; an unfreeze proposed
on reading `i` applied would leave R and the merged L both owning `[k, b)`. `Unfreeze`
applies in R only while R is `Subsumed` with these three, `into: L`, `begun: h` and
`index: f`, and otherwise as nothing; applied, R returns to `Live`. Since no `Merge` of `h` can take
effect once the abort record of L and `h` is written, anyone who has read that record
from a replica's applied state may propose the unfreeze. Check 12 of §8 folds the order.

A new leader of L resumes an attempt that it finds, whether L is `Merging` when it takes
office or `MergeBegin` applies only later. It does so once it has applied an entry of its
own term, and not before (D-281). Until then its log can hold the abort of that attempt,
and R may have been freed on it: a request for the freeze would take R from its clients
once more, until R's leader has waited and asked. From then on it asks R's leader, and
completes or aborts. A leader of R whose range has stayed subsumed longer than a bound
asks L's leader whether there is an abort record of L and `h`, by the same read, which
any replica of L may answer from its applied state. An answer tells of an abort only
once that node has applied the abort and traced it: else a crash could keep it out of
the trace after R was freed on it (D-259). R's leader asks again after every such bound,
as long as R is frozen: at the first ask the attempt can still be open, and it can end
in an abort whose coordinator fails before its unfreeze. It finds L's leader through
meta, which answers by key and not by range id, with the key `into_start`. Before it asks anyone
it looks at the aborts of L that its own node has applied and traced since it started: L had
the same voters, so most often the record is there (D-261). L's start
never changes while L lives, and after a merge of L into another range the same key
finds its heir (D-208). On such a record R's leader proposes `Unfreeze`; this is what
unfreezes R after a coordinator that saw its abort take effect lost office before its
unfreeze committed (Q24). It asks with R's own start key too, as a collector does, since
after the merge L can be split at `k` or below it. That answer can show that R was
merged: another range covers R's start key at a generation above R's. R's leader may not
know that. Two nodes can leave L's voters before they have applied `m`. Their replicas
of R still elect a leader, so neither falls silent, and no collector asks. A replica of
R that gets this answer takes it as a collector takes its own (§7), by the second proof
of D-208. It is no proof while a replica of L on the same node has data and may still
come to `m`: that one needs this R.

**Resending range commands.** Every entry of the merge names its attempt and re-checks it
at apply, so a copy applies as nothing, and the coordinator resends a command whose
answer was lost until it reads the command's effect. D-026's rule against resending a
write (DECISIONS.md:852-854) protects client writes, whose copies are second writes. One
copy does take effect: a `Subsume` of an attempt that has already ended by abort,
reaching an R that was never subsumed for it or has been unfrozen since. It freezes R
until R's leader's bounded ask unfreezes it, which costs availability, not safety (Q24).

**What the merged range inherits.**

| | the merged range, L's id | what becomes of R's |
|---|---|---|
| span, generation | `[a, b)`, max(g_L', g_R) + 1 | R's descriptor deleted on every node |
| Raft group, log, term, leader, lease | L's | R's group stops on each node at its apply of `m`; its keys are deleted in the same batch |
| configuration | L's, equal to R's by the precondition | — |
| data | `[a, k)` and `[k, b)`, both in place | nothing moves |
| applied index | `m` | R's `f` is folded into nothing: L's log records only `m` |
| snapshot record | L's last take, whose checkpoint covers `[a, k)` below `m`; a follower fed it replays `m`, and passes step 3's own-node check only if its node's R has applied `f`, so L's leader takes a fresh one after `m` rather than stream the old one (Q24) | deleted |
| proposals remembered | L's | dropped; a request naming R finds no replica and is answered `RangeMismatch` (§3) |
| pending reads | L's | refused at the freeze |
| incarnation (D-042), quarantine (D-035) | L's replica's; R's quarantine is not taken (Q26) | deleted with R's other keys (Q26) |
| abort records | L's, and R's under L's keys | moved in the same batch |
| meta record | L's leader sends `[a, b)` at the new generation, which overrides R's record (§1) | overridden |

**What is atomic with what.** Atomic, on each replica: `MergeBegin` in L's apply batch;
`Subsume` in R's; `Merge` — L's descriptor, the deletion of R's state, L's applied index
— in L's; `MergeAbort` in L's; `Unfreeze` in R's. Not atomic, and made safe by order:
`MergeBegin` before `Subsume` before `Merge`, with the wait for every replica of R
between the commit of `Subsume` and the proposal of `Merge`; `Unfreeze` proposed only
once the abort has taken effect on the proposer's node or its record has been read; the
meta update after. A crash re-applies each entry from its log; the coordinator's wait is
volatile and a new leader of L redoes it.

**Why identical replica sets.** On a node with a replica of L and none of R, the merged
range has no data for `[k, b)`: it answers reads there from an empty span, and later
writes build on nothing. On a node with a replica of R and none of L, the frozen data
has no successor and the replica is never collected. Moves (§7) make replica sets
differ, so ranges are first brought to the same replicas by moves; CockroachDB's merge
queue relocates the right-hand range's replicas before it merges. Here the operator or the
scenario does that before it asks for the merge, and neither the coordinator nor the
rebalancer does (Q24, D-208). A merge comes only from them (Q25), so the rebalancer never
learns which two ranges to bring together. §10's `MergeDivergentReplicas` is the merge
that skips the voter-set checks.

## 7. Rebalancing

**Who decides (SPEC §4: "background task on a leaseholder-elected node").**
"Leaseholder" is not a term the tree defines; the only lease in RAFT.md is a Raft
leader's read lease (RAFT.md §1). The rebalancer runs on the node whose replica of
range 0 leads, for as long as it leads (Q29). Two rebalancers at once — an old leader of
range 0 not yet deposed beside a new one — cost liveness, not safety: every move is a
change on the moved range's leader, one change is in flight per group, and a request
for different voters while one is under way is refused (D-029,
DECISIONS.md:1099-1104). The rebalancer's state is volatile. A new one looks first: it
asks for nothing until it has had the word of a leader of every range once, or 4 s have
passed (D-269). It treats a move it did not start as in flight until the range's leader has
said that no change is and has given its descriptor (Q29). The one before it traces its open
moves abandoned as its office ends (D-265). If its node crashed, nobody says how they ended,
and the bound on moves asks for the end of their changes instead (D-269).

**A round (D-257).** A node runs the rebalancer's task only if it is configured with it.
The host tells the task at every tick whether the node's replica of range 0 leads, and in
which term. The task looks at that before each thing that it sends, so a node that was
deposed asks for nothing more from the tick on in which it learns of it. Every 500 ms, a
setting, the task reads the register of nodes and the user ranges from its own replicas of
ranges 0 and 1. Those two have no record in range 1 (§1) and count as well, so it takes
them from the descriptors of the same replicas. It asks every registered node what the node
holds (Q31), and waits for the answers, but no longer than the minimum election timeout. A
node that has not answered by then is silent for this round: no leader is handed to it, and
none is taken from it. Then the task asks for the moves and for the one leader transfer that
the policy below names (D-265). The first round comes some time after the node's start, 500
ms if nothing else is set, so that the task does not move leaders that a starting cluster
is still electing.

Nothing tells a leader, or the rebalancer, that a leader transfer came to nothing (D-246). So
the task counts one as under way for two minimum election timeouts after it asked, or after it
first saw the leader's word of it. It then leaves the range alone for five rounds, so that a
transfer that never works does not take the place of the others, and after that the leader's
word of that term counts for nothing.

Nothing tells the rebalancer how a move ended either, so it looks in every round (D-265). The
move goes on while the range's leader says that a change is in flight. Once the leader says
that none is, the task asks it for the descriptor. With the new voters the move is done. With
the old ones the same request goes out again, if the node that the replica goes to has just said
that it holds nothing of the range. No leader is asked to take itself out: where the node that
the replica is to leave leads by then, the move is abandoned at once. One that is not done after
2 s is abandoned too. Its change may still be in flight, so it takes up one of the four slots
until the leader has said that none is. Then the range is left alone for five rounds, and after
that the policy chooses anew.

**What it optimises (SPEC §4: "range count and leader count").** For each node in range
0's node records (Q8), the replicas it holds and the ranges it leads. The goal is SPEC's
"within 10%": each node's replica count and leader count, separately, within 10 % of
their means over the nodes that §8's balance check counts, asserted after a bound from an
add or a remove (Q30, D-242). How a step chooses its move is not settled by SPEC,
which names only what is balanced (SPEC §4). Phase 3 starts with the policy
below (D-241), each choice in it open until `sim/balance.rs` has measured move counts
and convergence (Q42; D-283 has the figures of 118 ranges). It is a function of what the
rebalancer knows, and draws nothing: among equals the lowest id comes first. It counts what is
in flight as done. One step fills every free move slot, in this order:

- A quarantined replica is moved off its node (Q33): first for the ranges with two of
  them, then for those with one. Where rebuilt stores vote again none is moved for that (D-316).
  While one waits for a node that is full, no move that is less urgent begins, also where a slot is
  free: it would take the room that the replica waits for (D-277). The leaders are evened out all the
  same, and a range whose leader is being asked to hand over holds no move back. The five rounds in which its
  range is left alone after a move or a hand-over that came to nothing are such a wait too. A move
  that was given up and is not known to have ended holds nothing back: its range has its slot and
  its place already, and nobody knows when it ends.
- A node being removed (Q8) has every replica moved off.
- Replicas: take the node holding the most and the node holding the fewest, if they differ
  by at least two; choose a range that has a replica on the first and nothing on the
  second, one that the first does not lead before one that it leads, and then the lowest
  id; move that replica from the first to the second. If there is no such range, the next
  two nodes are asked. A range that the first leads is handed over before it moves. A range
  with a replica on a lost store or on a node that is to go is not chosen (D-277): that replica
  goes to the emptiest node that has nothing of the range, so it evens the nodes out as well.

No node takes part in more than two moves at once, be it as the one that receives the
replica or as the one that leads the range and sends it (D-265). Either end costs the node's
one `snapshot` task, which does one thing after the other. A node with two is full. A
replica that has to leave its node waits while the emptiest node that can take it is full.
But it passes over one that is full with abandoned moves alone, since those can last for
good (D-277). A change that the rebalancer did not ask for counts as abandoned too, once it
has known of it for as long as it waits for a move of its own. When loads are evened out,
the next two nodes are asked instead, but then a node that has its share gets nothing, or it
would have to give the replica away again. A full node holds such a move back while others
go on, and an abandoned one whose leader has not spoken is among those. Once all of them
have ended, the policy rests where it would without this.

After that it asks for at most one leader transfer:

- Leaders: take the node leading the most and the node leading the fewest, if they differ
  by at least two; choose the lowest-id range the first leads with a follower on the
  second; ask its leader for a transfer to it (`Command::Transfer`, apply.rs:64-69;
  `TimeoutNow`, D-028). If there is none, the next two nodes are asked. The range takes no
  write until the other node leads, for one minimum election timeout at most (D-250).
- If no two such nodes have such a range, a leader goes the longer way (D-265): the first node
  hands a range to a third, which hands one of its own on, and so on until the second leads one
  more. The nodes between lead as many as before. Of all such ways the shortest is taken, and
  the step asks for its first transfer. The next step finds a way that is one transfer shorter,
  or loads that are even. This is done only while no replica moves, since a move changes who
  votes where: the way could be gone before its second transfer, and a straight one may open by
  itself.

A replica that leads its range is not moved. Its node hands the leadership over first, which
is the step's one transfer, and a later step moves the replica. A node whose engine a re-seed
built gets nothing, since every replica installed there is quarantined (D-035). Where rebuilt stores
vote again it gets nothing only until it has a replica of each range that meta has it in, and each
replica on it has been told so (D-316). The step
touches no range that is 0 or 1 (Q9), is not `Live`, has something in flight, or has no
known leader. Ranges 0 and 1 count towards their nodes' loads.

The rebalancer touches no range that is merging or frozen: it moves no replica of it and
asks for no transfer of its leadership. It goes on with the other ranges meanwhile. Meta
never gets that state. The node that leads the range says it: a node answers for each of its
replicas whether the descriptor that it has applied is live (Q31, D-246). Before `MergeBegin`
it may still move a replica of either range, and one of the right range until that is frozen.
The merge is then refused or given up, and the operator asks again, which costs an attempt and
never safety (D-208).

At most four moves are in flight across the cluster, two per node and one per range (Q30,
D-265). The rebalancer learns the voters of each range from meta, and from the range's leader
where that is at a later generation than meta (D-269). It asks
each node which replicas the node holds, at which generation, which of them lead, which are
quarantined, and where a change of voters or a hand-over is under way. A change is until it is
applied, and the leader names both its ends (D-269). The node answers from its memory, not
from a Raft write (D-246). A move's completion it reads from the moved range's leader (Q31).

**A move, made safe by joint consensus (SPEC §4: "Uses joint consensus per move").**
Moving range X's replica from node `s` to node `d` is one change: the rebalancer sends
X's leader `Change { voters: old − {s} ∪ {d} }`. Never a removal and then an addition. A
change that only removes goes to its joint entry with no catch-up gate
(core.rs:1920-1928), and between the two changes the range runs on one voter fewer,
where a single failure stops it; that is §10's `RemoveBeforeCaughtUp`. The steps:

1. X's leader adds `d` as a learner (D-029). `d` has no replica of X, unless an earlier
   change that came to nothing left one there (step 2): its node creates an
   uninitialised one on first contact (§5). A learner starts at `next = last + 1`
   (core.rs:1930-1937), where the no-op that the leader appends for the change then
   stands (D-196), so nothing in the leader feeds it a snapshot by itself; the
   placeholder's rejection hinting index 1 does (§5, Q22), and for a range born of a
   split the snapshot is needed from the range's first entry, since its floor is the
   parent's split index. The overlap rule of §5 applies to the install. A node that
   still holds a removed replica of X is not chosen as `d` until it has collected it, so
   a replica's identity in the trace is never reused while its old state exists (Q26). A
   node that has collected one refuses a checkpoint of X from before its removal (§5,
   D-211). X's leader waits and takes a new one, so `d`'s first round is too long and
   its second ends the catch-up.
2. Catch-up in rounds: a round of replication to `d` that ends within a minimum election
   timeout marks `d` caught up (`note_learner_round`, core.rs:2002-2026; RAFT.md §1).
   Caught up means a matched log index, not an applied one; a learner fed a snapshot
   counts once an append after its install succeeds within a round (core.rs:1766-1796,
   2600-2620), and on an engine that a re-seed built not before `d` has the word of X's
   leader that the loss is settled (RAFT.md §1, D-212). That is D-029's round as built
   (RAFT.md:153-156), and a move adds no applied-index or install gate to it (Q28), but
   for a range that has merged another one. There `d` counts only once it has applied the
   last merge that X's leader has applied. An earlier change that came to nothing can
   have left a replica of X from before that merge on `d`. It gets the rest of the log,
   and it stops at the merge if `d` has no replica of the range that was merged (§6). It
   would become a voter that grants no vote (D-208). The leader asks `d` for the
   descriptor of its replica, which names the generation that the last merge gave it, and
   the joint entry waits for that word as it does for an address. An answer counts only for
   the change that asked. A range that never merged asks nothing and waits for nothing
   (D-276).
3. The joint entry, and once it commits, `C_new` (`after_commit`, core.rs:2033-2058).
   The joint entry waits until range 0 has said where `d` is, or that it has no record
   of it, unless `d` is a bootstrap node or X's leader has been told its address before.
   If it had to wait, `d` runs one round more. Both entries carry the address of every
   voter that is no bootstrap node and that range 0 had a record of when it joined. So
   whoever has the configuration reaches those voters without range 0, after a restart
   too (D-223). The joint entry also waits until every fence of its leader is committed,
   and so does that of a change that only removes (RAFT.md §1, D-231). While joint,
   commits and elections need majorities of both voter sets
   (`Configuration::has_majority`, types.rs:121-127). A leader outside `C_new` steps
   down once it commits (RAFT.md:152-153).
4. At the apply of `C_new`, each replica of X raises its descriptor's generation and
   records the new voters in the apply batch, and X's leader sends the meta update (§1).
5. `s`'s replica is collected only once some replica of X has applied a descriptor that
   excludes `s`: one at a higher generation than `s`'s own, or `s`'s own where that already
   excludes it, because it applied its removal itself or was a learner whose change was given
   up after its install (D-166). At `s`'s own generation the state may be another one, since
   only a merge's entries move it there: `s` can have left a frozen range, and it hears of no
   thaw (D-259). Applied means committed, so that is proof `C_new` committed. For a range
   that was merged into another one there is a second proof, from the descriptor of the
   range that holds X's start key now (§6, D-208, D-272). `s` asks that range's leader in
   the same way. The answer has to leave `s` out, to hold X's start key and to be at a
   generation above that of `s`'s replica, and it is no proof while a replica of another
   range on `s` may still need X's frozen one. The mark then goes to *never*, and
   `RangeRemoved` has the cause `ended`. Until then its state stays: `s` can be the one server that is able to finish
   the change (RAFT.md §1, D-213), and a truncation that
   reverts `C_new` makes it a voter again. A replica emptied early is a placeholder on
   its node, which a leader of X re-seeds (§5), and what it had promised would be gone:
   the entries it had acknowledged, which may have committed on its word, and its vote
   in a term. After ten maximum election timeouts with no message from a leader of X,
   `s`'s replica asks the voters that meta names for X for X's descriptor, and collects
   itself on such proof; CockroachDB's replica GC consults a newer descriptor the same
   way. Meta names no leader, and only X's leader answers. It refuses `s` while its
   configuration in force, on either side of a joint one, or its change in flight names
   `s`: its own applied descriptor still leaves out a node that it is adding. A change
   asked of it first takes back every such question that waits there (D-166). Otherwise
   the leader answers once a majority has acknowledged a round that it sent at or after
   the question. Its lease does not answer: a leader whose machine was suspended can
   wake with a lease that is good by its own clock, long after another leader took `s`
   back, and a deletion cannot be undone (D-211). The answer names X's open splits as well,
   but for one that the leader's node knows to be closed.
   Where the log of `s` has the entry of one and has not applied it, `s` applies it and asks
   again (§5, D-262). A replica that stands still at a merge (§6) applies nothing more. It is
   deleted whatever it knows to be committed, as soon as an answer names no split that its
   log has (D-276). Before it deletes anything `s` makes its mark of X durable: the
   generation of that descriptor, and its replica's last term
   and vote. X comes back to `s` only at or above that (§5). Then X's Raft state and X's
   span go in one switch of the engine's manifest. `s` traces `RangeRemoved` as soon as
   that switch is durable, and cleans up behind it after that. A crash inside the switch
   can keep the deletion and leave no such record, and then the mark alone says at the
   next start that X has left (D-167). From before the mark until X is out of the node's
   tables `s` holds X's span, so that a split's apply there comes before all of this or
   after it (§5). The ten timeouts are measured and stay (D-234). They are too long where
   `s`'s replica stands in the way of another range's new one, since that range can be
   without a majority until then. There `s` asks after one timeout of silence, then two,
   four and eight timeouts after its last question, and at most ten (D-255). Its proof rests
   on the silence from the question to the deletion, and never on the silence before it. §10's
   `GcBeforeRemovalCommitted` collects it early.
6. The rebalancer learns completion by reading X's descriptor from X's leader. `Change`
   is answered `Done` on accept and its completion shows only as configuration entries
   (node.rs:848-856, 902-915; D-029). A leadership change before the joint entry
   abandons the change (D-032), and so does the leader itself once the new server has
   answered nothing for ten maximum election timeouts (D-245); a rebalancer that still finds the old voters at the old
   generation after a bound traces the move `abandoned` and may begin it again. `abandoned`
   says only that the operator stopped waiting. The change can still be under way in a leader
   that goes on leading, and can complete later, for as long as the new server answers. Until
   it has completed or is given up, the leader refuses every other change of X's voters and
   every split of X. To begin again is an ordinary begin. A replica that the new server was
   given is refused its question until then, and collected by step 5 after it. An operator that hears no
   leader of X within its patience reads X's descriptor again from meta and asks the voters that it
   names too: an earlier move that it gave up may have completed, and the leader may be on a node
   that it does not know (D-245). If meta names another range for X's first key, at a generation above
   the one that the move named, X was merged away, and the move is `abandoned` (D-286).
   `d` may hold a replica of X from the first attempt. Then the move is refused until `d` has
   deleted it by step 5, and the operator is told that waiting helps. If X's leader has
   another descriptor by then, the operator is told to read it again (D-234). And a
   request for the voters of the change under way or, with none under way, the voters in force
   is answered `Done` and proposes nothing (D-029).

The rebalancer traces each decision as `RebalanceMove { range, from, to, phase }`, with
phases `begun`, `done` and `abandoned` (§8).

**Membership changes and snapshots on one schedule.** Every move of a range with a
compacted log crosses the membership path and the snapshot path together. Phase 2 has
exercised them apart: "the main sweep never proposes `Change`; the membership scenario
never crosses the snapshot threshold. The interaction … is unit-tested only"
(OVERNIGHT.md:188-191). `sim/membership.rs` is extended past the snapshot threshold
before `sim/move.rs` is built, filed first as issue #46 under the rule against widening
a phase (Q34).

**Quarantined replicas.** A replica on a store a re-seed rebuilt never votes again
(D-035), and it counts for commits once its range's leader has committed a fence behind
the loss (RAFT.md §1, D-212). Where rebuilt stores vote again (D-316) it votes once its leader has told
it so, and the rebalancer moves none off for its loss.
D-035 rejected replacing such a server by a membership change because the
recovery path then had no membership machinery and needed an operator per refusal
(DECISIONS.md:1522-1524). Phase 3 has both, and needs them: with Q15's whole-node
refusal a node that loses one table has every replica re-seeded and quarantined, and
once two nodes have, the ranges with replicas on both can keep a leader they have and
cannot elect one (§4). The rebalancer moves quarantined replicas off, one per range at
a time, before any balancing move, and counts a node's quarantined replicas apart from
the rest (Q33). A move is a change on the range's leader, so a range with two
quarantined replicas and no leader can neither elect nor be moved; that is not accepted
silently, and is issue #44 (Q33).

**Node add and remove (SPEC exit criterion 2).** A node is added by `AddNode` and removed by
`RemoveNode`, operator writes to range 0 carrying the node's id and address (Q8) and the
count of the record that they replace (§4); a removed node is drained by moves before it
stops. The rebalancer says once in its office that the node is empty (`NodeDrained`, D-277):
no descriptor in meta names it, it answers that it holds nothing, so what was removed there
is deleted too, and since the node is to go a leader of every range has answered, or the
bound on a move has passed, and none has named a change of voters that can bring it a
replica. While a node holds a range that meta does not have, the word waits. Then the
operator can stop it. Its record in range 0 stays as it is. A node that crashes and stays
down is not detected in Phase 3: the rebalancer counts it and its replicas until an operator
removes it (Q8). Its replicas are then moved off although it is silent, and it is never
called empty, since it says nothing. A bootstrap node is never removed: range 0 refuses the
command. The exit criterion's add and remove use non-bootstrap nodes (Q9).

## 8. The invariants and how the trace checks each

Every state transition of this document emits a trace event, and every check below is a
function of the trace. Today no event names a group: every `Raft*` event names a server
(trace.rs:368-652), and the enum already says it "grows with each phase (range id, …)"
(trace.rs:70-75). The moirae export's `convert` is an exhaustive match
(crates/ananke-env/src/moirae.rs:277-988), so a new event does not compile without its
export line, and SPEC §1.5 already reserves a `range` field in `msg`, `log.data` and
`state.patch` "so a filter can carve a per-range trace" (SPEC §1.5).

Changes to existing events, each recorded with its node and two times as today (D-047):

| Event | Change |
|---|---|
| every `Raft*` event about a replica | gains `range`; the events about a node's store are below the table |
| `RaftApply` | gains `key` for a single-key command, and `effect`: `applied` for a client command executed within its range's span, whatever it wrote — a `Cas` whose compare failed returns `Swapped(false)` and writes nothing (apply.rs:260-267) and is `applied`; `out_of_span`, `frozen` or `fenced` for a client command refused at apply (§3), the last for a write from before the range's last merge; `took` for a range command (§5, §6) that took effect; `aborted` for a `Merge` that applied as an abort; `refused` for a range command whose re-check failed and that applied as nothing; `none` for a no-op or a configuration entry |
| `RaftRead` | moves from the core, which traces it when a read is confirmed (core.rs:1175, 1202), before the server holds the key or has served anything, to the server where it serves (node.rs:2131-2150); keeps `index` and `lease`, and gains `key` and `applied`, the applied index of the engine version it was served from (§3) |
| `RaftProposed` | gains `range` (with every `Raft*` event), which the history's closure needs (§9) |
| `ClientInvoke`, `ClientReturn` | unchanged: the history knows no ranges (§9) |

**Events about a node's store.** With one engine per node (Q2) several existing events
describe the node's engine, not a replica. `RaftRefused`, `RaftAdopted` and
`RaftServerFailed` stay per node and carry no range. A node's `RaftRefused` clears, for
every range, what checks 2 to 4 hold for that node, as a server's clears it today
(invariants.rs:557-559, 595-597), and every span check 8 holds for the node; every
replica on the node counts as refused in the per-range majority rule below.
`RaftRecovered`, `RaftReseeded` and `RaftProgressReset` are per replica and gain
`range`, and `RaftRecovered`'s `incarnation` is the replica's (Q26). A replica's re-seed
install traces `RangeCreated { cause: snapshot }` on its node, which restarts that
replica's floors in checks 2 to 4. A re-seeded system replica is the exception: its re-seed
writes its descriptor and index-0 state and its start restates it, so it is initialised,
and its install, as any install onto an initialised replica, creates nothing and restarts
the floors by the installed snapshot (D-116). A refused node re-seeds into a fresh engine in a new
directory, opened at once, each user range installed live as its stream completes (Q15; §11,
storage 8).

New events:

| Event | When | Fields |
|---|---|---|
| `RangeCreated` | a replica of a range is initialised: at bootstrap, at a split's apply, at an install on a node that held no initialised replica of the range | `range`, `cause`, `parent`, `start`, `end`, `generation`, `voters`, `floor_index`, `floor_term`, and `incarnation`, the replica's, drawn at this creation (Q26) |
| `RangeDescriptor` | a replica's descriptor changes at an apply; an install onto an initialised replica changes it (with `applied` the snapshot's last index); or it is restated at its node's start | `range`, `index`, `applied`, `start`, `end`, `generation`, `voters`, `state` |
| `RangesRestated` | a node has restated every replica it holds | `ranges`; `run`, the run nonce this start drew (§5; D-137); and `departed`, each range the node has a mark of, with the mark's generation, `u64::MAX` where the range has ended (§5, D-211, D-256) |
| `RangeReplicaCreated` | a node made a placeholder for a range it does not hold (§5) | `range` |
| `RangePromised` | what the node of a placeholder that may vote has promised: when the placeholder is made, and after each vote's write (§5) | `range`, `term`, `vote` |
| `FrameUnrouted` | a node dropped a Raft message because it has no address of the server that it is for: once for each range, server and kind of message while the range's configuration stays the same (D-223) | `range`, `to`, and `answer`: whether it answers a message of that server |
| `NodeRound` | a round of a node's `raft` task is over: it sent a frame or submitted a persist, and the last of its persists has resolved. Only where the node's configuration asks for it, since a node has hundreds of rounds a second at rest (§4, D-274) | `server`, `persists`, and `frames`: how many frames it made for each server |
| `RangeSplit` | a replica applied a split that took effect | `range`, `right`, `key`, `index` |
| `RangeSubsumed` | a replica of R applied a `Subsume` that took effect | `range`, `into`, `begun`, `index`, `generation`, `voters` |
| `RangeMerged` | a replica of L applied a `Merge` that took effect | `range`, `right`, `begun`, `index`, `right_index`, `right_generation`, `right_applied` |
| `RangeMergeAborted` | a replica of L applied a `MergeAbort`, or a `Merge` whose shared checks failed, that moved L from `Merging` with `begun` to `Live`; never for one that applied as nothing | `range`, `right`, `begun`, `index` |
| `RangeMergeStalled` | a replica of L stopped at `m − 1` on its own node's check (§6) | `range`, `right`, `index` |
| `RangeUnfrozen` | a replica of R applied an `Unfreeze` that took effect | `range`, `from`, `begun`, `subsumed`, the index of the `Subsume` it ends, and `index` |
| `RangeRemoved` | a replica's state was deleted: for a collection right after the `CurrentSwitched` that makes the deletion durable, and before the engine cleans up behind it (§7, step 5; D-167) | `range`, `generation`, `incarnation`, the replica's (Q26), `cause`: `merged`, `collected`, or, of a range that has ended, `replaced` by a snapshot of the range that took it in or of its heir, or `ended`, on D-208's second proof (§6, D-256), and for a collection and an end what the node keeps (D-211), at the generation `u64::MAX`, *never*, for a range that has ended: the `seq` of the answer it rests on, and its mark's generation, term and vote |
| `RangeCollectionAnswered` | a leader answered a replica that asks whether X has dropped it (§7, step 5; D-166) | `range`, `asker`, `seq`, `index`, `applied`, `generation`, `voters`, and `lease`: whether a lease confirmed the answer and no round (D-211) |
| `RangeCollectionRefused` | a leader refused such a question or took back one that waited at it, or a replica got one that does not carry its asker's client (§7, step 5; D-166). A replica that does not lead refuses it as any read, and traces nothing | `range`, `asker`, and `cause`: `named`, `in-change`, `voided` or `mismatch` |
| `RangeDescriptorRead` | a leader answered a `DescribeRange` of an operator or a move's driver (Q31), which it refuses for no change | `range`, `index`, `lease`, `applied`, `generation`, `voters` |
| `RebalancerOffice` | the rebalancer learned that its node leads range 0, or leads it no more (§7, Q29; D-257). A node that was deposed and has not heard of it has traced no end | `term`, range 0's, and `began` |
| `LeaderTransferDecided` | the rebalancer decided on a leader transfer and is about to ask the range's leader for it (§7, Q42; D-257). It does not say that the leader hands over | `range`, `from`, `to`, and `term`, range 0's |
| `RangeCollectionHeld` | a node holds the core of its own replica, which it is about to delete on such an answer (§7, step 5; D-166) | `range` |
| `RangeCollectionReleased` | the node let that hold go with nothing deleted, because something had changed since the answer or because the mark or the deletion failed (D-166). A deletion's `RangeRemoved` ends it otherwise, or the stop of the node: at a crash, or on an error, such as a deletion that quiesces the engine | `range` |
| `RaftSnapshotHeld` | a node holds the core of its own replica for a live install of the range, traced in the step that takes the hold (§11, D-066; D-237) | `server`, `range` |
| `RaftFenced` | a leader put a fence behind a follower's loss (RAFT.md §1, D-212) | `range`, `term`, `follower`, `index` |
| `RaftReseedSettled` | a re-seeded replica took its leader's word that its loss is settled, once for a store (RAFT.md §1, D-212) | `range`, `term` |
| `RaftMatchStarted` | a leader's `matched` for a follower rose for the first time under the store incarnation the follower's answer carried: the first rise after the leader recorded that incarnation, whether as its first record or by a change (D-042) | `range`, `follower`, `incarnation`, `matched` |
| `RaftAnswerBeyondLog` | a leader left out an answer, or the end of a snapshot's stream, by which a follower holds more of the log than the leader has itself. It takes a range id that two ranges were given (§10, `IdBlockResumed`), and the correct node never traces it (D-251) | `server`, `range`, `term`, `follower`, `matched`, `last` |
| `RaftLearnerRound` | a leader ended a catch-up round for a learner (§7) | `range`, `learner`, `from_index`, `to_index`, `ticks`, `caught_up` |
| `RaftChangeAccepted` | a leader accepted a `Change` | `range`, `voters`, `applied`, `term` |
| `RangeMismatchSent` | a replica answered `RangeMismatch`; a node with no replica of the range traces `RangeUnheldAnswered` (D-195) | `range`, `client`, `seq`, `at`: `receipt`, `read` or `apply`, `descriptors` as (range, generation) |
| `MetaApplied` | a replica of the meta range applied a `MetaUpdate`, and at bootstrap for range 1's initial record (index 0) | `index`, and per descriptor `range`, `start`, `end`, `generation`, `voters` and the sub-intervals it won |
| `RebalanceMove` | the rebalancer began a move, saw it done, or gave it up | `range`, `from`, `to`, `phase` |
| `NodeAdded`, `NodeRemoved` | a replica of range 0 applied an operator's `AddNode` or `RemoveNode` | `node` |
| `NodeDrained` | the rebalancer saw that a node which is to go is empty: no range names it and it holds nothing. Since the node is to go a leader of every range has answered, or the bound on a move has passed, and none named a change that can bring it a replica when it last answered (§7, Q8; D-277). It is said once in an office, and again if the node was taken back and is to go again, or if a replica came to it after the word and has left it | `node` |
| `RangeIdsLeased` | a replica of range 0 applied a refill of a node's block of range ids (§5, Q17) | `node`, `run`, the nonce the refill carried, `first`, `last`, the block's first and last id, and `index` |
| `ClientSend` | a client sent an operation's request | `client`, `seq`, `range`, `generation`, `to`, and `invoked`, the `seq` of the operation's `ClientInvoke`, which differs from `seq` on a resend after a replica's `RangeMismatch`, and on a get's resend after any (Q10, §9; D-195) |
| `ClientMismatch` | a client received `RangeMismatch` | `client`, `seq`, `descriptors` as (range, generation, start, end) |

At a node's start every replica restates its log, as a server does today before
`RaftRecovered` (RAFT.md §2, check 4), and then its descriptor as a `RangeDescriptor`
carrying its applied index; `RangesRestated` closes the node's restatement. The events
of one structural apply are traced in a fixed order, and the checks below rely on it: a
split's `RangeSplit`, P's `RangeDescriptor`, R's `RangeCreated`, then `RaftApply`; a
merge's `RangeMerged`, R's `RangeRemoved { cause: merged }`, L's `RangeDescriptor`, then
`RaftApply`; an install's `RangeDescriptor` for the replica it shrinks before any
`RangeCreated` of an install that follows.

The checks run where RAFT.md §2's do: the folds in one incremental checker, fed the
records since its last look every ten slices of fifty milliseconds and stopping the run
at its first violation, and re-run over the whole trace at the end (D-046); the rest in
`sim/` at the end. Checks 1 to 4 live in `ananke-raft`, over a generic group key, and
checks 7 to 26 in `ananke-shard` (Q40). A record of one range costs a fold as much in a
run of 1 000 ranges as in one of ten. Three kinds cost more, by the number of their node's
ranges: a crash, a refusal, and a start's `RangesRestated`. So does a record while an
overlap waits for the record that parts it (D-224). The folds keep their state in maps that
count each lookup and each entry of a walk, and `sim/tests/steps.rs` holds the counts, on
runs that it writes (D-248). RAFT.md §2's checks carry over
with their state keyed by range first:

1. **Election safety**, from a map of (range, term) to server. Today the key is the term
   alone (invariants.rs:443-453), and two ranges electing in one term would read as two
   leaders of it.
2. **Log matching**, over logs and floors per (range, server) (invariants.rs:40-49). A
   `RangeCreated` sets its replica's floor as an installed snapshot does
   (invariants.rs:80-106), so a split-born range's log starts at its floor.
3. **Leader completeness**, with the committed set per range; *commit by majority* takes
   each range's first configuration from its first `RangeCreated` that names voters,
   where today it takes `1..=servers` (invariants.rs:289-295; PROPOSED D-125); *commit by
   current term* and *committed entries stay* per (range, server). Leader completeness
   rescans the committed set at every `RaftLeader` (invariants.rs:493-520); keyed by
   range, the rescan is of that range's set.
4. **State machine safety**, a map per range from index to (term, hash, effect): a
   second value is a violation, so two replicas that apply one entry with different
   effects — one writing a key, another refusing it; one taking a split, another
   refusing it — are seen at the second. Per (range, server), applies are consecutive
   from the floor `RangeCreated` or an install sets. A `RangeRemoved` ends a (range,
   server)'s memory the way `RaftRefused` ends a store's today (invariants.rs:551-571,
   574-616), so a replica removed and later added to the same node starts clean (Q26). What
   it starts from is check 23's.
5. **Linearizability**, §9.
6. **Lease safety under drift**, per range. As built this is not a fold: it is check 5
   on every seed and a test that runs each drift-exceeded seed with the guard and
   without it (sim/tests/raft.rs:1433-1500). It carries over the same way. The promises
   that a lease rests on have a check of their own, which the sweeps of the correct system
   ask on every seed (RAFT.md §2, `sim/lease.rs`; D-215).

The new checks. Checks 7 to 12, 16, 18, 19 and 24 are properties; 13, 14, 15, 17, 20 to
23 and 25 are rule folds, which see a broken rule the first time it is exercised and not
only when its consequence lands.

7. **Descriptor agreement.** Fold `RangeCreated` of a bootstrap or a split, as the value
   at (range, `floor_index`), and `RangeDescriptor` at an apply, as the value at (range,
   `index`): a map from (range, index) to (start, end, generation, voters, state); a
   second value for one (range, index) is a violation. A restatement at a node's start,
   and an install — its `RangeCreated { cause: snapshot }` or its `RangeDescriptor` —
   carry an index and must equal the map's latest value at or below that index,
   whichever of the two is traced first. A begin, a freeze, an abort and an unfreeze
   change the state and keep the generation, and a crash can cut the record of one. So a
   statement that differs from the value in the state alone waits as long as an index is
   left for the change (D-256): one after the value, at or below the statement, whose
   apply no replica has traced, and for a begin or a freeze the one that the state
   names. Where a replica has shown the value's state, the entry lies above the last
   index that shows it. It is judged again at each index that is traced for the first time
   and at each new value. It is a violation once no index is left, and a run may end while
   it waits. The
   `RangeCreated` of an install says no state and is held to the rest. This is state
   machine safety for descriptors, and where the single batch of §5's split and §6's
   merge is proven: a node that restarts with a descriptor its applied index cannot hold
   is seen here. Every check below that reads "check 7's map" reads this map; a lookup
   by (range, generation) takes the first value traced at that generation. Cheap, exact.
8. **One owner per key on a node.** Fold `RangeCreated`, `RangeDescriptor`,
   `RangeRemoved`, `RangesRestated`, `NodeCrashed` and a node's `RaftRefused`: per node,
   the spans of its initialised replicas, subsumed ones included, since they still hold
   their data. After every event that changes one, taken in the fixed orders above, no
   two of a node's spans overlap. And a node that is a voter of P's configuration at
   `s`, whose replica of P has applied `s` — traced as `RangeSplit`, as a `RaftApply` of
   `s`, or restated at an applied index at or past `s` — when some replica of P applied
   `s` with effect `took`, holds R initialised from then until a `RangeRemoved` of R or a
   `RaftRefused` on that node; a `RangesRestated` without it is a violation, unless it says
   that the node has left R since. Where a crash cut the `RangeRemoved` from the trace,
   only that says so (§7, step 5; D-167). Where a start says nothing of it, the spans that
   it states can still show that a merge took R in (§6, D-256): they hold every key that the
   node's replica had, each at a generation above that replica's, and none of them has grown
   without a rise of its own generation. Behind an install that the crash cut as well, R's
   first key is enough, since the range that the install brought may end sooner. The node
   owes R no more then, and check 23 asks for its mark. A node that left R at a later
   generation than the split gives it makes no R at `s`, and owes none (D-211). Such a voter
   that held no R at `s`, but a range that R had split into, made no R (§5, D-214): it holds
   R from when R is installed there. A statement
   of P past `s` counts as the apply only where it is the first that the trace says of
   that replica past `s`. A voter whose replica an install put there owes R from the
   moment it holds it (D-107, D-141). A node that gets R again after a `RangeRemoved` owes
   it again (D-218). A node that is not a voter there traces no
   `RangeCreated { cause: split }` of R. P's configuration at `s` is the committed one that
   check 18 reads. Where a later one at or below `s` was appended and no apply of it has
   been traced, the creation is judged once one has, and else at the run's end, by what
   has been traced by then (D-228). And the spans an
   install replaces, `SpanInstalled`, overlap no span the node holds of a replica other
   than the one installed, which its Raft keys among the spans name: a descriptor says
   what a replica claims and a switch what it removes (D-128). Nor do they overlap the span
   of a right half that a split of that range makes on the node later in the trace, where the
   snapshot covers the split: the snapshot brought no key of that half, and the switch removed
   those that were there (D-220). And a node creates
   no replica it holds: a `RangeCreated` of a range on a node whose spans hold it —
   created there, or restated there since its last crash, with no `RangeRemoved` of it and
   no `RaftRefused` on the node between — is a violation, whatever the cause of either
   creation (§5's "R already initialised here"). That a start states every replica its node
   has is check 23's to ask (D-211, D-216). Incremental: an interval map per node.
9. **Serving within span.** Fold `RaftApply` and `RaftRead` with check 7's map. A
   `RaftApply` whose effect is `applied` and whose key lies outside the span of its
   range's descriptor in force before its index, or whose descriptor is subsumed, is a
   violation; so is one whose effect is `out_of_span` for a key inside it, whatever the
   state, and one whose effect is `frozen` on a range that is not subsumed. So is one whose
   effect is `fenced` for a key that the range does not serve. The fence of a merge has a
   clause of its own (D-267, §3). A write whose effect is `fenced` needs a merge into its
   range below its index. Where the client named the range at that merge's generation or
   later alone, the leader that proposed the entry had not applied the merge. And behind the
   merge no write is `applied` that its client named at lower generations alone. A `RaftRead`
   whose key lies outside the span of the descriptor at its `applied`, or on a subsumed
   one, is a violation. Where the replica had stated a later generation of its range, or
   another state at the same one (D-256), than any value traced at or below that index —
   a restatement or an install, after a crash between a durable apply and its trace —
   what it did must agree with its own statement. It is then judged by check 7's map
   once a value of that generation and state, or a later one, is traced at or below the
   statement's index, and again at each later value of the range. If none is when the
   whole run ends, it is a violation there if the map made it one at once, or if the map
   as it stands does. An install says no state, so what a replica does after one waits
   too where the state alone is wrong with it. If at the end the map lacks the state
   alone, and check 7 lets the statement wait, what the replica did stands by what it had
   stated (D-256). Elsewhere the statement only defers the verdict and
   is never the value, as in check 16 (D-224). Cheap, exact.
   A node also serves nothing from a replica that it no longer has (D-287). A replica
   ends with its `RangeRemoved`, with a start of its node that does not name it, unless
   that start recovers it as one whose store was given up, and with the refusal of its
   node's store. One begins with its `RangeCreated`, an install, its `RaftRecovered` and
   a start that names it. An apply or a read of the range that was decided between an
   end and the next beginning is a violation.
10. **Owners' generations rise.** Fold the first `RaftApply` of each (range, index) with
    effect `applied` and a key, with the generation of its range's descriptor in force
    before that index from check 7: a map from key to the (generation, range) that last
    wrote it. A write at a lower generation is a violation, and so is a write by a
    different range at a generation not above the recorded one: sibling halves share
    `g + 1`, so without the range a left half writing a key its right sibling had written
    would pass. Reads are not folded: a read whose read index lies below a split may be
    served after the right half has written, and still linearizes before that write
    (§9). A write by a replica that had stated a later generation than any traced counts
    at the stated generation, and waits as in check 9 where the map alone does not show
    it to be right. It is then judged by the generations that the map gives to it and to
    the write before it, once a value of the stated generation, or of a later one, is
    traced, and again at each later value of either range. Where the run ends, it is
    judged as in check 9. Within one range the log orders the writes, not the trace: a
    crash can put the first trace of an index behind that of a later one. Raft's check 4
    asks the order of each server's applies (D-224). Cheap. It is §1's rule, which meta
    and the client cache merge by.
11. **A merge applies only where its preconditions hold.** Fold `RangeMerged` with
    `RangeSubsumed`, check 7's map, a history per (range, index) of the configuration in
    force, built from each `RaftConfig`'s `index` (check 3 keeps only the latest per
    server, invariants.rs:278-279), and check 4's applied index per (range, server). At
    each `RangeMerged { range: L, right: R, begun: h, index: m, right_index: f }` on node
    `n`: some replica of R traced `RangeSubsumed { range: R, into: L, begun: h, index: f
    }` at the merge's right generation, or a replica's descriptor states that freeze,
    where a crash cut the record of it; L's end at `m − 1` is R's start at `f`; L's
    configuration in force at `m − 1` and R's at `f` are the same plain voter set; no
    replica of R ever traces a descriptor of a higher generation than that one, as a
    change that was in flight at `f` would give it; and `n`'s replica of R has applied
    at least `f`, which `right_applied` must also say. A violation otherwise. Learners
    are not checked here: configuration entries carry none (core.rs:1985-1988,
    2044-2047), so a `RaftConfig`'s `learners` is always empty; a replica of L on a node
    that lacks R, a learner or not, is caught by the last clause if it merges at all.
    A merge that still waits for the spans or the voters where the whole run ends is a
    violation. Cheap, exact.
12. **A freeze ends only by its merge or an abort that took effect.** Fold `RangeSubsumed`,
    `RangeMerged`, `RangeMergeAborted`, `RangeUnfrozen` and `RangeDescriptor`, in record
    order, by first apply across replicas, and `NodeCrashed` and `RangesRestated`, between
    which a node states what it has. An attempt is known by L and `h`, a freeze by R and
    `f`. A `RangeUnfrozen { range: R, from: L, begun: h, subsumed: f }` is a violation
    unless one of two records stands before it: a `RangeMergeAborted { range: L, right: R,
    begun: h }`, or a start's statement of L that only an abort of `h` leaves. That one is
    at an applied index above `h`, is `Live`, and is otherwise the last descriptor shown of
    L below that index, which was `Merging` with `h`; a merge raises the generation and
    moves the end. A crash between the abort's batch and its record leaves no other trace of
    it. An unfreeze whose L and `h` are not those of the freeze at `f`, where the trace has
    shown that freeze, is a violation too. A merge and an unfreeze of one freeze or of one
    attempt are a violation whichever comes first; so are a merge and an abort of one
    attempt. A `RangeSubsumed` that names other voters than R's descriptor at `f` is a
    violation (D-261); no later descriptor is asked, since a frozen R can still finish a
    change of its voters that it had accepted. So is a frozen R that names another start of
    L than L's descriptor at `h` (D-261). The check has a second fold, over
    `RangeMergeProposed`: a `Merge` or a `MergeAbort` that L's leader proposed before it had
    applied an entry of its own term is a violation, and so is a `MergeAbort` of an attempt
    whose `Merge` the same leader proposed before it in that term (§6, D-261). Where a crash
    cut the record of a freeze, a merge or an unfreeze, the next
    descriptor that shows it counts (D-244). The first clause sees an unfreeze whose apply
    lands before any abort of its attempt took effect; the proposal itself is not traced, so
    an unfreeze proposed early whose apply happens to follow the abort is seen only if the
    merge wins. Cheap.
13. **Incoming voters are caught up** (a rule fold, D-029). Fold `RaftChangeAccepted`,
    `RaftLearnerRound`, the leader's `RaftProgressReset` and `RaftConfig`, and what each
    learner takes into its log, by its terms. At a leader's `RaftConfig` that is joint and adds
    voter `d`, the same leader in the same term traced a `RaftLearnerRound` for `d` with
    `caught_up` and `ticks` below the minimum election timeout, since it accepted the change;
    and since then a store of `d` took the leader's log through that round's `to_index`, while
    `d` was at no later term. An entry is the leader's if it is of the leader's term. A
    snapshot takes `d` as far as its last entry, if that one is. What happens to `d` later
    takes nothing back while the leader has not heard of it: `d` can go on to a later term, and
    its node can refuse its store or remove its replica. A `RaftProgressReset` of the leader
    names a store of `d` that it has heard, and what the stores before that one took counts no
    more. With the incarnation 0 it says that `d` has no store, and while that is the last the
    leader has heard, no store that has ended counts. A cut at the leader's own term takes it
    back too (D-216). The leader's word is not enough: an answer of a store of `d` that was
    delivered to the leader's node in its term, one maximum election timeout before it decided
    on that `RaftConfig`, counts as heard whether or not the leader says so (D-237). Where
    nobody knows what was delivered, as in a trace written by hand, a strict question stands in
    for that: as the `RaftConfig` is traced, `d`'s replayed log, entries or floor, still
    reaches that `to_index` (D-216).
    A violation otherwise. Stage E adds one question for a range that has merged another
    one: before that `RaftConfig`, `d` has applied the last merge that the leader had
    applied, or has installed a snapshot from at or above it (§7, D-208). Cheap.
14. **A replica is collected only after its removal committed** (a rule fold, D-033, D-213).
    Fold `RangeRemoved` and `RangeCollectionAnswered` with check 7's map and each leader's
    configuration. A leader's answer to a node that its configuration in force or its open
    change names is a violation (D-166). A `RangeRemoved { cause: collected }` of range X on
    node `n` at generation g is a violation unless before it some replica of X traced a
    `RangeDescriptor` above g whose voters exclude `n`, or `n`'s own at g did, and a leader
    of X answered `n` so (D-166); check 18 ties those voters to the committed `C_new`. One
    with `cause: merged` is a violation unless `n`'s previous record is a `RangeMerged` with
    `right: X`, the fixed order above, and unless the merge took X as its freeze left it
    (§6, D-256): at the generation of the freeze, by a replica that had applied it, and
    that `n` had said last to be frozen into that range, for that attempt, at that index.
    Three more deletions rest on X having ended (§6, D-256): `cause: replaced`, by a
    snapshot of the range that took X in, or of its heir; `cause: ended`, by D-208's
    second proof; and a start of `n` that does not state X and finds its mark at *never*,
    where a crash cut the record. Each is a violation unless somebody has shown another
    range over X's first key at a generation above that of `n`'s X, and `n` needs its X no
    more: where it had said last that X is frozen for an attempt of L, its replica of L
    has come to that attempt's begin and is not merging in it. A replaced one follows an
    install whose switch names X's Raft keys, and a replica of L that the same install
    replaces needs nothing. An ended one names an answer to a read of `n`'s present run,
    which a round confirmed, from the range that holds X's first key, whose descriptor
    leaves `n` out. Where only an install has told of X, or of the merging L, the trace
    has no state of it, and the three pass. An answer's voters are not held against check
    7's map, its `seq` names the run of `n` that asked and not the question, and what `n`
    heard of a leader is not traced, so a collector that skipped its silence passes here
    (D-166). Cheap.
15. **A move keeps the replication factor** (a rule fold, Q32). Fold each range leader's
    `RaftConfig`: a configuration in force, plain or either side of a joint one, with
    fewer voters than the replication factor, on a range whose previous configuration
    had at least that many, is a violation. Asked only in scenarios with at least as
    many nodes as the factor. Cheap.
16. **The meta range never goes back and names only real descriptors.** Fold
    `MetaApplied` with check 7's map, from the bootstrap's `MetaApplied { index: 0 }`.
    Every descriptor a meta apply names — range, start, end, generation and voters —
    equals the first value check 7 traces for its range at its generation. One whose
    value was traced before the meta apply is judged there. One whose value was not, but
    which a restatement or an install had stated exactly — start, end and voters, at
    that generation, traced before the meta apply — waits, and is judged on the record
    that puts the value: a node that crashed between a durable apply and its trace
    restates what it applied, and may send it (§1, §5). A statement only defers the
    verdict and is never the value. One still waiting where a run ends is a violation
    there, asked of a whole run that was not stopped and never of a prefix. Any other is
    a violation at the meta apply. And per key, the generation meta names never falls
    from one meta index to the next, a waiting descriptor's from its own index.
    Incremental: an interval map.
17. **A client refreshes on a mismatch** (a rule fold). Fold `ClientInvoke`, for each
    operation's key, `ClientMismatch` and `ClientSend`. A `ClientSend` for an operation,
    after a `ClientMismatch` for it that named a descriptor of generation G whose span
    contains the operation's key, to a range at a generation below G, is a violation.
    Cheap.
18. **Descriptor lineage.** Fold `RangeSplit`, `RangeCreated`, `RangeMerged` and
    `RangeDescriptor` with check 7's map and check 11's configuration history, at the
    first apply of each (range, index). At a split of P at `s` with key `k`, where P's
    descriptor before `s` is `[x, y)` at g, `Live`: P's value at `s` is `[x, k)` at g +
    1 with P's voters, and R's `RangeCreated { cause: split }` is `[k, y)` at g + 1 with
    the voters of P's plain configuration in force at `s`, floor index `s` and floor
    term 1 (Q20). The clause on R is asked at the first apply by a voter of that
    configuration, for no other node makes R (Q23), and a node without a vote can be the
    first to apply the split: R's creation has to be traced by then. A split that only
    nodes without a vote have applied when the run ends is counted, and its R is not
    judged (D-284). A split that takes effect where P is merging or frozen is a violation,
    whatever it leaves: only the merge's own entries take effect there (§6). One that
    its apply refuses there is right. At a merge of R into L at `m`: L was in the
    attempt that the merge names, and L's value at `m` is `[L's start, R's end at f)` at
    max(g_L', g_R) + 1 with L's voters. At any other change of a range's value at index
    `i`: the span is unchanged; the generation rises by exactly one where the entry at
    `i` is a plain configuration following a joint one, and the voters then equal that
    configuration's; anywhere else generation and voters are unchanged and only the
    state moves, along `Live`→`Merging`→`Live` or `Live`→`Subsumed`→`Live`. Installs and
    restatements are check 7's. And the right half's id is fresh (Q17, §5): folding also
    `RangeIdsLeased` by the first apply of each of range 0's indices, and check 1's map,
    no two `RangeIdsLeased` grant a common id; at the first apply of a split of P that
    took effect, with `right` R, no `RangeCreated` of R and no `RangeSplit` whose
    `range` or `right` is R was traced before that split's first `RangeSplit`, and R
    lies in a block a `RangeIdsLeased` traced before it granted to the node that led P
    in the split entry's term, carrying the run that node's last `RangesRestated` before
    it took office in that term stated (D-137: the run, not only the node, §5's second
    rule). The clauses on values and on configurations wait, as in check 9, where the
    replica had stated a value below the change that no apply has traced, or where no
    apply has traced the latest configuration below it. A merge waits as well until the
    map has R at the generation that its record names. And all of them wait for a change
    of the state, which keeps the generation (D-256): where the replica had stated
    another state than the map has, and where an install made it, whose record says no
    state, above a value that is not live, until every entry between the two has been
    traced. Only a live range takes a split or new voters, so above a live value these
    two are judged at once, and the state that the split found is asked again when those
    entries have been traced. Where the run ends first, a change that waits for the
    state alone is judged by what its replica had stated, and an installed replica had
    the state that the change can start from: a correct run ends so where a crash cut
    the trace of every replica that applied the change below. Any other change that
    still waits is a violation where it was one when it began to wait, or where the map
    as it stands makes it one. A node can have a range before the split that makes it is
    traced, by an install or as the parent of a split. That split then lies at or below
    the replica's index, and the map comes to the replica's generation. If not, the id
    was taken twice (D-224). Cheap, exact.
19. **The ranges tile the keyspace.** Fold check 7's map, in record order by first apply:
    the latest value of every range, with a range dropped at the first `RangeMerged` that
    names it as `right` until a later new value of it is traced. After every event no two
    of those spans overlap, and after every `RaftApply` of a range command they cover the
    addressable keyspace with no gap. Where check 8 is one node, this is the cluster. A
    gap that descriptors stated past the latest values hold wholly waits, and so does an
    overlap with a range that was stated clear of it. Either is over once the spans are
    right and what was stated is traced, and is a violation where the whole run ends
    before that (D-224). The right half of a split that only nodes without a vote have
    applied is nowhere yet, as check 18 reads it: its span is no gap until a voter
    applies the split. A run that ends at rest leaves no such split (D-284). Incremental:
    an interval map.
20. **A placeholder votes once** (a rule fold, Q22). Fold `RangeReplicaCreated`,
    `RangePromised`, `RangeCreated`, `RangesRestated`, `RangeRemoved`, `RaftRefused`,
    `RaftRecovered`, `RaftTerm`, `RaftVote`, `RangeSplit` and `RaftVotesAgain`. Node `n` holds a replica of R from a
    `RangeCreated` of R or a `RangesRestated` naming it, to its `RangeRemoved` of R or its
    `RaftRefused`. The restatement counts because a creation can be durable and never
    traced: a node that crashed with a split's batch durable restates the right half at its
    next start (D-113). The refusal ends what the node held because the node's loss is every
    replica's (Q15): what it holds after is what its re-seed restates or an install
    creates (D-136). A `RaftVote` with `granted`, vote or pre-vote, of R on `n` while `n`
    holds no replica of R is its placeholder's. These are violations (D-251):
    - such a grant where `n` has ever held a replica of R, or where it has traced a `RaftRefused` and the trace does not
      show that R was made after the last one. It shows that where the split that made R lies behind the `last_index` of
      the `RaftVotesAgain` that `n` has traced of R's parent since, or the parent was made so itself. The split's index
      is taken from whichever node traced it (D-326);
    - such a vote that is not the last promise of `n`'s last `RangePromised` of R, such a
      pre-vote that is for no later term than that, and either one where `n` has traced no
      `RangePromised` of R since its last start;
    - a `RangePromised` of an earlier term than the one before it on `n`, or of the same term
      with another vote. A start that has lost a promise shows here;
    - a `RangePromised` of R while `n` holds a replica of R. A placeholder's vote that is written
      late takes the replica's own term and vote away;
    - where the last promise is of a term above 0 and `n` then makes a replica of R: a
      `RaftTerm`, `RaftRecovered` or vote of that replica below the promise's term, a vote in
      that term for another node, its own among them, and a first term that a message told it
      before it had said one of its own.

    Cheap, exact.
21. **A removal is durable** (a rule fold). Fold `RangeRemoved`, `RangeCreated`,
    `RangeDescriptor` restatements and `RaftRecovered` per node. After `n`'s `RangeRemoved`
    of X, a `RaftRecovered` of X on `n` at the incarnation removed is a violation: the
    deletion did not survive the crash. One at another incarnation is a new replica, whose
    `RangeCreated` a crash can cut from the trace (D-216). A `RangeDescriptor` names no
    incarnation, so a restatement of X is a violation while the removal has been followed by
    neither a `RangeCreated` of X nor a `RaftRecovered` of X at another incarnation. That the
    start names X among the ranges it has left excuses nothing, since the mark is durable
    before the deletion (§7, step 5). A removal that a crash cut from the trace is not asked
    here, nor by check 14 or the re-add window below. Checks 8 and 23 read it from the next
    start (D-167). Cheap, exact.
22. **Changes are accepted only on a live range, by a leader that has applied its term's
    first entry** (a rule fold, §6). Fold `RaftChangeAccepted` with every
    `RangeDescriptor`, those that a start states included, `RaftLeader`, `RaftTerm` and
    `RaftRecovered`, which end a leadership, and each leader's `RaftApply`s. Two things are
    violations, each with a verdict of its own: a `RaftChangeAccepted` where the range is
    `Merging` or `Subsumed` at the later of its `applied` and the last index at which the
    accepting node has shown its own replica (D-244), and one whose leader has traced no
    `RaftApply` of an entry of its own term at or below that `applied`. A `RangeCreated`
    names no state, so the first says nothing of a state that only an install brought.
    Cheap, exact.
23. **A range comes back to a node no older than it left** (a rule fold, D-211). Fold
    `RangeCollectionAnswered`, `RangeRemoved`, `RangesRestated`, `RangeCreated`,
    `RangeDescriptor`, `RaftRefused`, and each replica's `RaftTerm`, `RaftVote` and
    `RaftRecovered`, per node and range. Six things are violations. A `RangeCreated` of X
    on node `n`, whatever its cause, at a generation below the highest at which `n` left X.
    A `RangeRemoved { cause: collected }` whose kept generation is not that of a leader's
    answer to the read it names, or is that of answers which only a lease confirmed. A
    `RangesRestated` of `n` that lacks a range `n` has left, or names it at a lower
    generation. One that lacks a range of which `n` held a replica, with no `RaftRefused` of
    `n` between, and does not say that `n` left the range at the generation that replica
    stated last or a later one. And a term or a vote that goes back across a removal: the
    removal keeps less than its replica had stated, the next replica starts in a lower
    term than the kept one, or it votes for another server in the kept term. The sixth is
    of a range that has ended (§6, D-256). A `RangeRemoved` of any other cause than
    `collected` leaves X at *never*, `u64::MAX`, which is above every generation: no
    `RangeCreated` brings it back on `n`, each later start names it so, and none holds X
    or states it. Where a crash cut that record, a start that holds X no more and holds
    another range over X's first key at a generation above that of `n`'s replica shows the
    same, and the mark that it names for X is at never. Where that other range has left
    `n` too, the start looks as after a move that took X from `n`, and a lower mark
    passes. A replica beside its mark at never is right until its deletion, for the mark
    goes first (D-211), and wrong once `n` has lost its engine. A refusal of the store
    ends the comparison of terms and votes, since a replica fed again is quarantined and
    never votes (D-035), and not that of the mark. Cheap, exact.
24. **An install holds what its take held** (D-216; number 23 is D-211's). Fold
    `RaftSnapshot`, `RaftSnapshotState`, `RaftSnapshotLeft`, `SpanInstalled`, `RaftApply`,
    `RangeRemoved`, `RangesRestated` and `NodeCrashed`. A snapshot is known by its range, its last index and
    that entry's term. Every take of one snapshot holds the same user keys, on whichever node,
    since what a range holds at an index follows from its log. So an install whose user keys
    differ from those of the first take of its snapshot is a violation, and so is a later
    take that does. A take read back while its replica was applied elsewhere, or beside an
    install of the range, says nothing. An install read back at an applied index past the
    snapshot may differ. Such an install, and one whose take was never read back, is counted
    and not judged. A key that the node reads in the part of the range's span that the
    install gave up is a violation as well if the switch left it, which the number of its
    write says. One written since the switch was numbered is a violation if an entry of the
    range named it later than that, or if no entry of another range on that node has named it
    since. Otherwise it is that range's: a replica that its log brought back after a lost
    store is held to no span. Asked at the run's end. Cheap.
25. **A request to a voter has a route, and no answer is dropped for want of one**
    (D-223, D-230). Fold `RaftConfig` and `FrameUnrouted`. A node that drops a request
    because it has no address of the server that it is for, where its latest configuration
    of the range names that server a voter, in either set while it is joint, is a violation.
    So is an answer that is dropped for that reason, whoever it is for: it could have gone
    back to its request's sender (§5). A request to a server that is catching up is counted
    and not judged. Cheap.
    Beside it, and with no number of its own, stands *the rule on a round's frames* (§4,
    D-274). Fold `NodeRound`. A round that made more frames for one server than one, and one
    for each persist, is a violation. A trace without the event says nothing about it.
26. **A right half keeps its majority** (§5, D-262). Fold `RaftAppend`, `RaftTruncate`,
    `RaftApply`, `RaftSnapshot`, `RaftCommit`, `RaftRecovered`, `RaftRefused`,
    `NodeRestarted`, `RangesRestated`, `RangeSplit`, `RangeCreated` and `RangeRemoved`, per
    split `s` of a range P that makes R. It is asked until a record of any server shows a
    committed entry of R's own: a commit, an apply, a snapshot, a recovery, or a split of R.
    Two things are violations until then. A voter of R that has `s` in its log of P, and has
    not applied it, is given P from after `s`, or deletes its replica of P. And fewer of R's
    voters than a majority have R, or `s` in their log. A voter that lost a store with one of
    the two in it counts for as long as it has neither again. One whose store had neither
    does not count. While one of R's voters has started again and has not stated what it
    holds, the second is not asked of R at all, since a crash can have cut that voter's
    apply of `s` from the trace. The first is asked at every record. Where a start states
    R before anybody has traced the split, the split is judged from its first trace on,
    with all that came before it. One whose R had committed by then is not judged. Cheap.

**The re-add window: a named sweep assertion, the "wrong if" of Q26.** A replica is
(range, node) and `ServerId` stays the node (Q26), so a range collected from a node and
later added back to it is one identity with a new incarnation. D-042's rule is
inequality, so "a success from the dead store delayed past the rebuilt store's first
answer would set `matched` from the dead store until the next answer resets it again: a
window one message delay long" (DECISIONS.md:2059-2062). On a re-add the dead store is
the collected replica. The design is wrong if a sweep ever uses that window:

- *Events.* `RangeRemoved { cause: collected }` and `RangeCreated` per node; each
  leader's `RaftLeader`, `RaftConfig` and `RaftChangeAccepted`; `RaftMatchStarted`; and
  `RaftProgressReset` to recognise the shape; in record order.
- *State.* Per (range, node), the incarnation of every replica of that range on that node
  that was collected, from each `RangeRemoved`'s `incarnation`. Per leader of a range, a
  server in a term, the nodes it has re-admitted to the range since their latest
  collection from it: a leader of X re-admits `n` at its `RaftChangeAccepted` of X whose
  `voters` include `n`, or at its `RaftLeader` of X while its configuration in force,
  check 3's latest `RaftConfig` of that server, includes `n`, either traced after `n`'s
  latest `RangeRemoved { cause: collected }` of X. Those are the two places a leader
  makes fresh progress for `n` with no incarnation recorded (core.rs:1602-1624,
  1937-1954); the first answer it then takes for `n` is only recorded
  (core.rs:1747-1768), and a success from it sets `matched` whatever store sent it
  (core.rs:2606-2612).
- *Violation.* A `RaftMatchStarted { range: X, follower: n, incarnation }` from a leader
  of X, in the term in which it re-admitted `n`, whose incarnation is one of (X, n)'s
  collected incarnations: a leader's `matched` for the re-added replica was set from an
  answer stamped with the collected replica's incarnation. And a `RangeCreated` of X on
  `n` whose `incarnation` is one of them: no leader could tell the re-added replica's
  answers from its collected predecessor's.

The window opens at a leader's own re-admission of `n`, not at anything `n` traces: a
delayed success from the collected replica can reach the leader after it has made fresh
progress for `n` and before its first message has reached `n`, and a placeholder of X is
also made on `n` by any stale leader's message, with no re-add at all (§5). A fresh
incarnation (Q26) is drawn at the replica's creation from the node's generator, as a
re-seed draws a store incarnation today, and is at least 2 (node.rs:1902; store.rs:131).
It is never drawn from a named stream derived anew at each creation of a replica of the
same (range, node), as §4's `n{id}/r{range}/protocol` would be: `SimEnv` derives a named
stream from the seed and the name alone (crates/ananke-env/src/sim/state.rs:166-172), so
a replica re-added to the node would draw its collected predecessor's number, and the
leader, which compares incarnations for inequality only (D-042), would never reset.

It is asserted on every seed of the sharded sweep. No seed of the first ten thousand has a
leader of X that has re-admitted `n` trace, in that term, a `RaftMatchStarted` or a
`RaftProgressReset` for `n` carrying a collected incarnation of (X, n) (D-253). That is the
shape in which an answer of the collected replica reached a leader after the re-add, taken
as a first record or as a change. The sweep asserts that no seed has it, so the first one
that does is seen, and it is pinned whether or not the re-add window fails on it.
`sim/collection.rs` builds the shape on purpose.
A stale rejection taken as a first record is traced by neither event, and the re-added
replica's next answer then shows only as a `RaftProgressReset` to its own incarnation;
that form of the shape is not recognised.
A failure is not a bound to widen: it is the case for which D-042 names the step to
take, a total order on incarnations or a per-follower set of retired ones
(DECISIONS.md:2062-2064). The success that it names ends no catch-up round of the returned
replica. Its match lies below the no-op of the change that took `n` back, and a round ends
only on an answer that is itself at or past that no-op (D-196).
The assertion has no variant of its own in §10; the stage that
adds it names the variant its incremental checker's equivalence test runs against (§11,
raft item 12). It covers what a leader believes of the returned replica. The state that
the replica returns with is check 23's, and D-211 says why such a replica is safe (Q26).
Cheap, exact.

The checks about time run where RAFT.md §2's do: on uniformly scheduled seeds (D-016),
and only for a range whose replicas that are neither refused nor quarantined form a
majority at the end of the run (RAFT.md:370-377), now asked per range rather than per
cluster (sim/raft.rs:967-986). After the last fault heals, a client write to every key
completes within ten maximum election timeouts; today the check takes one minimum over
every write (sim/raft.rs:990-998), which a wedged range beside a live one would pass, so
it is asked per key. Each range also has to complete its first write within that time of
the heal (D-076). Where the clients ask for it late, and the range answers until then,
the time runs from the asking (D-235).
While only servers with a slow clock can win the range, the time counts by the fastest of their
clocks, and the run goes on for it. Where nobody can win it, true time counts. But a right half that
lacks nothing but a replica waits for a node to apply the split, so there the time counts by the
servers that can win the range it was split from (D-268).
After the last heal, meta names every key's current descriptor
within a bound, which asks nothing of a right half §5's second exception has left with
no possible majority (PROPOSED D-113 §6, #220; a voter quarantined under D-130's rule counted
as unable to vote there beside a placeholder, D-142, and so a voter of the third or the fourth
exception on a quarantined P, D-214 and D-211); a move the rebalancer began is traced
done or abandoned within a bound: the operator's patience and ten maximum election
timeouts. It runs from the last fault that came or went at a voter, at `d` or at the
operator, and only while the operator is in contact with a majority of the voters, each
of them up and able to vote, and with `d` where `d` may lead them. A replica in
quarantine, on a refused store or removed by its node is not able to vote. Nor is a voter
that holds no replica yet, with a placeholder or without one, and this bound alone asks
that of a voter (#220, D-239). An operator that begins a move of a range has said how its
last one there ended (D-234). Where a crash took a rebalancer in office, nobody says so: such a
move is over once the last configuration of its change is committed on a server that has it, or
once the change has come to nothing, and a later office of that node is asked nothing about it
(D-283). A replica that stands still at a merge
(§6) is brought to the merge by an install within 4 s, unless its node crashes or deletes it.
That is the ten maximum election timeouts in which a range has a leader again, and as many for
the snapshot, which is what one install may hold a core. A server that its range has left out
gets no snapshot: the descriptor does not name it, and no change that is open takes it in.
Its node deletes the replica (§7, step 5) within 22 s, ten timeouts for a leader and ten
questions. Either bound runs from the replica's first `RangeMergeStalled` since its node's
start, or from the last fault that came or went at its server or at a voter, or from when
the range left the server out or took it in again, if that is later. It runs only while the
server and a majority of the voters, each of them up and able to vote, are all in contact
with one another. A voter that is cut off from all of these, both ways, leads nobody and
counts as gone. One that is cut off from some of them alone may be the leader that the
others follow, so the time stands still. A voter that stands still itself counts as able,
so a range that has no leader for that reason is named. The timer check asks this bound
too, since it excuses such a replica from its election (D-276); a
subsumed range is merged or unfrozen within a bound, asked
of each freeze by itself and counted from the later of its first record and the last heal
(each bound measured on the correct system before it is asserted, Q39). While a range is
frozen no time counts for a write to its keys, which is owed two seconds after the thaw
(D-280).

In the balance scenario, the balance check judges in windows (D-242). One follows the add
and one the removal. A window opens one bound after the later of its change and the end of
the last fault, since one crash alone hands the leaders of its node to the others. It ends
at the next change and at the next fault. A fault here is one that the trace also ends: a
crash with its restart, a pause, a partition, a link that is blocked or limited, frames that
are held. The bound is set from the worst gap measured on the correct system plus margin
(Q30). As a window opens and after every event in it, every node's replica count and leader
count, separately, are within 10 % of their means, both edges included, asked in whole
numbers: 9 × total ≤ 10 × count × nodes ≤ 11 × total. The means are over the nodes that are
registered, are not removed and have an engine that no re-seed built, since every replica on
a re-seeded engine is quarantined and is to leave it. Where rebuilt stores vote again such a node counts
once each of its replicas was told so (D-316). A removed node has neither replica nor
leader. The scenario asserts that each window opened, since a trace without one passes. A run in
which faults come all the time has a stretch without one after each of the two changes, once the
cluster is at rest, and holds the fold against a second reading of its whole trace (D-283).

The fold: the nodes, the bootstrap nodes from the scenario, since they trace no `NodeAdded`,
and any other from its first `NodeAdded` to its first `NodeRemoved`, since every replica of
range 0 traces each; the nodes that lost their store, from `RaftRefused` and `RaftReseeded`;
each node's replicas, from its `RangeCreated`, its `RangeRemoved` and the ranges that its
`RangesRestated` names, since a crash can cut the record of a deletion; each node's leader
count, from the `RaftLeader` of the highest term of every range, counted against the leader's
node until its crash or its refusal, or its next `RaftTerm` in another role, `RaftRecovered`
or `RangeRemoved` of that range.

In `sim/move.rs`'s shape (a), the hold check: a client write to X invoked after the
stayer's `NodeCrashed` and before the hold ends completes before the hold ends. It reads
`NodeCrashed`, the hold's `LinkLimited` and the heal that ends it, and `ClientInvoke` and
`ClientReturn` for X's keys; the hold's length is measured on the correct system before
it is asserted (Q39), and the correct system must pass
it on every seed.

The timer check and pre-vote's property are per (range, server): a reset is a delivered
AppendEntries or chunk of the range's own term, decoded from its batched frame
(sim/raft.rs:1251-1394), or the replica's `RangeCreated`, and pre-vote's term is the
range's (sim/raft.rs:1148-1198). Today the timer check skips only leaders and re-seeded
servers (sim/raft.rs:1372-1375), and only the raft sweep runs it (sim/raft.rs:1034), not
the membership scenario, which is the one with servers outside a configuration. The
sharded sweep has such replicas by design, so the check also skips, per (range, server):
one that its configuration in force leaves out and that knows that entry to be committed
(D-213); a placeholder, from its `RangeReplicaCreated` to its `RangeCreated`; one
stalled at a merge (§6), from its `RangeMergeStalled` to the restatement of the install
that brings its applied index to the merge's or past it, or to a crash of its node, after
which it applies its log up to `m − 1` and stalls anew (a second record of one stall
begins nothing, and the frozen right range gets no such skip; D-256); one whose node holds
its core for a live install, from its `RaftSnapshotHeld` to its restatement at the switch
or to its `RaftSnapshotReleased`, where a hold longer than ten maximum election timeouts
is a gap itself, however it ends (D-091, D-134, D-237); one whose node holds its core to
delete it, from its `RangeCollectionHeld` to its `RangeRemoved` or, where nothing was
deleted, to its `RangeCollectionReleased`, where its clock goes on without that time, if
the node ends the hold within three minimum election timeouts of its clock from the
deletion's turn (D-166), and within ten maximum ones in all. The turn is where the node
last ended an install of another range in the hold, or a take of one that it had begun
before the hold (D-247); and one after its `RangeRemoved`. A longer hold excuses nothing,
nor does one that a crash cuts, and a second one before the replica campaigned, voted or
heard its leader takes the excuse of the first back. A hold to delete a replica that
neither record ends is a gap itself too, once it has lasted longer than the bound from its
turn, or than an install's in all (D-166, D-247). A removed replica that waits ten maximum
election timeouts before asking for a newer descriptor (§7) is the first of these. While
it does not know of the commit it stands for election as well, and an answer to that is no
message from a leader. The membership scenario on the node, whose servers delete the
replicas of the ranges they left, is asked the check too (D-166). Pre-vote's property
takes, for a range created on the isolated node during the isolation, the term of its
`RangeCreated` as the term the isolation began with. Where the node's placeholder had
promised a later term before the isolation, the replica may end it in that term instead
(D-251).

Decision time and durability time (D-047) divide as in RAFT.md §2. Checks 7 to 16, 18,
19, 21, 23 and 24 are about what was durable and read durability time or record order:
every event they fold is traced once its apply batch is durable. Check 20 folds
`RaftVote`, traced once the vote is durable, as today. Check 17, check 22's
`RaftChangeAccepted`, check 25's `FrameUnrouted` and the rebalancer's `RebalanceMove`
are traced as they happen, so their two times are equal, and so is `NodeRound` as its
round ends. `RaftMatchStarted` is traced by the leader's step that raised `matched`, as
`RaftProgressReset` is, and the re-add window assertion reads record order. The timer
check and pre-vote's property read decision time, as today.

The pair rule holds for each: a variant in §10 fails each check, the balance, move,
subsume and hold bounds included, and the correct system passes every seed; the re-add
window assertion's variant is named by its stage, as said above. Every check is a
function of the trace alone, so a failing seed replays in the studio with the check's
own events on screen.

## 9. The linearizability checker across split, merge and rebalance

SPEC's first exit criterion is "Linearizability holds across split/merge/rebalance under
faults" (SPEC §4). The checker is `sim/lin.rs` as RAFT.md §4 describes it and as
built: a Wing-Gong search with Lowe's partitioning and memoisation, per key. What
sharding changes is how the history is closed, and nothing about how it is searched.

**History.** Each client operation is `(client, invoke_t, return_t, Op, Result)` over
`Put`, `Get`, `Delete` and `Cas` (trace.rs:742-770), paired by `(client, seq)`
(sim/lin.rs:70-92). A `RangeMismatch` is followed inside the client, like `NotLeader`
(sim/raft.rs:3022-3034), and is never a return; an operation sent to three ranges
returns once. A write resent after a replica's `RangeMismatch` goes under a fresh `seq`
(Q10, §3), and one resent after a refusal from a node with no replica of the range keeps
its `seq`, on that range only (D-195); the history pairs a resend with the original either
way: each `ClientSend` names the `seq` of its operation's `ClientInvoke` as `invoked`, so
the proposals made under every `seq` of one operation close that one operation, which
returns once. A replica's refusal of a late duplicate cannot lead to a second effect under
a fresh `seq`, but for a proposer that has lost its record: §3's three rules keep the
client from it (D-249, issue #327). A late copy of a send can still apply the operation twice
under the same `seq`, at a server that leads the range by then and has no record of the
operation: a replica that answered the send `NotLeader`, a node that had no replica when
it answered, or the replica that proposed the operation and has lost its record. The
client can be what sends the operation on, where that last one no longer leads, or its
node has lost the range, or a late `NotLeader` reaches the client (issue #21; §3, Q10,
D-195). The history holds that operation once, so it shows the second effect only where
another operation on the key met it, or where the operation is a `Cas` that was given its
second proposal's answer, a failure that nothing else on the key explains. The trace
closes pending operations as today, by their entries' fate, with two changes. Today
`RaftProposed` records `(index, term)` and `RaftApply` records the first apply of `(index,
entry_term)` on any server (sim/lin.rs:93-109), so with several groups in one trace an
operation proposed at `(5, 2)` in one range would be closed by the first apply of `(5, 2)`
in any range. The closure is keyed by `(range, index, term)`. And today an applied entry
took effect (sim/lin.rs:8-11); with the apply check of §3 an entry can apply as nothing.
Only an apply whose effect is `applied` closes an operation, and `applied` is any client
command executed within its span, whatever it wrote, so a `Cas` whose compare failed still
closes its operation with the boolean the model must match (RAFT.md §4). An abandoned
operation with a proposal applied to that effect returns at the earliest such apply's
durability time (D-047), with a result the model may choose; one whose every proposal
applied with another effect did not take effect and leaves the history, as one never
proposed does (sim/lin.rs:113-131); one with a proposal never applied stays pending. The
list of an operation's proposals is already a list (sim/lin.rs:68, 100-103), which a
resend to a second range after a definite `RangeMismatch` needs; it is keyed by the
operation's `invoked` sequence number, and a `RaftProposed` under a resend's `seq` joins
the list of the operation that `seq`'s `ClientSend` names.

**Partitioning, and why moving boundaries do not move it.** The KV model is a product of
independent registers, so a history is linearizable iff each key's sub-history is
(sim/lin.rs:15-17, 212-238). Which range served an operation is not part of the
operation: a key's register before a split, served by P, and after it, served by R, is
one register, and its operations are linearized together. So a split, a merge or a move
changes no partition, and the checker needs no knowledge of spans or generations. A
history partitioned by range instead would be wrong: it would check P's and R's halves
of one key's life as two registers, and a write to P lost at the split would be
invisible to both. What the boundaries do touch is confined to three places: the closure
above; multi-key reads; and meta lookups.

*Multi-key reads.* Phase 3's API has none: there is no scan in Phase 3 (Q35). A scan
across a boundary is stitched from reads of two groups at two read indices, and nothing
in Phase 3 gives those two a common instant: a key of the first can change after its read
and a key of the second before its read, and RAFT.md §4's scan check — a single time `t`
in the scan's window at which every key's value matches its timeline — would report
that. Without transactions (D-006) a cross-range scan cannot be promised linearizable,
so `Scan` stays out of Phase 3 and SPEC's distributed scans with Phase 5
(SPEC §6), and Q1's correction removes `Scan` and its check from RAFT.md §4 with
a pointer to SPEC §6 (Q35).

*Meta lookups.* A lookup is a read of range 0 or range 1. Lookups stay out of the
history (Q36): a stale lookup is harmless by §3's design, and check 16 and the meta
convergence bound of §8 are what hold the meta range to account.

**Search.** Unchanged: operations sorted by invocation, state as (the set linearized,
the register's value), depth-first with a memo, pending operations candidates at every
step (sim/lin.rs:297-352), a budget of 2 000 000 states per key whose exhaustion is
reported apart from a violation and must never be reached by the correct system
(sim/lin.rs:159, 173-189). What grows the search is concurrency and pending operations
on one key, not the number of ranges. Splits need several keys per range, and conflicts
need few keys per client; today's workload has two keys (sim/raft.rs:104), which one
split leaves at one per range. The sharded workload's keys, clients and split points
are the sweep's to choose within Q39's budget, with seed shares sized so premerge stays
near fifteen minutes (Q39).

**What is asserted.** Every key linearizable, for the correct system on every seed,
across the splits, merges and moves each scenario makes under its faults. Checks 7 to 26
are the earlier and cheaper catch of every variant in §10; linearizability is the
property SPEC names, so each variant whose named scenario can make it serve or write a
key wrongly — `TrustStaleDescriptor`, `ApplyIgnoresSpan`, `ServeAfterSubsume`,
`MergeBeforeRightApplied`, `SplitNotAtomicWithDescriptor` — is also asserted caught here
on some seed where its consequence reaches a client, so the checker is shown to see what
the folds see. Two variants that serve wrongly in principle are not on the list, because
no scenario of §10 lets the consequence reach a client: `SnapshotOverlapsReplica`, whose
harm needs a lagging P that replays entries below `s`, while `sim/split.rs` keeps the
follower away until P has compacted past `s`; and `MergeDivergentReplicas`, which keeps
step 3's own-node check, so a node with L and no R stalls and is re-seeded with the
merged range's data.

No rebalance variant is on the list either, and the reason is the design's: a move
changes voters, not data. `RemoveBeforeCaughtUp` and `JointBeforeCaughtUp` leave a
range with too few voters that hold its log, which stops commits and loses nothing
committed. `GcBeforeRemovalCommitted` reaches a client only through what the emptied
replica had acknowledged: it is re-seeded (§5) from a checkpoint of before an entry that
committed on its word, and helps elect a leader without that entry. It gives no second
vote, since its node keeps the term and the vote (§7, D-211). No scenario of §10 builds
that sequence. So the first exit criterion's "rebalance" rests on the correct system
passing this check on every seed across the moves it makes under faults, and the move
variants' catches rest on checks 3, 13, 14, 15, 21 and 23, the hold check and the move
bound. A shape that carries `GcBeforeRemovalCommitted` to a client through a re-install is
filed as issue #47 rather than built (Q39).

## 10. Buggy variants shipped from day one

Each is a variant on the layer whose rule it breaks, and each breaks one rule with a
reference. Variants are a set whose empty set is the correct system, and a set turns off
exactly its members' fixes (D-045). Phase 3's live in a variant set of the range
layer's own, in `ananke-shard`, carried beside `ananke-raft`'s `Variants`, which the range
layer's rules do not enter. That set was a `u32` with sixteen bits used when this was
planned, and is a `u64` since D-215. Phase 2 variants re-asserted on the new node keep
their bits (Q37). The correct
system must pass every seed. Each variant must be caught by the named check on some
seeds. None of the rates below is measured, so no tier is claimed yet: a variant whose
situation a directed scenario builds on every seed is asserted caught on every seed at
every tier, as `sim/quorum.rs`'s are (D-049; RAFT.md:667-670), and each such scenario
asserts per seed that it built the situation; a variant a sweep arm reaches, or a
directed shape reaches only on some seeds, is asserted at the tier its measured rate
supports, and the arm's firing is asserted at every tier (D-041, D-043, D-044;
RAFT.md:662-666).

Every Phase 2 variant is re-asserted on the node of §4, with its per-core persist order
and batched frames (Q41), to the standard its Phase 2 test asserts and no stronger, at
the tier each uses today (Q39), on the same arm or directed scenario run with several
ranges per node: the sweep variants on the
raft sweep's arms; `RefusedCountsForQuorum` and `RefusedNeverCounts` on a sharded
`sim/quorum.rs`, since the random sweep reaches their situation once in a thousand seeds
(RAFT.md:667-670); `SharedSnapshotDir` at the nightly tier only (RAFT.md:665-666);
`IgnoreIncarnation` as an injection-and-reach assertion, since it is caught on 0 of
10 000 seeds (RAFT.md:697); and the pair `{IgnoreIncarnation, SharedSnapshotDir}` on its
pinned seed (RAFT.md:658-661). `SendBeforePersist` against the round of §4 matters
most: a send that follows a core's persist leaves when that persist resolves, and the
variant sends it first (Q41). A variant the sweep does not catch is a hole in the sweep,
not a variant to delete.

The scenarios and arms the table names. Directed scenarios take the fault subsets they
need, every bound and hold is measured on the correct system before it is asserted, and
seed shares are sized so premerge stays near fifteen minutes (Q39):

- `sim/shard.rs`, the sharded sweep: five nodes, three of them bootstrap nodes, ranges
  made by splits its driver draws, merges and moves drawn by the same driver, several
  clients over several keys per range, and Phase 2's network and disk faults. Its driver
  draws from a stream `shard`, and each arm from a stream of its own, which D-031
  requires of every new arm (DECISIONS.md:1380-1383):
  - `Fault::MetaReorder` (stream `meta-reorder`): at a split of a range led on node `a`,
    a one-way block from `a` to the meta range's leader's node
    (crates/ananke-env/src/sim/mod.rs:437-444) for a fixed hold, measured on the correct
  system before it is asserted (Q39); during the hold
    the arm transfers the left half's leadership to a replica on a third node `c`
    (`TimeoutNow`, D-028) and the driver splits the left half again through `c`, whose
    updates reach meta by an unblocked link. `a` keeps resending the first update until
    it is acknowledged (§1), so it arrives after the second whenever the second split's
    update applies within the hold. The block also stalls every range `a` leads with a
    follower on that node, which is why it is held for a bound. Its test asserts at
    every tier that the arm fired and prints on how many seeds meta applied the second
    split's update before the first's;
  - the workload itself, as the Figure 8 driver's burst is (D-031): a split drawn while
    a burst of right-half writes is pending on the parent's leader; a split drawn while a
    burst of right-half gets waits on the parent's leader's read-index round; a split
    drawn while one client's cache still names the parent and another client writes the
    right half through R; a move drawn onto a range just after a split of it, before its
    log is compacted, so the incoming learner replays `s`; a `Change` sent by the driver
    to a range it is merging; and a crash of a range's leader while a move's learner is
    catching up, which abandons the change (D-032).
- `sim/split.rs`, directed, four nodes, nodes 1 to 3 the bootstrap nodes, in three
  halves, (i) and (ii) with P on nodes 1 to 3:
  (i) *overlap*: a follower `x` of P cut off from before a split until both halves have
  compacted past `s`, P's left half written larger than one snapshot chunk and R's right
  half smaller, then healed under a frame-length limit toward `x` that lies between the
  two (`Sim::limit_frames`, crates/ananke-env/src/sim/mod.rs:446-457, D-049). Chunks
  travel in frames of their own (§4), so the limit separates the streams; the scenario
  asserts per seed that a chunk of R's stream reached `x` while a chunk of P's was
  dropped as oversized.
  (ii) *vote*: the same cut-off `x`; at the heal the node leading R is crashed and `x`'s
  links to the third node healed, its links to the crashed node staying cut, and the
  crashed node restarting after ten maximum election timeouts. Until then R's remaining
  replica can win only with `x`'s vote, and `x`'s R is
  a placeholder throughout: `x`'s P reaches past `s` only by P's post-split snapshot,
  which creates no R, and R has no leader to stream R's. The scenario asserts per seed
  that a pre-vote or vote request of R reached `x` before `x`'s `RangeCreated` of R.
  (iii) *crash*: `Fault::CrashSplitting` (stream `split-crash`). P is first moved onto
  nodes 2 to 4, and the victim is node 4's replica: node 4 holds no replica of range 0
  or 1, so the split's meta update writes nothing there; no other range takes writes;
  and the driver's writes to P stop a heartbeat interval before it proposes the split,
  so `s − 1` is applied on node 4 well before `s` arrives. Node 4's append of `s` is
  synced before `s` commits, and a commit persists nothing (core.rs:1278-1298), so after
  node 4's `RaftCommit` reaching `s` its engine syncs nothing but the apply of `s` and a
  vote of its placeholder of R, which another node may ask for before node 4 has R. The vote
  says `RangePromised` at the instant of its sync, and the arm passes that sync over (D-251).
  The arm learns `s` from the `RaftProposed` of the driver's split request and crashes node 4
  at its first other `WalSynced` after that `RaftCommit`, stepping in 250 µs slices as the
  adoption watch does (sim/raft.rs:3850-3862), then restarts it. A
  `RaftApply` is traced only after the whole apply has returned (node.rs:1200-1223), so
  in `SplitNotAtomicWithDescriptor` it follows both batches and cannot aim the crash; the
  first `WalSynced` is the first batch in the variant and the only one in the correct
  system. Once the victim is back it is given P's lead, and a client with the route from
  before the split sends it a write to a right-half key, which a node whose P still covers
  the right span takes. Then it is given R's lead too, if it came back with R: nodes 2
  and 3 hold R in any case, and would serve it for a node 4 that lost it. A client with
  the new routes reads that key, and writes and reads both halves (D-179). Its test
  asserts on every seed that the arm fired at that sync. Whether the variant's second
  batch is on the disk is the disk's draw (100 µs to 2 ms): it was missing on 990 of
  1,000 seeds (D-181).

  *A placeholder's vote* (`sim/split/placeholder.rs`, D-251), on (ii)'s nodes and with its
  cut-off follower `x`, which holds a placeholder of R. Four runs, every seed of each.
  *One store lost, another node behind* (#220): R's leader loses its store as `x` comes
  back, and all three nodes run from then on. The one that has R leads it with `x`'s vote,
  and a client's write is answered; under `PlaceholderNeverVotes` R has no leader for the
  eight seconds that the run goes on. *The same with a long R*, whose snapshot streams for
  a second at least: the office in which the stream ends that gives R its second replica has
  had it for a second at least, and R answers within six offices. Under `RefusedNeverCounts` (D-049) it costs R offices,
  and with `StreamOfOneOffice` beside it R gets none and answers nothing. *One copy on a slow
  disk* (D-270): each file operation of the one node with R takes 5, 10 or 20 ms, so most offices
  are over before R's snapshot is open, and R answers all the same, over many of them. *Two candidates
  in one term*: `x` votes for one, which takes office and is cut off, and the other comes
  back to `x` alone and stands in the same term. In between `x` starts again, or it
  applies the split and has a replica of R. `x` gives no second vote in that term. Under
  `PlaceholderVoteNotDurable` at the restart, and under `ReplicaForgetsPromise` at the
  split, two servers lead R in one term, and check 1 says so.
- `sim/merge.rs`, directed, every seed, four nodes, two adjacent ranges L and R, both on
  nodes 1 to 3 as every range has three replicas (Q32), and a merge, in six shapes:
  (a) a move takes R's replica from node 3 to node 4 and the merge is proposed, which the
  correct coordinator refuses; a second move brings it back to node 3, leaving R's
  generation two above L's, and the merge is proposed again, which the correct system
  completes;
  (b) one replica of R cut off from before `Subsume` commits until the first of `Merge`
  applied elsewhere or a fixed hold longer than the coordinator's wait bound (Q24), and
  then L's leadership transferred to that node (D-028); the correct run is asserted to
  trace `RangeMergeAborted` and a later `RangeUnfrozen`;
  (c) R's leader on node 2 and L's on node 1; once `m` commits, a one-way block from
  node 1 to node 2, so node 2 neither learns the commit nor applies `m` while R's leader
  there still has its lease, which node 3 renews no more once it has applied `m`; a
  client whose cache names R reads the right span through node 2 from `f` on, while
  another client writes it through L; the scenario asserts per seed that a request
  naming R reached node 2 while its R was subsumed and a write through L had returned;
  (d) the coordinator, L's leader, on node 1 and R's leader on node 2; from before
  `Subsume` commits node 3 is cut off from node 2, so node 3's replica of R stays below
  `f` and the coordinator's wait cannot end, while R commits through node 1 and L
  through both. One heartbeat interval before the wait's bound ends, that cut heals and
  node 1 is cut off from node 3. The coordinator gives up and appends `MergeAbort`. Once
  node 2 has the abort in its log its link to node 1 is blocked one way, so the abort cannot
  commit there. The coordinator hears from neither other replica of L then and still leads,
  since check quorum ends an office only at a window with no majority heard
  ([RAFT.md:375–378][raft-step-down]). (With that link blocked from the heal on, the abort
  never left node 1's log on 17 of 1 000 seeds, so the next leader did not have it and
  completed the merge.) R, led from node 2,
  still commits through node 3, which catches up past `f`. Node 2 holds the abort in its
  log, so once check quorum ends node 1's office node 2 is elected L's leader with
  node 3's vote and commits the abort. After a hold every cut heals. The scenario
  asserts per seed that node 1 appended `MergeAbort` while it led L and that no abort
  of the attempt took effect before its office ended;
  (e) a new leader of L with an unapplied `Merge` in its log, which proves the rule on
  when a coordinator may propose (§6, D-208). It is one schedule in three runs. Node 1's
  wait is set to three ticks, below a minimum election timeout, so that its requests still
  go to R's leader when it is over (with no answer they turn to the next server a heartbeat
  later), and every other node's is the ordinary one (D-191), so that a leader of L that
  hears from no other replica still leads when its wait passes the bound
  ([RAFT.md:375–378][raft-step-down]): R's leader on node 2 and the coordinator on node 3.
  Once the coordinator's wait has ended, node 3's
  link to node 2 is blocked one way, and the coordinator appends `Merge` at `m` on nodes 1
  and 3 and crashes before node 1 learns that `m` committed. It restarts at once, with its
  links to node 1 cut both ways and its block toward node 2 still in place, so nobody hears
  it. Node 1, whose log holds `m` where node 2's does not, is the only node that can be
  elected L's leader, and is, with node 2's vote; at once node 2's link to node 1 is blocked
  one way, the other cuts heal, and the network keeps on its way whatever node 3 sends to
  node 1. So node 1's no-op cannot commit and `m` stays unapplied on it. Node 1's wait hears
  from no replica
  of R but its own and passes its bound. It has applied no entry of its own term, so on
  the correct system it appends neither `Merge` nor `MergeAbort`. With the rule lifted, by
  a test instrument, it appends `MergeAbort` at `i > m`. R, led from node 2 with node 3,
  still commits. After a hold, and in the third run once R is free, what node 3 has sent
  arrives, all at once. (With a cut that healed then, a heartbeat and its answer would still
  have to go, and node 1's check of the quorum ended its office first on 2 seeds of 100 in
  the third run.) Node 2's block
  toward node 1 heals only once node 1 has applied `m`: `m` was committed, so every later
  leader of L holds it and commits it, and node 1's replica of R, cut off from R's leader
  since node 1 took office, is still subsumed at `f` when node 1 applies it, so node 1's
  own check passes. `i`, where there is one, applies as nothing or is truncated. Every run
  asserts per seed that node 1 took office with `m` unapplied. The three runs:
  *the correct system*: node 1's wait passes its bound while it leads, and it appends
  neither `Merge` nor `MergeAbort` before it has applied an entry of its own term. `m`
  applies as a merge, and no `RangeUnfrozen` of the attempt is traced;
  *with the rule lifted*: node 1 appends `MergeAbort` above `m`, on every seed, and the
  assertion on the rule fails there, which is what this run is for. The checks at apply
  hold all the same: `m` applies as a merge, no abort of the attempt takes effect, and no
  `RangeUnfrozen` of it is traced;
  *with the rule lifted, under `UnfreezeBeforeAbortCommitted`*: check 12 trips on every
  seed at a `RangeUnfrozen` of the attempt on node 2 or 3 while node 1 leads L (D-191).
  R's leader cannot answer node 1, so the variant takes `f` from its own node's replica of
  R. What node 3 has sent to node 1 arrives only after that unfreeze there;
  (f) a new leader of L finds an attempt it did not begin: the coordinator, L's leader,
  on node 1 and R's leader on node 2; from before `Subsume` commits node 3 is cut off
  from node 2, so node 3's replica of R stays below `f` and the coordinator can propose
  neither `Merge` nor, before its wait's bound, `MergeAbort`. At node 2's
  `RangeSubsumed`, node 1 is crashed and the cut heals; node 1 restarts after a hold. A
  new leader of L is elected from nodes 2 and 3 with L `Merging` and no entry of the
  attempt after `MergeBegin` in L's log. The scenario asserts per seed that a new leader
  of L took office with L `Merging`.
- `sim/merge/{across,moved,resplit,outside}.rs` (D-272), directed, every seed: node 3 is
  away while L takes R in, and comes back once L's leader has cut its log past `m`. In four
  shapes: it holds R frozen, and L's snapshot feeds it; it had left L and R before and has
  old replicas of both, and stays outside or is taken in again; it holds R frozen and L
  was split again, at the old boundary or below it, so that on half the seeds the new
  range's snapshot comes first; or it holds R frozen and L gave its place to node 4
  meanwhile, so that its L has to go before its R may. Each run asserts per seed the cause
  of R's `RangeRemoved`.
  Where node 3 belongs to the merged range, it leads it and answers a read in each half
  with what was written meanwhile. Where it stays outside, it answers nobody.
  `EndedRangeStandsInTheWay` leaves R there in every one of them.
- `sim/move.rs`, directed, every seed: range X, its log compacted, on nodes 1, 2 and 3,
  moved from 3 to 4, in three shapes: (a) the moment node 3 leaves the configuration in
  force on X's leader, a stayer crashes and a frame-length limit toward node 4 holds
  snapshot chunks, over a hold; the scenario asserts per seed that the limit and the crash
  were in place, and in `JointBeforeCaughtUp`'s run that node 4's chunks were dropped while
  X's appends to node 4 were delivered; (b) node 3 leads X and is cut off when it has
  `C_new` on its disk and nobody else does, so that an entry of a later leader's commits in
  that place. The cut lasts half a second longer than the ten timeouts after which node 3
  asks whether it is out (§7, step 5), and the run goes on for as long after it. The
  scenario asserts per seed that the cut was whole, that the entry was replaced and never
  committed, that node 3 asked in the cut, and that the correct node 3 deleted its replica
  once, after the heal and after some replica had applied a descriptor that leaves it out;
  (c) the move
  completed, once with node 3 cut off through it, so that only a descriptor of a higher
  generation proves that it is out, and once with node 3 connected, so that the one it
  applied itself does (§7, step 5). No range on node 3 takes writes around its collection,
  so no later sync of its engine makes an unsynced deletion durable.
  `Fault::CrashCollecting` (stream `collect-crash`) crashes node 3 within five milliseconds
  of its `RangeRemoved { cause: collected }` and restarts it, asserted per seed to have
  fired. The correct run asserts too that the record is at the instant of its switch, that
  the switch deleted X's Raft state and X's span and nothing else, and that node 3 restates
  the mark of X and no X. The catch is asserted on some seeds, since what the crash keeps of
  an unsynced write is the disk's draw. And the replayed split (D-228): X's leader takes a
  checkpoint, X splits, and the left half moves from node 3 to node 4 at once. Node 4
  installs the checkpoint from before the split, with a key of the right half in it, and
  applies the split, at whose index it is no voter yet. The correct node deletes the right
  half's keys and makes no replica of it. And the move begun again (D-234): X's leader
  crashes while it feeds node 4, before a joint entry of X is in any log. The seed picks the
  part of the feeding, before the first chunk of the snapshot, between the first and the
  install, or after the install, and stream `move-retried` the instant in it. The scenario
  asserts per seed that the leader had accepted the change, that nobody had the joint entry
  and that node 4 had come as far as the part says. The operator traces the move `begun` and
  `abandoned`, begins it again as soon as node 4 holds no replica of X, and it is `done`.
- `sim/collection.rs`, directed, every seed, on four nodes: what a range's leader answers a
  collector while the range changes (D-166), and how a range comes back to a node that left
  it (D-211): from a checkpoint of before the removal, which a leader that adds the node
  back streams or the wire has kept; after a restart or a lost store, and after a second
  removal; out of a split that the log brings again; and in a term that the group has not
  reached. Two of its shapes crash a node inside the switch that deletes its right half,
  where the disk can keep the deletion and the trace has no record of it (D-167). In
  `collection-in-the-way` a node's old replica lies over the span of a new range's: the
  node asks at its first refusal, deletes the old one on the answer and has the new one
  within 1 s, or within 2 s where the first answer is lost. Where the new range needs the
  node for its majority, that is 1.3 s and 2.5 s (D-255).
- `sim/takes.rs`, directed, every seed, on four nodes: one of the three that start leads twelve
  ranges, each with a client that writes all the time, and all twelve get a voter on node 4 at
  once. No node crashes and no link fails. That node is without an apply for at most 120 ms, and no
  client waits longer than 200 ms (§4, Q14; D-278).
- `sim/balance.rs`: a thousand ranges made by driver splits (Q18) on ten nodes, an
  eleventh added and a non-bootstrap node removed, under Phase 2's network faults with
  every crash restarted, at most four moves across the cluster and one per range at
  once, at a tier chosen by measured cost within D-040's budget (Q30). It records
  without payloads or polls, raises its record cap, and runs the balance check of §8,
  checks 7 to 26, linearizability and the re-add window assertion (D-208), but not the
  timer check (Q39). Three tests run it (D-284). Nothing is in the way of the splits. One test
  ends ten quiet seconds after the thousand ranges have come to rest. In the two others a node
  joins then and one goes, with faults in one of them and without in the other. In D-283's run
  118 ranges stand on five nodes, two of them empty at first, a sixth joins and is filled, and
  one is taken out. Faults come in each of these three phases until its replicas are in place,
  for 90 s at the most, and its trace is a lean one. The other shapes have sixty ranges on three
  nodes. In D-257's shapes their leaders alone are spread out. In D-265's two empty nodes join
  and replicas move too, with nothing in the way, or while a leader, a destination or the
  rebalancer's node goes away. In D-277's an operator takes one of those two out again, with
  nothing in the way, while a leader crashes, or while the rebalancer changes its node, or one
  first node loses its store, or two do, or one does while the other node is taken out.
  Each of these keeps a whole trace. A lean one (D-264) keeps a summary in the place of each payload,
  so the timer check can be asked of it.

| Variant | The rule it breaks | What catches it | Needs |
|---|---|---|---|
| `SplitNotAtomicWithDescriptor` | §5: a split's apply writes P's applied index, both descriptors and R's Raft state in one batch; the variant writes the applied index in P's usual batch and the descriptors and R's state in a second batch after it | check 7 at the restart after a crash between the two: the node restates P at an applied index past `s` with P's old span; check 8 at the same restart: the node holds no R; and, where that node's P leads then and takes a right-half write from a client with the old route, check 9 at its apply of the write, outside the span that the split left P, check 4 at the same entry, which P's other replicas refuse, and linearizability: R's readers never see the write (D-181) | `sim/split.rs` (iii), `Fault::CrashSplitting` |
| `ApplyIgnoresSpan` | §3: the apply check is where a split takes effect for proposals in flight, and what makes a `RangeMismatch` at apply definite; the variant applies a command whatever its key | check 9 at the first applied write outside the span; check 10 when R has written the key first: a write by P at R's generation; linearizability: a write P acknowledged that R's readers never see | the sharded sweep's split under a pending right-half burst |
| `ReadCheckAtReceiptOnly` | §3: a read is checked against the descriptor at the applied index it is served at; the variant checks it at receipt only, so a split applied between receipt and serving goes unseen | check 9 at the first `RaftRead` whose `applied` lies at or past the split, for a right-half key | the sharded sweep's split under a pending burst of right-half gets |
| `TrustStaleDescriptor` | §3: a server checks a key against its own descriptor at receipt and at serving; the variant takes the range a request names as proof that the key is in it and checks neither, keeping the apply check. This is the owner's "client that trusts a stale descriptor", placed where trust can do harm: a client's cache is advisory by design and a stale one costs a round trip unless a server honours it (Q38) | check 9 at the first read served for a key outside the serving range's span; linearizability: a read through P after a split returns what R's writes have replaced | the sharded sweep's workload: a split while one client's cache still names the parent and another client writes the right half through R |
| `ClientIgnoresMismatch` | §3: a client merges the descriptors a `RangeMismatch` carries into its cache before it sends again; the variant resends to the range and generation it had (Q38) | check 17 at the first resend; the liveness bound of §8 on uniform seeds | any split with load: the sharded sweep |
| `SnapshotOverlapsReplica` | §5: a snapshot installs on a node only where it overlaps no other initialised replica; the variant installs every one | check 8 at the install's `RangeCreated { cause: snapshot }` | `sim/split.rs` (i) |
| `UninitialisedReplicaVotes` | §5: a placeholder votes where its engine has never held the range, and keeps its vote (Q22); the variant grants every request, with nothing durable | check 20 at the first grant | `sim/split.rs` (ii) |
| `PlaceholderAcknowledges` | §5: a placeholder acknowledges no append (Q22); the variant answers an AppendEntries at its `next` as matched, with nothing in any log | commit by majority, check 3: a commit counted node 4, which traced no `RaftAppend` of the entry; and check 13 at the joint entry: node 4's log never reached the target of the round that its answer ended | `sim/move.rs` (a) |
| `SplitCreatesRightOnNonVoter` | §5: R's state is written only on a voter of P's configuration at `s`, and a learner gets a range delete; the variant writes R on every replica that applies `s` | check 8's clause that a node that is not a voter of P's configuration at `s` traces no `RangeCreated { cause: split }` of R | `sim/move.rs`, the replayed split (D-228); the sharded sweep's move just after a split |
| `IdBlockResumed` | §5 and Q17: a node adopts only a block of range ids granted to its current run, so no id is taken twice; the variant's node adopts, at its start, the block its lease record names, whatever run it was granted to, and takes ids from that block's first | check 18 at the first apply of a split whose `right` a `RangeCreated` or `RangeSplit` named before it, or whose `right` lies in a block of another run of the node that led it (D-137) | the sharded sweep's crash and restart of a node that has taken an id from its block, followed by a split led from that node |
| `MergeDivergentReplicas` | SPEC §4 and §6: identical replica sets. The variant drops every voter-set check — the coordinator's, `MergeBegin`'s and `Subsume`'s `voters` re-checks, and `Merge`'s check that L's configuration has R's voters — and keeps adjacency, the states, the wait for every replica of R and each node's own check | check 11 at the first `RangeMerged` anywhere, on a node that holds both: L's configuration at `m − 1` and R's at `f` differ. Not linearizability: each node's own check stalls a replica of L with no R and re-seeds it with the merged range's data | `sim/merge.rs` (a) |
| `MergeBeforeRightApplied` | §6: the coordinator waits for every replica of R to apply `Subsume`, and `Merge`'s apply checks its own node's; the variant keeps every voter-set check, waits for a majority and checks nothing on the node | check 11: `right_applied` below `f`; linearizability: that node's L lacks writes R committed below `f` and serves reads without them once it leads | `sim/merge.rs` (b) |
| `MergeTakesLeftGeneration` | §1 and §6: a merged range's generation is max(g_L', g_R) + 1; the variant gives it g_L' + 1 | check 18 at the merge's apply; check 10 at the merged range's first write to a right-span key R wrote at a higher generation; meta's convergence bound, since meta keeps R's record over the merged one | `sim/merge.rs` (a) |
| `ServeAfterSubsume` | §6: a subsumed range serves nothing and applies nothing from `f`; the variant's R keeps serving reads and applying writes | check 9 at the first read or write on a subsumed descriptor; linearizability: a read through R returns a value L has overwritten | `sim/merge.rs` (c) |
| `UnfreezeBeforeAbortCommitted` | §6: `Unfreeze` is proposed only once the abort has taken effect on the proposer's node, or its record has been read; the variant proposes `Unfreeze` in the round it appends `MergeAbort` | in `sim/merge.rs` (d), check 12's first clause, at the unfreeze's apply, before any abort of the attempt took effect; in (e)'s third run, where the merge wins, the same clause at an unfreeze on node 2 or 3 while node 1 leads L. Check 12's second clause at node 1's apply of `m` is measured there, and asserted only if it holds on every seed (D-191); so is what follows on the seeds where both R, unfrozen on nodes 2 and 3, and the merged L then take writes to the right span: check 10 and linearizability. Check 19 sees (e) only if R traces a value after the merge, since R's unfreeze is traced before the merge that drops R from its fold | `sim/merge.rs` (d) and (e) |
| `MergeNotResumed` | §6: a new leader of L that finds an attempt asks R and completes or aborts; the variant's new leader does nothing | the bound of §8 on a subsumed range being merged or unfrozen: no entry of the attempt follows `MergeBegin` in L's log, so no ask of R's leader finds an abort record in L, and nothing ends the freeze | `sim/merge.rs` (f); `sim/shard.rs`, by the bound on a freeze (D-280) |
| `ChangeWhileFrozen` | §6: a node refuses `Change` for a range that is merging or subsumed, and a leader accepts none before it has applied its term's first entry; the variant accepts one on such a range, whenever its core takes one; the core refuses one before that first entry, and only a variant of the core lifts that, `ChangeBeforeFirstApply` (RAFT.md §5, D-285) | check 22's first clause at the acceptance | `sim/merge/changed.rs`, for L and for R; `sim/shard.rs`, whose operator sends a `Change` to a range that merges or is frozen (D-280) |
| `RemoveBeforeCaughtUp` | §7 and D-029: a move is one change whose joint entry waits for the incoming replica's catch-up; the variant's rebalancer removes the outgoing replica and then adds the incoming one | check 15 at the removal's configuration; the hold check of §8: the correct move commits through the other stayer and the caught-up node 4, and the variant, on nodes 1 and 2 with one crashed, commits nothing until the crashed one restarts | `sim/move.rs` (a) |
| `JointBeforeCaughtUp` | D-029, RAFT.md §1: learners first, the joint entry once a round to each is shorter than a minimum election timeout; the variant proposes the joint entry at once | check 13; the hold check of §8: node 4 holds nothing when the stayer crashes and its snapshot is held, so the range commits nothing where the correct move's node 4 already holds the log | `sim/move.rs` (a) |
| `GcBeforeRemovalCommitted` | §7 and D-033: a removed replica is collected only once a descriptor that excludes it is applied, one at a higher generation than its own or its own (D-166), since until then it can be the server that has to finish the change (D-213), and a truncation reverting `C_new` makes it a voter again; the variant collects when the replica has made `C_new` durable | check 14 at the removal, and check 23's second clause, since what the node keeps is no answer's | `sim/move.rs` (b) |
| `RemovalNotDurable` | §7, step 5: a collection's deletion is durable before it is traced; the variant writes a tombstone for each key of the same two spans in one batch, does not sync it, and traces the removal | check 21 at the restart: the node restates the collected replica | `sim/move.rs` (c), `Fault::CrashCollecting` |
| `CollectionAnswersNamedAsker` | §7, step 5 (D-166): a leader refuses the question of a node that its configuration in force or its change in flight names; the variant answers it from its descriptor, which can still leave out a node that is being added | check 14 at the answer | `sim/collection.rs` |
| `LeaseAnswersACollector` | §7, step 5 (D-211): a leader answers a collector only once a round sent at or after the question has a majority; the variant answers by its lease | check 23 at the first removal that rests on such an answer; leader completeness where the leader's clock stood still | `sim/collection.rs`, and the core's directed schedules in `sim/returning.rs` |
| `ReturnsBelowRemoval` | §5 (D-211): a node makes no replica of a range it has left from a state of before its removal; the variant's install and split do not ask the mark | check 23 at the replica's `RangeCreated`; leader completeness where the returned replica and a voter that never heard of the removal are cut off together | `sim/collection.rs`, and the core's schedules in `sim/returning.rs` |
| `ReturnsInTheStreamsTerm` | §5 (D-211): the replica that comes back starts in the mark's term with its vote, or in a later term; the variant's starts in the stream's term with no vote | check 23 at the replica's first term, where the one before it had stood in a later one | `sim/collection.rs` |
| `OpenSplitsUnnamed` | §5 (D-262): a snapshot of P, and the answer by which a node deletes its replica of P, name the splits that are still open; the variant names none, so a node loses an `s` that it has in its log and has not applied | check 26 at the install or the deletion. Where the only node with R loses its store after that, nobody leads R again and no read of it is answered, which no other check of a trace names | `sim/split/first_copy.rs` |
| `StreamOfOneOffice` | §4 (D-270): a snapshot stream is not known by its leader's term, and outlives the office that opened it; the variant ends it with that office, on both ends, as built before | no check. Where one node has the only copy of R and a slow disk, few offices last until the first chunk is acknowledged: at 20 ms a file operation R answers within 35 s on 18 of 1,000 seeds, and on every seed without the variant (`a_range_with_one_copy_on_a_slow_disk_seldom_came_back_where_a_stream_was_of_one_office`) |
| `MoveNeverRetried` | §7: a rebalancer that finds the old voters after a bound traces the move abandoned and may begin it again; the variant keeps waiting on a change a leadership change abandoned (D-032), counted in flight, and traces nothing | the bound of §8 on a move being traced done or abandoned | `sim/move.rs`, a move begun again, whose leader crashes while it feeds the learner; the sharded sweep's leader crash during a learner's catch-up |
| `RebalancerIgnoresLeaders` | SPEC §4: the rebalancer balances range count and leader count; the variant balances replicas only | the balance check of §8: leaders gathered where splits put them (Q21) stay there | `sim/balance.rs` |
| `MetaOverwritesByArrival` | §1: the meta range keeps, per key, the descriptor of the highest generation; the variant stores each update as it arrives | check 16 at the first key whose named generation falls; the meta convergence bound of §8 when the regressed record names a range that no longer exists | `Fault::MetaReorder` |
| `MergesByHand` | none: it is a switch and no fault, and none of the twenty-eight. A node with it carries no attempt of a merge on (§6): it makes no coordinator, and the leader of a frozen range does not ask what became of the attempt. The run brings each entry itself, so that it can hold a range frozen for as long as it wants (D-261) | nothing: every check holds under it. A test of `sim/merge.rs` says that no other run uses it | `sim/merge.rs` |
| `MergeWithoutTheFence` | §3 (D-267), and none of the twenty-eight: a range refuses a write from before its last merge, when it is received and when it applies; the variant asks neither time | check 9's clause on the fence, and check 5: a write from before the merge takes effect a second time, and the value that another client overwrote comes back | `sim/merge/late.rs`, for a request refused at its receipt, and for one refused at its apply whose leader has lost the record; the host's tests of the fence; `once/model.rs`, which finds the second effect with neither look |
| `RefusedEntryKeepsRecord` | §3 (D-267), and none of the twenty-eight: an entry that was refused for now leaves the record of proposals; the variant keeps it, as the server did before | nothing: the client's next try meets silence, and the write ends as pending | the host's tests of the fence, and `once/model.rs` |
| `EndedRangeStandsInTheWay` | §6, §7 (D-272), and none of the twenty-eight: the descriptor of the range that has a range's first key now, at a higher generation, proves to a node that the range was merged away; to the variant's nodes nothing does. An old replica of such a range refuses every snapshot over its keys, and no collector lets it go | nothing: a server that is not fed breaks no check of a trace. The runs wait for the end of that replica, and it does not come | `sim/merge/unfed.rs`: a server that was away across the merge, before a second split or since before the merge, or that lost its place behind it |

`ReplicaInTheWayWaits` (D-255) is an instrument outside this count. A node that refuses a
new replica for an old one in its way asks nothing for it, and the old one waits its ten
timeouts, as before D-255.

`OpenSplitsUnnamed` (D-262) is another one. A node keeps no record of its open splits, and no
snapshot and no answer names one, as before D-262 (§5).

`JoinWithoutTheMerge` (D-276) is a third. A leader counts a server that joins once its log has
caught up, and never asks whether it is past the last merge (§7, step 2). The server becomes a
voter that stands still, and check 13 names it.

Beside the table, as a test instrument: `RebalancerIgnoresTheCap` (D-265). §7 has at most four
moves in flight across the cluster and two per node. For the variant nothing in flight counts, so
every round fills every slot. The check of the cap in `sim/balance.rs` names the first moment at
which one rebalancer has a fifth move under way.

Two more take a node that all replicas are to leave for any other node (D-277). For
`RebalancerIgnoresDrains` it is one that an operator is taking out (Q8): the node still gets
replicas after the command, and `Grown::emptied` in `sim/balance/grown.rs` names the first such
move. For `RebalancerIgnoresQuarantine` it is one whose store was lost and built anew (Q33): replicas
are evened out while some that may not vote wait, and `Grown::replaced` names the first move that
goes before one of those.

`AttemptTakenUpAtOnce` (D-281) is an instrument for a merge. A leader takes an attempt up in its
first tick, before it knows whether the attempt is over (§6). R is then frozen for an attempt that
has ended by an abort. No check of a trace names it, since no write is lost. The runs of
`sim/merge/behind.rs` count the requests that go out after the abort.

`MetaRecordsOutliveInstall` (D-282) is one for the records of the meta range that a node keeps (§1).
The `apply` task goes on with them although an install has replaced the state that they were of, so
the replica answers the next `MetaUpdate` from older records than the others do. A directed run of
`crates/ananke-shard/src/server/switch_tests.rs` names it. `MetaReadAtEachApply` is no fault: the
task reads the records for each update, the walks of the engine enter every table, and no install
asks for a round of merges, as before D-282.

Two more spoil what a leader tells the rebalancer of its range (D-269), and three pinned runs of
`sim/balance.rs` fail with them. `LeaderNamesNoGeneration`: no answer says at which generation a
replica is, so the rebalancer goes by meta where that is behind. `ChangeOverAtItsCommit`: a leader
calls a change of voters over before it has applied it.

The checks about time in §8 are bounds, not properties: chosen so the correct system
never trips them over ten thousand seeds, as RAFT.md §5 chooses its own. A bound the
correct system trips is a model error to fix, not a bound to widen (D-030, D-039;
SPEC §3). Every bound this document names is measured on the correct system
before it is asserted (Q39).

## 11. What the layers below must provide

Each item is something the design above needs and the tree does not have, with where the
tree stands. A node has one engine (Q2).

**Storage (`ananke-storage`).**

1. *Ranges' Raft state in one engine.* The Raft keys are fixed names under tenant 0 —
   `hard`, `applied`, `reseeded`, `incarnation`, the log by index, `config`, `snapshot`
   (store.rs:65-127) — so two groups in one engine collide on every key. §1's layout
   gives each range a table under tenant 0, `0 / <range: u64 BE> / <purpose> / name`,
   puts root and meta in system tenant 1 and moves user data from tenant 1
   (apply.rs:23-24) to tenant 2 (Q5). This is the Raft crate's layout on the engine's
   opaque keys: the engine has no notion of tenant: no source file of `ananke-storage`
   mentions one, and the encoding is built by the Raft crate (store.rs:76-83). The layout
   breaks 0.3.0's on-disk format, so the format version is bumped and a store in the old
   format is refused at open with an error naming both versions (Q5). The format versions
   the tree has are the engine's, 2 in the manifest and 2 in a table's footer
   (manifest.rs:30-31; sst.rs:46-47); the store's `RAFT-STORE` marker carries none
   (store.rs:393-398), and nothing records which key layout a store was written in.
2. *A bounded, ordered seek.* `scan` returns every key of a span as one `Vec`, with no
   limit, no reverse and no "first key at or after `k`" (engine.rs:1051-1074);
   `RaftStore::open` already loads a whole log that way (store.rs:683-698). A meta
   lookup, the first record whose end key is above `k` (§1), and a split key chosen from
   a range's keys (Q18) need one.
3. *A range delete.* Deleting a merged range's Raft state, a collected replica's span, or
   the right span on a node outside the right half's configuration (§5) is one tombstone
   per key in a `WriteBatch` today (engine.rs:285-329, 976-995), each
   kept until it reaches the bottom level or no older write lies below it
   (compaction.rs:10-15).
4. *A checkpoint of a span.* `Engine::checkpoint` copies every table in service and the
   memtables at one version (engine.rs:1138-1226) and takes no key range. A range's
   snapshot needs the span's user keys and that range's Raft keys at one version.
5. *An install of a span into a live engine.* The only install today replaces the whole
   store directory at the server's next start, before the engine opens
   (snapshot.rs:305-449), and putting tables into a live engine is crate-private
   (`manifest_edit`, `install`, engine.rs:1434-1479). A range's install must remove the
   span's keys and add its tables in one manifest switch while the node's other ranges
   keep running, with the new tables' sequence numbers above the live engine's. An
   install today ends the server's run-loop incarnation and reopens the engine
   (node.rs:1029-1036, 496-512), which in a shared node would restart every range on it;
   the store incarnation of D-042 is kept (node.rs:1022-1025). **Phase 3's entry
   criterion (Q2):** the crash test of this live install — a span's keys removed and its
   tables added in one manifest switch, sequence numbers above the live engine's — is
   written and green before any split code. One engine per node is wrong if that install
   cannot be made crash-safe.
6. *A checkpoint that does not stall every range.* A checkpoint holds the turnstile, so
   no flush or compaction runs meanwhile (engine.rs:1150; D-024, DECISIONS.md:736-737).
   With one engine per node one range's take stalls every range's flushes, and with one
   `apply` task per node (Q14) every range's applies, which wait behind a take (D-036).
7. *An approximate size of a span*, for the size-triggered splits that wait for it
   (Q18); the rebalancer reads counts, not sizes (Q31). Tables carry their key bounds
   and sizes (manifest.rs:40-58); nothing sums them over a span.
8. *Loss attributed below the engine, or not.* A dropped table, a fallback, a head gap
   or a stopped log refuses the whole store (store.rs:644-650) and quiesces the whole
   engine (engine.rs:1127-1136; D-022, D-044). With one engine per node, one lost table
   refuses every replica on the node. Whether a loss can be attributed to the ranges
   whose keys the lost table covered — its `first_key` and `last_key` are all the engine
   records of it (manifest.rs:54-57) — is not used in Phase 3: the node is refused whole
   (Q15). Its marker says lost (D-044) and its engine is quiesced, so no range's re-seed
   can install into that engine. The node re-seeds into a fresh engine in a new
   directory beside the refused one, which stays marked lost and quiesced, so D-041's
   rule that a directory that held a store never opens fresh holds; the fresh engine is
   opened at once. Ranges 0 and 1 are made in it, each with a durable refused mark before
   it serves (Q15). Every other range comes back through a placeholder (§5), by a snapshot
   that brings its descriptor, installed live (item 5) with the same mark in its batch, and
   never by its log alone. A later start on that directory makes no user range from
   configuration either (D-225). None of these exists today: not the new directory beside a
   refused one, not the live install, not the mark. Since D-212 the new directory is marked
   whole once the marks of ranges 0 and 1 are durable. A start looks at the newest directory
   alone, and opens one that a re-seed built only if it is marked so. Otherwise the node is
   refused again and re-seeds into the next one, whatever is left beside it.
   Issue #45 records when whole-node refusal is to be
   revisited: if losses in a shared engine turn out to be mostly attributable table
   drops. §6's stalled replica is not a refusal and needs none of this.

**Raft (`ananke-raft`) and the range layer (`ananke-shard`).** Q40 divides them:
`ananke-shard` holds §4's node (tasks, round, batch frames, inbox), descriptors, split
and merge, the meta state machine, the rebalancer, the range client, checks 7 to 26 and
the range variants; `ananke-raft` keeps the core, the codec, the store, parameterised by
a key prefix, snapshots, refusal and adoption, checks 1 to 4 over a generic group key,
and its Phase 2 variants, and never names a descriptor or a span.

1. *A range on every frame and every client message.* A frame is `kind | from | term |
   fields` (message.rs:1-8, 381-385); a request is `client | seq | command` and a reply
   `Outcome` or `NotLeader` (client.rs:39-59). The batch frame of §4 and a studio
   decoder that yields several messages per frame (`studio`, message.rs:659) are new.
2. *A node that runs many groups.* `run` is one group: one socket, one core, one ticker
   ([node.rs:689–697][single-group-socket], [876–890][single-group-core], [1032–1044][single-group-ticker]). §4's node steps many cores on one ticker and keeps each
   core's order of outputs as `execute` keeps one core's today, awaiting each persist
   before the outputs that follow it ([node.rs:2447–2559][single-group-outputs];
   RAFT.md §3, D-026): it flushes before the round's sync the sends RAFT.md
   §3 lets leave early, submits the round's persists together for one group-commit sync,
   executes every output that follows a persisting core's `Persist` — sends, `Apply`,
   `ReadReady` and `ReadDropped`, snapshot actions and trace events — only when that
   core's own persist resolves, holds that core's messages and ticks until then, and
   leaves snapshot chunks in frames of their own (Q41).
3. *Commands for ranges.* `Command` is `Put`, `Delete`, `Cas`, `Get`, `Transfer`,
   `Change` (apply.rs:35-77); §5 to §7 add `Split`, `MergeBegin`, `Subsume`, `Merge`,
   `MergeAbort`, `Unfreeze`, an operator's `RequestMerge`, `MetaUpdate`, `AddNode`,
   `RemoveNode`, a refill of a node's block of range ids carrying the node and its run
   nonce, whose apply traces `RangeIdsLeased` (§5, Q17), and the lookups `Descriptor`,
   `Applied`, `MergeStatus` (§6, D-208) and `Summary`, which are reads.
4. *Descriptors in apply.* `apply_command` writes the command and the applied index in
   one batch and checks no key against anything (apply.rs:244-274). §3's apply check,
   the `effect` it traces, and §5's and §6's batches go there.
5. *`RangeMismatch`* beside `NotLeader` (client.rs:50-59), and §3's checks at receipt
   and at a read's serving (node.rs:838-887, 2131-2150).
6. *A group started from a floor with no checkpoint.* `Raft::restore_compacted` takes a
   snapshot index, term and configuration (core.rs:867-942); a stream to a follower that
   finds no complete checkpoint at the recorded index asks for a take
   (node.rs:1759-1766). Both exist; a split-born range relies on them together.
7. *Placeholders and collection.* A server not in any configuration sits quiet only if
   its process runs (node.rs:130-135); nothing creates a replica for a range a node does
   not host on first contact, and nothing removes one (D-029: removed servers "are never
   told to shut down", DECISIONS.md:1157-1159).
8. *A completion signal for changes, and a guard on accepting them.* `Change` is answered
   `Done` on accept and completion is visible only as configuration entries
   (node.rs:848-856, 902-915; D-029). The rebalancer reads descriptors instead (§7),
   which item 4 provides. A leader accepts a change today whenever its core has none in
   flight (DECISIONS.md:1099-1104); §6 adds that it accepts none from the moment it
   proposes `MergeBegin`, none before it has applied its own term's first entry, and
   none for a range that is merging or subsumed, and check 22 needs the acceptance traced
   as `RaftChangeAccepted`.
9. *The learner round in the trace.* `note_learner_round` marks a learner caught up
   (core.rs:2002-2026) and traces nothing; check 13 needs `RaftLearnerRound`.
10. *A seed per range.* A core's generator is seeded from the node's protocol stream at
    its incarnation's start (node.rs:566, core.rs:932); §4 and Q13.
11. *An inbox for many ranges.* One inbox bounded by message count, dropping the oldest
    heartbeat of any sender first (node.rs:1952-1999), 128 in the sweep
    (sim/raft.rs:2859), against §4's 200 and 2 000 arrivals a tick (Q14). Its admission
    scans the queue on every arriving message: `count` is a linear filter and
    `remove_first` a linear search, called up to twice (node.rs:1968-1990;
    `queue.rs:103-110`), so a tick costs arrivals × capacity. The node's inbox is one per
    node, bounded in bytes, with admission in constant or logarithmic time (Q14), which
    needs a kept size and an index of heartbeats by sender and range.
12. *The checker keyed by range.* `invariants::Checker` keys every map by server, term
    or index (invariants.rs:253-282) and takes `1..=servers` as the first configuration
    (invariants.rs:289-295); §8's checks 1 to 4 need a group key and `RangeCreated`, and
    checks 7 to 26 and the re-add window assertion are new, each under the incremental
    checker's equivalence test with a variant that trips it (sim/tests/raft.rs:2105-2189).
    The assertion needs `RaftMatchStarted` from the core and `incarnation` on
    `RangeRemoved` and `RangeCreated` (§8); today the core traces a changed incarnation
    only when it resets progress, and a first record not at all (core.rs:1747-1768).
13. *Follower compaction.* Only a leader compacts (core.rs:1830-1833), and a follower's
    log shrinks only by truncation or an install (core.rs:1693; store.rs:686-690), so
    with two thirds of a node's replicas followers, their logs grow without bound under
    writes (§4). A follower must compact to its own applied checkpoint, or to one its
    leader names, so that a node's replicas have bounded logs.
14. *Snapshot files and receivers per range.* The staging directory is one per engine
    directory (`install`, snapshot.rs:92-94), a version directory is named by index and
    take alone (`snap-<index>-<take>`, snapshot.rs:112-114), and one `Assembler` per
    snapshot task holds one stream, abandoning it for a chunk of another identity
    (snapshot.rs:859-864, 906-915; node.rs:1430, 1835). `sweep_versions` deletes every
    unpinned version directory the store's single snapshot record does not name
    (snapshot.rs:193-228). With one engine per node, two ranges' takes at one index
    collide, one range's sweep deletes other ranges' checkpoints, and §4's re-seeds
    toward one node restart each other. Staging, versions and the sweep need keying by
    range; the receiver needs one assembly per (range, sender), under a cap (Q14); a
    stream is known by its take as well, since two takes of a range at one index can cut
    their tables at different keys (D-226), and not by its leader's term, since a stream
    outlives the office that opened it: one node can hold the only copy of a range, and on a
    slow disk few offices of its last until the first chunk is acknowledged (D-270); and §5's
    `Overlaps` answer is new.
15. *A read served at one version.* The core traces `RaftRead` when it confirms a read
    (core.rs:1175, 1202), holding neither the key, which stays in the server's `reads`,
    nor the applied index the read is served at; the server then serves from the
    engine's latest state (node.rs:2131-2150). §3's read check and check 9 need the
    value, the descriptor and the applied index read at one engine version
    (`Engine::snapshot`, `get_at`, engine.rs:1015, 1040), and the serving event traced
    by the server with that version's applied index.
16. *A client for ranges.* The client (client.rs) and the sweep's client loop
    (sim/raft.rs:2931, 3015-3042) route to a server by leader hints and rotation alone.
    §3's cache, its merge by generation, the lookups through range 0 and range 1, the
    following of `RangeMismatch` and the `ClientSend` and `ClientMismatch` events are
    new in both; item 5 is the server's side only.
17. *Replicas that answer as refused without being refused.* §5's placeholder and §6's
    stalled replica answer AppendEntries with a rejection hinting index 1, an echo of
    zero and incarnation 0 (RAFT.md:507-511), grant nothing and take a snapshot; today
    only a server in re-seed mode does, and it holds no store. The merge's entries
    carry their attempt (§6), and a `MergeAbort` that takes effect writes an abort record
    under L's keys.

**Env (`ananke-env`) and the simulator.**

1. *The trace events of §8.* A `range` on every `Raft*` event about a replica, `effect`
   and `key` on `RaftApply`, `RaftRead` moved to the server with `key` and `applied`,
   and the new events, each with its
   export line in `convert` (trace.rs:368-652; moirae.rs:277-988). Every pinned trace
   hash moves once, deliberately, with the reason in the commit (CONTRIBUTING.md, "Every
   state transition emits a trace event").
2. *A stream per node and range*, `n{id}/r{range}/protocol` (Q13, D-017), decided before
   the stage that first pins Phase 3 seeds.
   A node's streams are derived by `node_stream` as `n{id}/{label}`
   (crates/ananke-env/src/sim/state.rs:166-172) and made once, when the node is added
   (crates/ananke-env/src/sim/mod.rs:303-305). Protocol code reaches randomness only
   through `Environment::rng` and `sched_rng` (crates/ananke-env/src/env.rs:28-35), so a
   labelled stream per range needs a new method on the trait, implemented by `SimEnv` as
   a derived stream and by `RealEnv` from OS entropy, not a change to the simulator
   alone.
3. *A bounded queue per destination in `SimEnv`.* D-015 says each destination has one
   (DECISIONS.md:261-263); `RealEnv` has it (crates/ananke-env/src/real/net.rs:30, 133,
   208), `SimEnv` delivers into an unbounded per-socket queue
   (crates/ananke-env/src/sim/net.rs:271-275). With many ranges sharing one socket the
   sweep would not see the drops `RealEnv` takes. `SimEnv` gains a bounded, drop-oldest
   queue per (sending socket, destination) as a simulator model: a drop is traced as
   `MessageDropped` with the queue-full reason that already exists
   (`DropReason::QueueFull`, crates/ananke-env/src/trace.rs:881-883); the capacity is a
   `SimConfig` setting defaulting to `RealEnv`'s 1 024 (`SEND_QUEUE_LEN`,
   crates/ananke-env/src/real/net.rs:30); and the queue fills against a modelled
   per-link drain rate. It lands before batching puts many ranges on one socket, and
   moves every pinned hash once, in one commit, with the pinned seeds re-audited (Q16).
4. *A trace a large run can hold.* Every frame is recorded with its payload
   (crates/ananke-env/src/sim/net.rs:150-158) and every poll as a record; the export
   writes one line per poll unless built `without_polls` (moirae.rs:97-106). §4's 270 MB
   of payload per run at 1 000 ranges needs a record that carries, per contained
   message, what the checks read — range, kind, term, and for an AppendEntries or a chunk
   whether it resets a timer — in place of the frame's bytes, and a cap other than
   400 000 (sim/raft.rs:136). `sim/balance.rs` records without payloads or polls and
   raises its record cap, and runs the balance check, checks 7 to 26 and linearizability,
   which fold events, but not the timer check (Q39). Dropping payloads outright elsewhere
   is not open: the timer replay and other sweep checks decode `MessageSent` payloads
   with `Frame::decode` (sim/raft.rs:1264-1299, 1846-1853, 2237-2246, 2470-2482,
   3623-3655), and each would have to change. Built (D-264): a lean trace keeps, of each
   message, also its sender, the number of the sender's store and whether it answers an
   earlier term, and the bytes of a frame with the final chunk of a snapshot. So the timer
   check can be asked of it. The run with a thousand ranges has caps of its own, on records
   and on bytes (D-284).
5. *A run-length hint that counts work*, not nodes
   (crates/ananke-env/src/sim/mod.rs:155-164; D-016).
6. *Nodes added to and removed from a running simulation.* `Sim::add_node` exists
   (crates/ananke-env/src/sim/mod.rs:263-277) and `Sim::crash` kills every task of a
   node (crates/ananke-env/src/sim/mod.rs:490); a node removed for good is a crash with
   no restart. Server addresses in the sweep are `10.0.0.<id>` with the id as a `u8`
   (sim/raft.rs:144-148), which bounds a scenario at 255 nodes.
7. *Scenarios in the determinism test.* `sim/tests/parallel.rs` hashes a seed alone
   against the same seed among its neighbours for echo, the WAL, the engine and the raft
   sweep (sim/tests/parallel.rs:6-39), not for the membership or quorum scenarios; every
   Phase 3 scenario belongs there.
8. *Leader-relative faults per range.* `leader_now` returns the server of the latest
   `RaftLeader` of any group (sim/raft.rs:2878), and every leader-relative arm reads it;
   an arm aimed at a range must choose the range from its own stream.
9. *The history's closure keyed by range and by effect.* `sim/lin.rs` closes a pending
   operation by the first `RaftApply` of its `(index, entry_term)` on any server, and
   takes every applied entry as having taken effect (sim/lin.rs:8-11, 93-109). §9 needs
   the closure keyed by `(range, index, term)` and closing only on effect `applied`, and
   an operation's proposals gathered across the fresh sequence numbers of its resends by
   `ClientSend`'s `invoked` (Q10).
10. *The new scenarios' arms.* `Fault::CrashSplitting`, `Fault::MetaReorder` and
    `Fault::CrashCollecting` (§10) are new, each on its own stream (D-031), with
    `sim/shard.rs`, `sim/split.rs`, `sim/merge.rs`, `sim/move.rs`, `sim/balance.rs` and
    `sim/scale.rs`.

## 12. Stages

_Approved by the owner on 2026-09-15 as drafted, with two additions: the ten-thousand-seed
nightly in every stage's exit, and Stage A's v0.3.0-store decision and test._

This section replaces §12's earlier order of work. It is proposed, not approved: SHARD.md's
decisions in §13 are approved, these stages are not, and no implementation code lands
until the owner approves them. A section number below, §1 to §13, is this document's,
and a question number, Q1 to Q42, is the answer §13 records; RAFT.md's and SPEC's
sections are named as theirs.

Five stages, A to E, in the shape RAFT.md §6 set for Phase 2 and D-025 to D-031 ran it:
each stage lands with its sweep or directed scenarios, the variants they must catch and
the gate, writes its DECISIONS.md entries as it lands, and stops for review. The stages
are ordered by dependency: each builds only on the stages before it. Stage A, which
knows no range, is the smallest, and C, D and E each add one mechanism to the one before.
Stage B is larger than C and comes before it, because C to E all run on B's node; the
owner asked for smallest first, and dependency overrides it there. The plan keeps the four ordering
rules the approval sets: the live install's crash test before any split code (Q2),
`SimEnv`'s bounded queue before batching (Q16), `sim/membership.rs` past the snapshot
threshold before `sim/move.rs` (Q34, issue #46), and the stream per node and range before
the stage that first pins Phase 3 seeds (Q13).

**What every stage's exit asks.** These hold for every stage and are not repeated below.

- CI is green on every merged head (CONTRIBUTING.md and D-152, as recorded in D-149).
- The correct system passes every seed of every sweep and directed scenario the stage
  runs, at the gate's 20, CI's 100 and the premerge's 1 000 before the stage's merge is
  asked, and at the nightly's 10 000 (D-040, DECISIONS.md:1735-1739) before a later stage
  relies on a bound the stage asserts, since a bound is chosen so that the correct system
  never trips it over ten thousand seeds (§10). Two scenarios are excepted by name.
  `sim/balance.rs` has its tiers set by its measured cost (Q30), stated under Stage E.
  `sim/scale.rs`, Stage E's run of the node with many ranges that do not move, has two
  forms (D-208): the one with a hundred ranges runs at every tier, on a tenth of its seeds
  and on twenty at the least, a share that its measured cost sets, and the one with a
  thousand on counts set by its measured cost, which in CI is never none.
- Before a stage is tagged, the nightly at ten thousand seeds runs on the stage's branch
  and is green: every sweep and directed scenario the stage runs, the correct system on
  every seed and every variant to its standard, `sim/balance.rs` and the
  larger form of `sim/scale.rs` at the counts that their measured cost sets. This is the
  owner's addition of 2026-09-15, and it applies to every
  stage whether or not a later stage relies on the stage's bounds: Phase 2's
  thousand-seed tier was green on trees where ten thousand then found the adoption and
  stream bugs of seeds 6325 and 5909 (docs/devlog/02-phase-2.md; D-041, D-043), so a
  thousand seeds is not the evidence a stage closes on.
- Every bound and hold is measured on the correct system before it is asserted (Q39). A
  bound the correct system trips is a model error to fix, not a bound to widen (D-030,
  D-039; §10).
- `scripts/premerge.sh` stays near fifteen minutes (Q39), the quarter of an hour D-040 set
  (DECISIONS.md:1735-1738). The stage records its measured premerge beside the last one
  measured, 374.64 s on 1ef6d7e (PROPOSED D-052, DECISIONS.md:4033-4035; Stage D's is
  in D-258 and Stage E's in D-289), and sizes its
  new scenarios' seed shares to stay there, as the adoption storm's share was cut when it
  took the premerge from about thirteen minutes to forty (DECISIONS.md:1896-1913).
- A pinned trace hash moves only in the commit that moves it, with the reason in that
  commit, and every pinned seed whose schedule moves is re-audited to assert its mechanism
  or, with the reason, the situation's absence (CONTRIBUTING.md). Each stage lists below
  the commits that move pinned hashes or schedules.
- Every new scenario joins `sim/tests/parallel.rs`'s determinism test (§11, env 7).
- Every new fold runs under the incremental checker's equivalence test with a variant
  that trips it (§11, raft 12; sim/tests/raft.rs:2685-2713). A fold built before the
  variant that trips it runs under the test from its own stage, over the correct system
  and that stage's variants, and is asserted against its tripping variant in the stage
  that builds that variant. Each stage names the variant for each of its folds; a fold
  that no variant trips is a question to the owner, not a test left without one.
- From Stage B on, every Phase 2 variant keeps, on the node, the standard its Phase 2
  test asserts (§10; Stage B lists them).
- A variant of §10 is asserted to §10's standard, marked below as *every seed* or *rate*.
  *Every seed*: a directed scenario builds the variant's situation on every seed and
  asserts per seed that it did, and the variant is caught on every seed at every tier.
  *Rate*: a sweep arm, or a directed shape that reaches the situation only on some seeds;
  the arm's firing is asserted at every tier, and the catch at the tier its measured rate
  supports. Each test prints its rate (§10; D-041, D-043, D-044, D-049).
- A design question a stage must settle is listed under its **Questions proposed before
  code**: proposed as a DECISIONS.md entry at the stage's start and approved before the
  code that depends on it (CONTRIBUTING.md). None is settled inside the stage's code and
  recorded after it.

### Stage A — The engine and the simulator made ready for ranges

**Builds.** Nothing that knows a range, in this order:

1. Q1's correction of RAFT.md where it describes what the code lacks: `Scan` and its
   check removed from RAFT.md §4 with a pointer to SPEC §6 (Q35), `VoteBeforePersist`
   and `ApplyNotAtomicWithIndex` in RAFT.md §5, the frame's field order `kind | from |
   term` and `src/read.rs` in RAFT.md §3, each with a forward pointer as D-048 did (Q1).
   The entry the forward pointers name lands in the same commit, so that no pointer names
   an entry not yet written; D-030's pointer names D-048, which exists
   (DECISIONS.md:1281). The correction moves RAFT.md's lines, and the same commit
   re-checks SHARD.md's and this plan's citations of them.
2. The install of a span into a live engine (§11, storage 5), with its crash test and its
   engine variant, and before it the checkpoint of a span (storage 4) if the crash test
   needs a checkpoint to install from. The install is an engine primitive on opaque keys
   and does not depend on the Raft key layout (SHARD.md:1767-1769, 1788-1792). It comes
   directly after the correction so that, if it cannot be made crash-safe, the stage
   stops before anything that assumes one engine per node has landed, the key layout of
   item 6 above all.
3. `SimEnv`'s bounded, drop-oldest queue per (sending socket, destination), a drop traced
   `MessageDropped` with `DropReason::QueueFull`, its capacity a `SimConfig` setting
   defaulting to `RealEnv`'s 1 024, filled against a modelled per-link drain rate (Q16;
   §11, env 3).
4. The `Environment` method for a named stream per node and range, `n{id}/r{range}/
   protocol`, derived in `SimEnv` and drawn from OS entropy in `RealEnv` (Q13; §11,
   env 2). Nothing calls it until Stage B.
5. `sim/membership.rs` extended past the snapshot threshold on today's server, issue #46
   (Q34; §7).
6. The key layout of Q5 (§1; §11, storage 1): the Raft store parameterised by a key
   prefix (Q40), today's one group's Raft state in one range's table `0 / <range: u64 BE>
   / <purpose> / name`, tenant 1 as the system tenant, user data moved from tenant 1
   (apply.rs:23-24) to tenant 2. The on-disk format version is bumped and recorded where
   a store's open can read it, since nothing today records which layout a store was
   written in (§11, storage 1), and a store in 0.3.0's format is refused at open with an
   error naming both versions.
7. The engine's other primitives, each with its crash test and its engine variant: the
   bounded, ordered seek (§11, storage 2), the range delete (storage 3), and the span
   checkpoint (storage 4) if item 2 did not need it. The Phase 1 engine sweep,
   `sim/engine.rs`, is extended to all four primitives.

**Entry criteria.**

- The first commit of Phase 3 is item 1, before any code (Q1).
- Q16's queue lands before batching puts many ranges on one socket: item 3 precedes
  Stage B's batch frames.
- Before item 6's code, the decision on what becomes of a v0.3.0 store when the key layout
  lands, proposed as its DECISIONS.md entry and approved: such a store is refused at open
  with a clear error naming its format version and the one the code expects (Q5,
  condition 2), never migrated and never read under the new layout. With it, and before
  the layout's code, the test that holds the decision: a store written by v0.3.0's own
  code, the tagged tree's, kept as a fixture rather than made by the new code, is opened
  by the new code and refused with that error, and no key of it is read as the new
  layout's. The owner's addition of 2026-09-15.

**Exit criteria.**

- Q2's criterion, which the approval calls Phase 3's entry criterion and which is Stage
  C's entry criterion: the live install's crash test green on every seed at every tier —
  a crash at any point of an install recovers the span as it was before the install or as
  the installed tables, never a mixture; every key outside the span is unchanged; and a
  write to the span after the install is read over the installed version, which the
  installed sequence numbers above the live engine's provide (§11, storage 5). If item 2
  cannot make the test green, the stage stops after item 2 and returns Q2 to the owner;
  one engine per node is wrong if that install cannot be made crash-safe (Q2).
- Each engine variant the stage adds is caught by its own primitive's crash test on some
  seed at every tier, and the correct engine passes the same seeds, the standard the
  engine's three variants hold today (sim/tests/engine.rs:174-205); each test prints its
  catch rate. For the live install this is part of meeting Q2: the variant that removes
  the span's keys and adds its tables in two manifest switches is caught by the same
  crash test the correct install passes.
- `sim/engine.rs`: the correct engine passes every seed with the seek, the range delete,
  the span checkpoint and the live install in its workload, and `NoWalBeforeMemtable`,
  `ReleaseBeforeManifest` and `DeleteBeforeManifest` are still caught
  (crates/ananke-storage/src/engine.rs:69-89; sim/tests/engine.rs:174-205).
- The v0.3.0 fixture's test passes on the tree after item 6: the store is refused at open,
  the error names both format versions, and no key of it is read under the new layout
  (Q5, condition 2; the entry criterion above).
- On the tree after item 3, `sim/raft.rs`, `sim/membership.rs` and `sim/quorum.rs` pass
  every seed, every Phase 2 variant is caught to the standard listed under Stage B, and
  the raft sweep's coverage prints how many frames the queue dropped.
- #46: `sim/membership.rs` crosses the snapshot threshold with a learner fed by a
  snapshot during a change, asserted per seed; the correct server passes every seed; and
  `SingleMajorityInJointConsensus` is still caught on some seed at every tier
  (sim/tests/raft.rs:2483-2502).

**Commits that move pinned hashes or schedules.** Item 3's one commit moves every pinned
hash (Q16), and every pinned seed in `sim/tests/raft.rs` is re-audited, the pair on seed
680 included (Stage B says how). Item 4's commit moves none, since nothing calls the
method. Item 6's commit changes the key every Raft store write carries and the tenant of
every user key, and a seed's schedule moves when a record changes size
(CONTRIBUTING.md); the commit says whether any pinned hash moved, and re-audits every
pinned seed whose schedule did. Item 5's commit moves the membership scenario's schedule
and re-audits its pins.

**Buggy variants it must catch.** None of §10's: none of their checks or scenarios exist
yet. §10 names no variant for the engine's four primitives, but CONTRIBUTING.md's pair
rule still asks each crash test for a known-buggy engine beside the correct
one, as the engine's `Variant` has for its own rules (engine.rs:69-89). The stage adds one
per primitive — for the live install, one that removes the span's keys and adds its
tables in two manifest switches — and names them in its entries. They belong to the
engine's `Variant`, not to the range layer's set, and are not counted below. Phase 2's
variants are not re-asserted on a new node here; they keep their standard across items 3
and 6.

**Issues.** Resolves #46 (Q34). Carries #21: the per-range table leaves room for a later
session table, so #21 adds keys and moves none (Q11), which the layout's entry says.

**DECISIONS.md entries.** The correction's, in item 1's commit, which its forward
pointers name; `SimEnv`'s queue, a simulator model of D-015's bound, with the hash move
and the re-audit (Q16); the v0.3.0-store decision, before the layout's code (the entry
criterion above); the key layout, recording 0.3.0's format break and where the format
version lives (Q5, condition 3); the live install and its crash test, which meets
Q2's criterion, with its engine variant; the other primitives and their engine variants;
the membership scenario's extension, with what it found (Q34).

### Stage B — The node: many groups on one socket, one ticker and one engine

**Questions proposed before code.**

1. *Follower compaction* (§11, raft 13). SHARD.md needs it and leaves open which of two
   mechanisms: a follower compacts "to its own applied checkpoint, or to one its leader
   names" (SHARD.md:1893-1897). No answer in §13 settles it. It changes RAFT.md's rule
   that a leader compacts ([RAFT.md:338–339][raft-leader-compaction]; SHARD.md:334-337), so its entry supersedes that
   text with a forward pointer, as D-048 did.
2. *Installs on the node.* Which installs go through Stage A's live install, whether the
   whole-store staged install adopted at the next start ([RAFT.md:291–313][raft-staged-install]) survives on the
   node, what `RaftAdopted`, which §8 keeps per node (SHARD.md:1127-1129), then records,
   and the node code path each install-path Phase 2 variant breaks (below, under the
   variants). The plan's proposal is in the builds.
3. *The re-seed shape's variant.* §10 names none for Q15's path. The stage proposes one
   for the directed re-seed shape below — for example `ReseedMarkNotSynced`, which
   writes the per-replica refused mark unsynced — with the check that catches it, outside
   §10's count.

**Builds.**

- `ananke-shard` with §4's node (Q40); `ananke-raft` keeps the core, the codec, the store,
  snapshots, refusal and adoption, and names no descriptor or span.
- The trace of §8 (§11, env 1): `range` on every `Raft*` event about a replica and on
  `RaftProposed`; `key` and `effect` on `RaftApply`; `RaftRead` moved to the server, which
  reads the value and the applied index at one engine version and traces `key` and
  `applied` (§3; §11, raft 15); every new event kind of §8 added with its export line.
  Three of them report what the core already does and are emitted from this stage, in the
  same commit: `RaftMatchStarted`, a leader's first rise of `matched` under a follower's
  incarnation (§11, raft 12); `RaftLearnerRound`, a learner's catch-up round (raft 9); and
  `RaftChangeAccepted`, a change accepted whenever the core has none in flight, as today
  (raft 8; DECISIONS.md:1099-1104). Every other new event is emitted by the stage that
  builds what it reports.
- The checks keyed by range (§8; §11, raft 12): checks 1 to 4 in `ananke-raft` over a
  generic group key, each range's first configuration taken from its `RangeCreated`;
  check 6 per range; the history's closure keyed by `(range, index, term)` (§9; §11,
  env 9); the timer check and pre-vote's property per (range, server); the checks about
  time asked only of a range whose unimpaired replicas form a majority, and the write
  bound asked per key (§8).
- The node (§4; §11, raft 1, 2, 10, 11, 13, 14): one socket; frames tagged with an
  8-byte range id (Q10) and cut into batch frames by a per-peer outbox under
  `MAX_FRAME_LEN`, with a studio decoder that yields several messages per frame; one inbox
  per node bounded in bytes with constant- or logarithmic-time admission (Q14); one `raft`
  task stepping every core on one ticker in Q41's round, every output after a core's
  `Persist` executed when that core's own persist resolves and its messages and ticks held
  until then; one `apply` task (Q14); one `snapshot` task keyed by range and follower, one
  assembly per (range, sender) under per-node receive caps, no cap on streams sent, and
  chunks in frames of their own on its own socket handle (Q14, Q41); staging, version
  directories and their sweep keyed by range (raft 14); follower compaction by the
  mechanism question 1 settles; each core seeded from `n{id}/r{range}/protocol` (Q13); a
  range on every client message.
- Installs on the node (§11, storage 5). Every snapshot install on the node — to a
  follower behind the compacted prefix and to each range of Q15's re-seed — is Stage A's
  live install into the running engine. Today's install ends the server's run-loop
  incarnation and reopens the engine, "which in a shared node would restart every range
  on it" (SHARD.md:1793-1795), so the whole-store staged install adopted at the next
  start ([RAFT.md:291–313][raft-staged-install]) is not kept for a replica's install. This is question 2's
  proposal. It carries issue #72: from the first live install on a node's engine, a read
  served from a pinned version can straddle an install's switch on its own span, since a
  read below the install's number sees the replaced span as empty (D-069; D-054). The item
  says what such a read sees, and pairs it.
- Ranges fixed at bootstrap from configuration, as §2 generalises `initial_voters`, each
  traced `RangeCreated { cause: bootstrap }`. Nothing changes a descriptor and nothing
  routes: a client takes its key's range from the scenario's fixed map.
- A loss in the shared engine (Q15; §11, storage 8): the whole node refused; its re-seed
  into a fresh engine in a new directory beside the refused one, which stays marked lost
  and quiesced, opened at once, ranges 0 and 1 made in it and each user range installed live
  as its stream completes (D-225), and a durable per-replica refused mark written into the new
  engine before it serves; and, since D-212, the new directory marked whole after the marks of
  ranges 0 and 1, without which no
  start opens it.
  Incarnation and quarantine are per replica (Q26), the incarnation drawn at each creation
  of a replica from the node's generator (SHARD.md:1372-1379), and `RaftRecovered`,
  `RaftReseeded` and `RaftProgressReset` per replica (§8).
- A directed re-seed shape for Q15's path, which §10 does not name and none of whose parts
  exists today (SHARD.md:1814-1821), added to §10's scenario list by this plan: three
  servers, each hosting all four ranges of the scenario; a node refused by its store's
  lost mark at a restart, as `sim/quorum.rs` refuses a server (D-049); the node's cap on
  streams received set to two, below its four ranges, so that re-seeds toward it wait for
  one another; and a crash arm on a stream of its own, `reseed-crash` (D-031), that
  crashes the refused node after one replica's refused mark is written into the new
  engine and before that replica answers anything other than its re-seed stream, then
  restarts it. Since D-225 that replica is range 1's, and a second crash falls on the first
  mark that an install writes.
- Leader-relative fault arms choose their range from their own stream (§11, env 8).

**Entry criterion.** Stage A's exit, which puts Q16's queue under the batch frames and
Q13's method under the cores' seeds; and questions 1 to 3 approved.

**Exit criteria.**

- `sim/raft.rs`'s arms, `sim/membership.rs` with #46's extension, and `sim/quorum.rs`,
  each run on the node with four ranges on every node, each range placed as today's one
  group is (§10): the correct system passes every seed at every tier. Four is a scenario
  parameter this plan fixes, not a measurement: enough that a frame between two nodes can
  carry messages of several ranges each way, and more ranges than the re-seed shape's
  receive cap of two. If the trace
  records measured below cannot hold four ranges under `TRACE_CAP`, the count goes to the
  owner before Stage C, and is not lowered in place.
- Every Phase 2 variant re-asserted as listed below.
- Checks 1 to 4 keyed by range under the equivalence test, tripped by the Phase 2
  variants the test compares today (sim/tests/raft.rs:2685-2713).
- The re-seed shape, *every seed* at every tier: per seed, the correct system (a) traces,
  for each of the refused node's four ranges, its `RangeCreated { cause: snapshot }` with
  no restart of the node between the refusal and that install other than the arm's, so
  every range was installed live into the new directory; (b) completes every re-seed
  stream, none abandoned for a chunk of another identity, which today restart each other
  (SHARD.md:573-576); (c) traces each replica's refused mark durable before that replica's
  first answer other than its re-seed stream, the event that records the mark named in the
  node's entry, and has a user range's placeholder answer nothing before that mark but
  rejections that carry the refused and the re-seeded mark (D-225); (d) after the arm's
  crash, restarts the replica whose mark was written as refused, and re-seeds it; and (e)
  ends the run with the refused directory still marked lost and no file in it changed after
  the refusal, so it never opened fresh (D-041). The arm's firing is asserted on every seed.
  The variant approved under question 3 is caught
  at the tier its measured rate supports, *rate*, since what a crash keeps of an unsynced
  write is the disk's draw, as for `RemovalNotDurable` (§10).
- Follower compaction: the largest in-memory log of any follower replica, in entries,
  measured under `sim/raft.rs`'s client writes on the correct system and asserted on every
  seed below a bound set from that measurement (Q39), stated in the entry as a multiple of
  `snapshot_threshold`, 4 096 (§4). Without the change a follower's log grows without
  bound under writes (SHARD.md:337-338).
- Measurements, each recorded in the node's entry before a later stage relies on it:
  - A core step's cost, idle and under the sweep's client load, measured in host time in
    a release build, outside the simulator, whose virtual time does not measure it, on a
    machine the entry records by processor, core count and load. At 1 000 ranges an idle
    tick is 500 steps (SHARD.md:504), so the `raft` task keeps its 10 ms ticker only while
    a step costs less than 20 µs, a figure computed from those constants, not measured
    (SHARD.md:512-515). The pass bound is an idle step below 20 µs. A step at or above it
    means one `raft` task per node, which Q41 fixes, cannot hold 1 000 ranges, and goes
    to the owner before Stage C begins.
  - The frames per peer in a round with persists, which §4 leaves to this stage
    (SHARD.md:490-492).
  - The replay burst after a slow persist: the ticks a core replays once its persist
    resolves (Q41; §4's missed ticks, every one stepped), times the cores held, times a
    step's cost, against the 10 ms tick at 1 000 ranges. If the burst breaks the tick
    budget, that is a scheduling decision for the owner with its own DECISIONS.md entry,
    not a change to how ticks are counted.
  - The inbox's drops under its byte bound, printed by each scenario's coverage.
  - The inbox's admission cost: a test fills the inbox to lengths from one to its bound
    in powers of two and counts the entries one admission examines; the count does not
    grow with the length, or grows by at most a constant per doubling (Q14). It counts
    work, not time, so it is deterministic.
  - The apply lag: from a range's `RaftCommit` reaching an index on a node to that node's
    `RaftApply` of it, per range, under the sweep's client load, in virtual time, which
    the sweep's disk latencies drive. Q14's grouped applies are built if the median lag
    exceeds one heartbeat interval, 20 ms (§4), a threshold this plan proposes. With a
    thousand ranges it is 2.2 ms for the clients' ranges and the root while clients work. At
    a start, when every range brings its first entries at once, it is 2.1 s (D-273; issue
    #427).
  - How long one range's take holds the node's other ranges' applies (D-036). Grouping
    applies does not shorten a take, which holds applies whichever way they are batched;
    this figure is recorded for §11's storage 6 and goes to the owner if it exceeds a
    heartbeat interval.
  - The trace records a run holds per range per virtual second, against `TRACE_CAP`
    (sim/raft.rs:136; §4), which sizes the scenarios of Stages C to E.

**Commits that move pinned hashes or schedules.** SHARD.md says the trace events of §8
move every pinned hash once (SHARD.md:1933-1935). This plan keeps that for §8's events:
the fields on existing events, `RaftRead`'s move and the core's three events land in one
commit, which moves every pinned hash once. Two other commits of this stage move every
schedule for reasons of their own, each in its own commit with its reason: the node
itself (one socket, batch frames, Q41's round, the inbox bounded in bytes), and the switch
of each core's seed to `n{id}/r{range}/protocol`, which moves every election timeout. Each
of the three re-audits every pinned seed in `sim/tests/raft.rs`.

**Buggy variants it must catch.** None of §10's. Phase 2's sixteen are re-asserted on the
node, with its per-core persist order and batched frames (Q41), to the standard their
Phase 2 tests assert and no stronger, at the tier each uses today (Q39; §10):

- On `sim/raft.rs`'s arms, caught on some seed at every tier (sim/tests/raft.rs:1374-1389,
  1553-1610): `SendBeforePersist` — against Q41's round the one that matters most, since
  a send that follows a core's persist leaves when that persist resolves and the variant
  sends it first (§10) — `ApplyBeforeCommit`, `NoPreVote`, also on the term-raise schedule
  (sim/tests/raft.rs:1243), `CountOlderTermForCommit` with the Figure 8 driver (D-031),
  `TruncateOnEveryAppend`, `ResetTimerOnAnyRpc` and `SnapshotWithoutCurrentLast`.
- `LeaseTrustsTheClock`: at every tier some seed exceeds the drift bound, the guard
  revokes, and the guardless server's stale read is caught (sim/tests/raft.rs:1958-2024).
- `SingleMajorityInJointConsensus` on `sim/membership.rs`, caught on some seed at every
  tier (sim/tests/raft.rs:2483-2502).
- `AdoptionAsBuilt` and `RefusalNotDurable`: the fault's firing at every tier, the catch
  from the hundred-seed tier (sim/tests/raft.rs:1633-1666, 1686-1715; D-041, D-044).
- `IgnoreIncarnation`: an injection-and-reach assertion, the injection at every tier and
  the reach from a hundred seeds (sim/tests/raft.rs:1756-1786; D-042).
- `SharedSnapshotDir`: its liveness catch at the nightly's ten thousand only
  (sim/tests/raft.rs:1852-1896; D-043).
- `RefusedCountsForQuorum` and `RefusedNeverCounts` on a sharded `sim/quorum.rs`, caught
  on every seed at every tier (sim/tests/raft.rs:2814-2861; D-049).
- The pair `{IgnoreIncarnation, SharedSnapshotDir}`, pinned on seed 680, the one seed of
  the first thousand it was caught on (RAFT.md:658-661; sim/tests/raft.rs:405; D-045).
  Stage A's queue and this stage's node and seed switch each move its schedule, so it is
  not asserted on seed 680 as it stands: it is re-audited under CONTRIBUTING.md at each
  move. Seed 680's test asserts the wedge where the moved schedule still reaches it, or,
  with the reason, the situation's absence; and the first thousand seeds are searched
  again for a seed the pair is caught on, pinned as D-045 pinned 680. If none is found,
  that goes to the owner, since the pair is Phase 2's control for a wedge that needs both
  bugs.
- `IndexFirstElectionRestriction` has a core-level test only
  (crates/ananke-raft/tests/paper.rs:332); the core does not change, and the test stays
  as it is.

Question 2 names, for each Phase 2 variant on the install path, the node code path it
breaks. The plan proposes:

- `SnapshotWithoutCurrentLast` breaks "the staged `CURRENT` written last, after the
  repair" (RAFT.md:694). On the node the commit point of an install is the live install's
  manifest switch, and the rule becomes that the switch is made only with the range's
  repair ([RAFT.md:291–299][raft-snapshot-repair]) durable or carried in it; the variant makes the switch as the
  stream's last chunk arrives. Its catch and need stay Phase 2's: state machine safety
  after `Fault::CrashInstalling` crashes the follower mid-install.
- `AdoptionAsBuilt` breaks three rules (RAFT.md:696). The first, copy and switch before
  delete, becomes the live install's single switch, which the variant breaks by removing
  the span's keys in a switch of their own before adding the tables. The third, a marked
  store never opens fresh, becomes Q15's refused directory, which stays marked lost; the
  variant neither checks nor writes the mark. The second, a damaged staging `CURRENT`
  refused, has no path on a node that adopts no staged store at its start, and neither
  has its need, `Fault::CrashAdopting`, which crashes "the moment the adoption's first
  change to the store directory is durable" (RAFT.md:696). §10 requires every Phase 2
  variant to be re-asserted, so before the node's code the stage returns `AdoptionAsBuilt`
  to the owner with this proposal: re-asserted on the two rules that remain, under a crash
  arm aimed at the live install's switch and at the refused directory's open, at its
  Phase 2 tier; or §10 amended for it.
- `RefusalNotDurable` breaks the refusal marked before anything else (RAFT.md:699). On
  the node it is the whole node's mark in the refused directory (Q15), which the variant
  keeps in the process alone; `Fault::CrashRefused` crashes the node as it crashes a
  server today.
- `IgnoreIncarnation` and `SharedSnapshotDir` break rules of the stream and the leader's
  progress, which the node keeps per range (§11, raft 14) with the path unchanged.

**Issues.** Carries #45 (Q15). The sweep's coverage counts refusals by the loss that made
them — a dropped table, a fallback, a head gap, a stopped log (§11, storage 8) — which is
the evidence the issue asks for.

**DECISIONS.md entries.** The node: one engine per node as built (Q2), its tasks, inbox
and streams (Q14), the crate boundary (Q40), the stream per range (Q13), Q41's round,
which keeps RAFT.md §3's and D-026's per-core order and supersedes nothing, and Q12's
batching per peer, with 10 000 ranges a non-goal whose §4 figures are computed from
constants, not measured; with the four ranges per node, the step cost as measured, the
apply lag and the take's hold. `RaftRead` moved from the core to the server, read at one
engine version (§11, raft 15). Snapshot files and receivers keyed by range: staging,
version directories and their sweep per range, one assembly per (range, sender), the
receive caps (§11, raft 14; D-043). Follower compaction, superseding [RAFT.md:338–339][raft-leader-compaction] with a
forward pointer (question 1), with the follower log bound as measured. Installs on the
node and the install-path variants (question 2). Q15's refusal and re-seed, with #45,
per-replica incarnation and quarantine (Q26), the re-seed shape and its variant
(question 3).

### Stage C — Descriptors, routing, the meta range and split

**Questions proposed before code.**

1. *A split on a node whose block of range ids has run out while range 0 is
   unavailable.* Q17's answer does not settle it, and §5 leaves it to the stage that
   builds the lease (SHARD.md:660-662).
2. *Check 19's variant.* §10 gives check 19 no variant that trips it: the only mention is
   that check 19 sees `UnfreezeBeforeAbortCommitted`'s shape (e) "only if R traces a value
   after the merge" (SHARD.md:1738). Check 19 cannot meet the rule that every new fold runs
   under the equivalence test with a variant that trips it (SHARD.md:1885-1889) until the
   owner chooses: a variant proposed for check 19's equivalence test alone, outside §10's
   count; or check 19 asserted against `UnfreezeBeforeAbortCommitted` in Stage E on the
   seeds of (e) where R traces a value after the merge, if that rate, measured, is not
   zero; or §11's raft item 12 amended for check 19.

**Builds.**

- Descriptors (§1): the range-local copy, the authority, in the range's table and
  written in the apply batch that changes it (Q3, Q5); a split raises the generation
  (Q6).
- Routing (§3; §11, raft 4, 5, 16): a request carries (range, generation) (Q10); the
  checks at receipt, at a read's serving and at apply, with the apply's `effect` traced;
  `RangeMismatch` carrying the node's descriptors for the key; a write answered
  `RangeMismatch` resent under a fresh `seq` that `ClientSend`'s `invoked` pairs with the
  original, the leader keeping its record of the original (Q10), read before the span; a
  refusal counted only from the last send's target, and a new number taken only if every send
  went to it (D-249); a write with no answer abandoned as pending (Q11); the client cache
  merged by generation, with lookups through ranges 0 and 1 kept out of the history (Q36);
  the history closed only by an apply whose effect is `applied`, with an operation's
  proposals gathered by `invoked` (§9).
- Bootstrap (§2; Q7, Q9, Q32): exactly three bootstrap nodes, each with a fresh store
  writing the same initial state from configuration in one synced batch before its tasks
  run — ranges 0, 1 and 2, range 0's range-id counter at 3 with no block leased, a node
  record per bootstrap node, and a digest of the bootstrap configuration; ranges 0 and 1
  fixed on the bootstrap nodes.
- The root and the meta range (§1; Q3, Q4): `MetaUpdate` applied as a maximum by
  generation, records keyed by end key in the system tenant and cut in the same batch,
  resent until acknowledged, and sent by each leader on taking office; lookups by Stage
  A's bounded seek.
- Range ids leased in blocks (§5, Q17): a refill carrying the node's run nonce, traced
  `RangeIdsLeased`, the three rules of §5, and the exhausted block's answer as question 1
  settles it.
- Split (§5): by operator's `Command::Split` and by the driver (Q18); the left half keeps
  P's id (Q19); R at current term 1, no vote, floor `(s, 1)` (Q20); R's replica on the
  node whose P led at the apply pre-votes at once and every heartbeat interval (Q21);
  Q23's rules for a split, refused at proposal while a change is catching up and at apply
  while the configuration at or below `s` is joint, and, on a replica that is not a voter
  of P at `s`, no R and a range delete of the right span (Stage A); P's quarantine not
  copied (Q26) except to a replica of R made on a quarantined replica of P (D-130).
- Placeholders (§5, Q22; §11, raft 7, 17): no vote or pre-vote and no acknowledgement;
  AppendEntries answered as a refused server answers, hint 1, echo 0, incarnation 0,
  counted for check quorum only as D-049 counts a refused server.
- The overlap rule (§5, Q27): an install that overlaps an initialised replica is refused
  with `Overlaps`, and the leader streams again after a minimum election timeout, from a
  fresh take if its checkpoint predates the range's last split.
- The range layer's variant set in `ananke-shard`, beside `ananke-raft`'s unchanged
  `Variants(u32)` (Q37).
- The folds: check 7; check 8's clause that no two of a node's spans overlap, its
  clause that a voter of P at `s` that applied `s` holds R, its clause that an
  install replaces no other replica's span (D-128), and its clause that a node
  creates no replica it holds; checks 9, 10, 16, 17 and 20;
  check 18's split and range-id clauses; check 19; and, for check 18's split clause, the
  history per (range, index) of the configuration in force, built from each `RaftConfig`'s
  `index`, which §8 defines under check 11 and which check 18 folds (SHARD.md:1248-1250,
  1299-1300). Check 8's clause for a non-voter at `s` is Stage D's, and check 11 itself
  Stage E's. With them the meta convergence bound and the timer check's skip for a
  placeholder (§8).
- `sim/shard.rs` (§10; Q39): five nodes, three of them bootstrap nodes, nodes 4 and 5
  holding no replica until Stage D; its driver, on stream `shard`, draws splits and
  leadership transfers; several clients over several keys per range; Phase 2's network and
  disk faults; the workload's split under a pending burst of right-half writes, split
  under a pending burst of right-half gets, and split while one client's cache names the
  parent and another writes the right half through R; a crash and restart of a node that
  has taken an id from its block, followed by a split led from that node; and
  `Fault::MetaReorder` on stream `meta-reorder`.
- `sim/split.rs` (§10), four nodes, nodes 1 to 3 the bootstrap nodes: (i) *overlap* and
  (ii) *vote*.

**Entry criteria.** Q2: the live install's crash test (Stage A) is green on the tree the
first split commit is made on. Stage B's exit. Questions 1 and 2 approved.

**Exit criteria.**

- `sim/shard.rs`: the correct system passes every seed at every tier; every key
  linearizable across every split (§9); checks 1 to 4, 6 to 10 and 16 to 20 hold.
  `Fault::MetaReorder`'s firing is asserted at every tier, and the seeds on which meta
  applied the second split's update before the first are printed (§10).
- `sim/split.rs` (i) and (ii): the correct system passes every seed; per seed, in (i) a
  chunk of R's stream reached `x` while a chunk of P's was dropped as oversized, and in
  (ii) a pre-vote or vote request of R reached `x` before `x`'s `RangeCreated` of R (§10).
- Measured before asserted (Q39): the meta convergence bound, `Fault::MetaReorder`'s
  hold, and (i)'s frame-length limit.
- The equivalence test, each fold against the variant of this stage that trips it:
  check 8 against `SnapshotOverlapsReplica`, and its clause that a node creates no replica
  it holds against `IdBlockResumed`; checks 9 and 10 against `ApplyIgnoresSpan`,
  check 9 also against `ReadCheckAtReceiptOnly` and `TrustStaleDescriptor`; check 16
  against `MetaOverwritesByArrival`; check 17 against `ClientIgnoresMismatch`; check 18
  against `IdBlockResumed`; check 20 against `UninitialisedReplicaVotes`. Check 7 runs
  under the test over the correct system and this stage's variants; no variant of this
  stage trips it, and it is asserted against `SplitNotAtomicWithDescriptor` in Stage D,
  which builds that variant. Check 19 runs under the test the same way, and is asserted
  against a tripping variant as question 2 settles.
- The first Phase 3 seeds pinned, each asserting its mechanism.
- Phase 2's variants hold Stage B's standards.

**Commits that move pinned hashes or schedules.** Each in its own commit, with its reason
and a re-audit of every pinned seed whose schedule it moves: the commit that adds the
generation to every client request, since a record that changes size moves schedules
(CONTRIBUTING.md); the commit that emits `ClientSend`, `ClientMismatch` and
`RangeMismatchSent`, where a Phase 2 scenario's client emits them; and the bootstrap
commit, where a Phase 2 scenario runs under ranges 0, 1 and 2 and their initial batch.

**Buggy variants it must catch (8).**

- `ApplyIgnoresSpan` — breaks §3's apply check, where a split takes effect for proposals
  in flight; caught by check 9, check 10, and linearizability on some seed where a write P
  acknowledged is missing for R's readers (§9); the sharded sweep's split under a pending
  right-half burst; *rate*.
- `ReadCheckAtReceiptOnly` — breaks §3's check at a read's serving; caught by check 9 at a
  `RaftRead` whose `applied` lies at or past the split; the sharded sweep's split under
  pending right-half gets; *rate*.
- `TrustStaleDescriptor` — breaks §3's rule that a server checks the key against its own
  descriptor at receipt and at serving (Q38); caught by check 9, and linearizability on
  some seed where a read through P returns what R's writes replaced (§9); the sharded
  sweep's split while a client's cache names the parent; *rate*.
- `ClientIgnoresMismatch` — breaks §3's rule that a client merges a `RangeMismatch`'s
  descriptors before it sends again (Q38); caught by check 17 and the liveness bound on
  uniform seeds; any split with load in the sharded sweep; *rate*.
- `SnapshotOverlapsReplica` — breaks §5's overlap rule (Q27); caught by check 8 at the
  install's `RangeCreated { cause: snapshot }`; `sim/split.rs` (i); *every seed*.
- `UninitialisedReplicaVotes` — breaks Q22's rule that a placeholder keeps the vote it gives,
  and gives none where its engine has held the range; caught by check 20; `sim/split.rs` (ii); *every seed*.
- `IdBlockResumed` — breaks §5's rule that a node adopts only a block granted to its
  current run (Q17); caught by check 18's range-id clause; the sharded sweep's crash and
  restart of a node that took an id, then a split led from it; *rate*. Its "wrong if" is a
  check: the test fails, naming the variant and saying the sharded sweep does not reach
  it, at any tier that runs it on which the variant is caught on no seed; the stage then
  adds a directed shape, and does not ship the variant uncaught.
- `MetaOverwritesByArrival` — breaks §1's maximum by generation; caught by check 16 and
  the meta convergence bound; `Fault::MetaReorder`; *rate*.

**Issues.** Carries #43 (Q7): the bootstrap entry states that a bootstrap node whose disk
was replaced looks fresh, writes the initial state again and can vote twice, and that
nothing in this stage tells it apart. Carries #21 (Q11): no client sessions; a write with
no answer is abandoned as pending; split batches will need to carry the session table
when #21 lands. Carries #45 (Q15): the node is still refused whole, and `sim/shard.rs`'s
coverage counts refusals by the loss that made them under Phase 2's disk faults.

**DECISIONS.md entries.** Q10's, which says that the hole review found — a refused write
forgotten by the leader, resent, applied in R, R merged back, and a delayed copy of the
original applied again — is the same class as seed 42's duplicate proposal (D-026,
DECISIONS.md:872-876). Q22's own, departing from D-033 for placeholders
(RAFT.md:163-168). Bootstrap and addressing (Q4, Q7 with #43, Q9, Q32). The meta range
as an index of the range-local authority (Q3, Q36). Range ids leased in blocks (Q17),
with §5's three rules marked as SHARD.md's and not Q17's, and the exhausted block's answer
(question 1). Split (Q18 to Q21; Q23's rules for a split; Q27's overlap rule and
`Overlaps`), keeping SPEC's "term 1" with no superseding entry (Q20), and Q26's rule that
a split does not copy P's quarantine to R, which differs from the draft and which D-130
amends for a quarantined P. The range
layer's variant set beside `ananke-raft`'s unchanged `Variants(u32)`, Phase 2's variants
keeping their bits (Q37), and both `TrustStaleDescriptor` and `ClientIgnoresMismatch`
shipped (Q38). Check 19's variant as question 2 settles it.

### Stage D — Moves by joint consensus, and collection

**Questions proposed before code.**

1. *The re-add window assertion's variant.* §8 leaves it to the stage that adds the
   assertion (SHARD.md:1391-1393). The plan proposes `IncarnationFromRangeStream`, which
   draws a replica's incarnation from a named stream derived anew at each creation of a
   replica of the same (range, node). SHARD.md says such a stream gives a re-added replica
   its collected predecessor's number (SHARD.md:1375-1379), so the variant trips the
   assertion's second clause at the re-add's `RangeCreated`. It is outside §10's count.

**Builds.**

- The operator's `AddNode` and `RemoveNode`, writes to range 0 carrying the node's id,
  address and the count of the record that they replace (§4, D-277), traced `NodeAdded` and `NodeRemoved` (Q8); a leader reaches a non-bootstrap
  node through its record, and the configurations of its ranges carry the address from
  there (§7, D-223). An answer reaches a server that its node has no address of through
  the frame of its request (§5, D-180, D-230).
- A move (§7, steps 1 to 6): one `Change { voters: old − {s} ∪ {d} }`, never a removal and
  then an addition; `d`'s placeholder fed a snapshot through its hint of 1 (Q22), under
  the overlap rule; catch-up by D-029's round as built, a snapshot-fed learner counting
  once an append after its install succeeds within a round (Q28), on a rebuilt engine not
  before it has its leader's word that the loss is settled (D-212), its `RaftLearnerRound`
  traced since Stage B (§11, raft 9); at `C_new`'s apply the generation raised and the
  voters recorded, and the meta update sent (Q6); completion read from the moved range's
  leader (Q31); and the move traced `RebalanceMove` as `begun`, `done`, or `abandoned`
  once the move bound passes, after which it may be begun again (§7, step 6). This is the
  half of the rebalancer that carries out one move, called here by the operator and the
  sweep's driver and in Stage E by the policy; ranges 0 and 1 are never moved (Q9).
- Collection (§7, step 5; Q27): a replica collects itself only on a descriptor at a higher
  generation that excludes its node, or on its own where that already excludes it
  (D-166), asking the voters that meta names after ten maximum
  election timeouts without a message from a leader of its range; only that leader answers,
  and it refuses a node that its configuration in force or its change in flight names
  (D-166); the deletion made as a
  synced range delete of the replica's Raft state and its span (Stage A), traced
  `RangeRemoved { cause: collected }` at the switch that makes it durable (D-167); a node
  chosen as `d` only once it has collected its old replica (Q26). The
  leader's answer rests on a round, and the node keeps a mark of the range, below which it
  makes no replica of it again (§5, §7; D-211).
- Q23's rule on accepting a change: a leader accepts no `Change` before it has applied its
  own term's first entry. `RaftChangeAccepted` is traced since Stage B; this stage adds
  the guard (§11, raft 8).
- The re-add window (§8; Q26): the named sweep assertion, over `RaftMatchStarted`
  (Stage B) and the incarnations `RangeRemoved` and `RangeCreated` carry.
- The folds: checks 13, 14, 15, 21, 23 and 25; check 22's clause on a leader's first
  entry; check 18's clause for a configuration change; check 8's clause that a node that
  is not a voter of P at `s` traces no `RangeCreated { cause: split }` of R; the hold
  check and the move bound; the timer check's skips for a replica that knows that it is
  out, for one that its node holds to delete it (D-166) and for a removed one (§8).
- `sim/shard.rs` draws moves, among them a move onto a range just after a split, before
  its log is compacted, so the incoming learner replays `s`, and a crash of a range's
  leader while a move's learner catches up (§10). This plan adds one draw to §10's
  workload, which does not name it: a move back onto a node whose replica of the range
  was collected, so that the re-add window's shape is drawn rather than hoped for. A
  split asked for while a move is under way needs no draw: the driver's splits meet one
  on about one seed in ten, and the leader refuses them (Q23). It appends none while the
  voters change, so no replica applies a split with a joint configuration in force
  (D-146, D-253). On half of the seeds that draw a shape the move is the ordinary one
  (D-239): a voter of one user range gives its place to a node that has none, at an
  instant in the faults' span. The others draw one of the three (D-253).
  Such a run goes on until the move's operator has finished. Nodes 4 and 5 hold only what a
  move brought, a move with no end needs a reason, and check 13 is asked of the whole run.
- `sim/move.rs` (a), (b) and (c), with `Fault::CrashCollecting` on stream `collect-crash`,
  the replayed split, and the move begun again (§10).
- `sim/split.rs` (iii), with `Fault::CrashSplitting` on stream `split-crash`, which first
  moves P onto nodes 2 to 4 (§10).
- `sim/split/restated.rs`: P's leader crashes between the sync of a split's batch and the trace
  of the split, with both followers down, and comes back to vote in the right half and to tell
  the meta range of the left one, which checks 20 and 16 have to let pass (D-232).

**Entry criteria.** Q34: `sim/membership.rs` crosses the snapshot threshold, issue #46,
resolved in Stage A, before `sim/move.rs` is built. Stage C's exit. Question 1 approved.

**Exit criteria.**

- `sim/shard.rs` with splits and moves: the correct system passes every seed at every
  tier; every key linearizable across the splits and moves it makes under faults, on
  which SPEC's "rebalance" rests (§9); checks 1 to 4, 6 to 10, 13 to 21 and 23 to 25,
  and check 22's first-entry clause, hold.
- `sim/shard.rs`'s coverage, counted per run and printed at every tier, and each
  asserted non-zero over CI's hundred seeds and above: splits refused at proposal while
  a change catches up; learners that apply `s` and range-delete the right span; leaders
  that crash while a move's learner catches up; and re-adds of a collected replica. A
  count that a hundred seeds leave at zero is a hole in the driver's draw, fixed there,
  not a tier raised. Splits applied as `refused` because the configuration at or below
  `s` was joint are counted and asserted zero: the leader refuses such a split before it
  appends it (D-146 section 3, D-253).
- The re-add window assertion holds on every seed of `sim/shard.rs`. No seed of the first
  ten thousand has a leader that re-admitted a node trace, in that term, a
  `RaftMatchStarted` or `RaftProgressReset` for it carrying a collected incarnation (D-253),
  and the sweep asserts that none has. The first seed that shows one is pinned, whether or
  not the re-add window fails on it (§8). `sim/collection.rs` builds that answer on purpose
  (`a_success_of_a_collected_replica_ends_no_round_of_the_new_one`). A failure on the
  correct system is the case for which
  D-042 names the step — a total order on incarnations or a per-follower set of retired
  ones (DECISIONS.md:2059-2064) — not a bound to widen.
- `sim/move.rs`: the correct system passes every seed; per seed, in (a) the frame-length
  limit and the stayer's crash were in place, in (b) node 3's `C_new` was replaced and
  node 3 asked in the cut whether it is out, in (c) `Fault::CrashCollecting` fired, in
  both ways to the proof, and in the move begun again X's leader crashed in the part of the
  feeding that the seed picked (§10).
- `sim/split.rs` (iii): on every seed the arm fired at the victim's first `WalSynced`
  after its `RaftCommit` reaching `s`; how often the restart shows the variant's state is
  printed (§10).
- Measured before asserted (Q39): (a)'s hold, the move bound, and the time from a
  `C_new`'s commit to its collection, against Q27's ten maximum election timeouts. All
  three are measured, and the ten timeouts stay as they are (D-234), but for a replica that
  stands in the way of a new one (D-255).
- The equivalence test, each fold against the variant of this stage that trips it:
  check 7, built in Stage C, against `SplitNotAtomicWithDescriptor`, which trips check 8's
  right half's clause and check 9 too (D-181); check 8's non-voter
  clause against `SplitCreatesRightOnNonVoter`; check 13 against `JointBeforeCaughtUp`;
  check 14 against `GcBeforeRemovalCommitted`, and its clause on a leader's answer against
  `CollectionAnswersNamedAsker` (D-166); check 15 against `RemoveBeforeCaughtUp`;
  check 21 against `RemovalNotDurable`; check 23 against `ReturnsBelowRemoval`,
  `LeaseAnswersACollector` and `ReturnsInTheStreamsTerm`; check 25 against
  `JointBeforeCaughtUp`, in shape (a) of `sim/move.rs`, where it is the first check in
  violation; the bound on a move against `MoveNeverRetried`, in the move begun again, where
  it is the only fold in violation; the re-add window assertion against
  the variant question 1 approves. Check 22 runs under the test over the correct system and this
  stage's variants; no variant of this stage trips its first-entry clause, since the core
  holds that rule, so Stage E compares it against a variant of the core,
  `ChangeBeforeFirstApply` (D-285).

**Commits that move pinned hashes or schedules.** Each in its own commit, with its reason
and a re-audit: Q23's guard on accepting a change, which moves `sim/membership.rs`'s
schedule wherever a change reaches a leader before its term's first entry has applied;
and collection, which gives the membership scenario's removed servers a behaviour they
lack today, since D-029's removed servers "are never told to shut down" (§11, raft 7). The
core's `RaftMatchStarted`, `RaftLearnerRound` and `RaftChangeAccepted` moved Phase 2's
hashes in Stage B and move none here.

**Buggy variants it must catch (12).**

- `PlaceholderAcknowledges` — breaks Q22's rule that a placeholder acknowledges nothing;
  caught by commit by majority, check 3: a commit counted node 4, which traced no
  `RaftAppend` of the entry; and by check 13, a rule fold that sees the joint entry take
  node 4 on before its log reached the round's target; `sim/move.rs` (a); *every seed*, by
  both. No chunk of X goes to node 4 in the variant's run: X's leader takes node 4's first
  answer for a match, so it never sees the refusal that asks for a snapshot (§5). Of X's
  voters (a)'s crash leaves its leader and node 4, so what commits in the hold counts it.
- `SplitCreatesRightOnNonVoter` — breaks §5's rule, Q23's, that only a voter of P at `s`
  writes R and a learner range-deletes the right span; caught by check 8's non-voter
  clause; `sim/move.rs`, the replayed split, *every seed* (D-228); the sharded sweep's move
  just after a split, *rate*. No learner replays `s` before this stage's moves.
- `SplitNotAtomicWithDescriptor` — breaks §5's single apply batch; caught at the restart
  by check 7 and check 8, and by checks 4 and 9 and linearizability at the right-half
  write that the node takes as P's leader (§9); `sim/split.rs` (iii) with
  `Fault::CrashSplitting`; *rate*, 990 of 1,000 seeds by all five, since whether the
  second batch is on the disk is the disk's draw (D-181).
- `RemoveBeforeCaughtUp` — breaks §7's one change per move (D-029); caught by check 15, a
  rule fold that sees the variant's removal-first configuration on every seed the move
  runs, and by the hold check on the seeds where (a)'s crash leaves the range without a
  majority; `sim/move.rs` (a); *every seed* by check 15, the hold check's catches printed.
- `JointBeforeCaughtUp` — breaks D-029's learners-first catch-up (RAFT.md §1); caught by
  check 13, a rule fold that sees the variant's joint entry proposed with no caught-up
  round on every seed the move runs, and by the hold check where node 4 holds nothing when
  the stayer crashes; `sim/move.rs` (a); *every seed* by check 13, the hold check's
  catches printed.
- `GcBeforeRemovalCommitted` — breaks §7's rule, D-033's, that a removed replica is
  collected only on an applied descriptor that excludes it, one at a higher generation than
  its own or its own (D-166); caught
  by check 14, and by check 23's clause on what a node keeps; `sim/move.rs` (b); *every
  seed*. Not by linearizability: the shape that carries it to a client is issue #47 (§9).
- `RemovalNotDurable` — breaks §7's synced deletion; caught by check 21 at the restart;
  `sim/move.rs` (c) with `Fault::CrashCollecting`; *rate*, about half of the runs, since what
  the crash keeps of an unsynced write is the disk's draw (§10).
- `CollectionAnswersNamedAsker` — breaks §7 step 5's rule that a leader does not answer a
  node it names (D-166); caught by check 14 at the answer; `sim/collection.rs`; *every
  seed*.
- `LeaseAnswersACollector` — breaks §7 step 5's rule that a round confirms the answer
  (D-211); caught by check 23 at the removal; `sim/collection.rs`; *every seed*.
- `ReturnsBelowRemoval` — breaks §5's rule that a range comes back no older than it left
  (D-211); caught by check 23 at the replica's creation; `sim/collection.rs`; *every seed*.
- `ReturnsInTheStreamsTerm` — breaks §5's rule that the returned replica goes on in its
  mark's term (D-211); caught by check 23 at its first term; `sim/collection.rs`, where the
  old replica had stood alone; *every seed*.
- `OpenSplitsUnnamed` — breaks §5's rule that a right half keeps its majority (D-262);
  caught by check 26 at the install or the deletion; `sim/split/first_copy.rs`; *every seed*.
- `MoveNeverRetried` — breaks §7 step 6's rule that a move still at the old voters after a
  bound is traced abandoned and may be begun again; caught by the move bound (§8);
  `sim/move.rs`, the move begun again, *every seed* (D-234); the sharded sweep's leader
  crash during a learner's catch-up; *rate*. It is placed here because step 6 and that
  crash are built here.

**Issues.** Carries #47 (Q39): `GcBeforeRemovalCommitted` carried to a client is not
built. Carries #43, #45 and #21 unchanged.

**DECISIONS.md entries.** Moves: §7's steps, the generation raised at `C_new` (Q6), the
node records (Q8), D-029's round as built (Q28, by precedent), completion read from the
range's leader (Q31) and the move bound as measured. Collection (Q27), with the trigger's
time as measured, and the note that the trigger asks every voter that meta names, of whom
only the range's leader answers (D-166). Q23's rule on accepting a change. Q26's,
which records the re-add assertion, its variant (question 1) and its pinned seed. D-211,
which says why a re-added replica is safe. The draw this plan adds to `sim/shard.rs`'s
workload (D-253).

### Stage E — Merge, the rebalancer, and SPEC §4's exit criteria

**Questions proposed before code.**

1. *Shape (e)'s wait bound.* Answered. `sim/merge.rs` (e) needs a coordinator's wait set
   below a minimum election timeout, and the wait is a setting of the node, so (e) can set
   it (D-191). Since D-208 no correct coordinator appends an abort above a merge, and (e)
   is the proof of that rule, in three runs. `UnfreezeBeforeAbortCommitted` keeps both of
   its shapes,
   (d) and (e).
2. Check 19's variant, if Stage C's question 2 chose `UnfreezeBeforeAbortCommitted` in
   (e): the rate at which R traces a value after the merge, measured on (e)'s seeds.

**Builds.**

- Merge (§6; Q24, Q25): `MergeBegin`, `Subsume`, `Merge`, `MergeAbort` and `Unfreeze`,
  each naming the attempt by `MergeBegin`'s index `h` and re-checked at apply; the
  coordinator's wait for every replica of R at `f`; no `Merge` or `MergeAbort` proposed
  before the leader has applied an entry of its own term, and no abort after its own
  `Merge` in that term (D-208); the abort, and `Unfreeze` proposed only on the abort's
  effect or on reading its durable record; a new leader of L that resumes, and R's
  leader asking after every bound as long as R is frozen; range commands resent; a
  replica that lacks R at `f` stalling, traced `RangeMergeStalled`, without refusing its
  node, and a snapshot of L at or above `m` replacing that R, as one of any other range
  does that holds R's start key at a higher generation (Q27); L's pre-merge snapshot not
  streamed after the merge; the merged generation max(g_L', g_R) + 1 (Q6); R's table
  range-deleted (Stage A) and R's quarantine not taken (Q26); and Q23's rules for a
  merge, no `Change` from the proposal of `MergeBegin` and none for a range merging or
  subsumed. R's mark raised to *never* before each of the four switches that can end R
  on a node: the merge's apply, the two installs, and a collection on the second proof
  (§6, D-208, D-211). And a second proof for a collector: a node that left R before the
  merge can be fed a late checkpoint of R, and no leader of R is left to tell it that it
  is out. It is no proof while the node's own L still needs that R. A server that joins
  a range which has merged another one counts as caught up only once it has applied that
  merge (§7, D-208).
- The rebalancer (§7): on the node whose replica of range 0 leads, which hears a leader of
  every range before it begins anything (Q29); the goal of Q30; replica sets from meta, or
  from a range's leader that is further (D-269), and counts from each
  node's memory (Q31); quarantined replicas moved off first, one per range (Q33); a
  removed node drained (Q8); ranges 0 and 1 never moved (Q9); Q42's starting policy, with
  no random tie-break (D-241); at most four moves across the cluster and
  one per range (Q30).
- The simulator's large runs (§11, env 4, 5, 6): records without payloads or polls and a
  raised record cap for `sim/balance.rs`, each record keeping, beside what §11's env 4
  lists (range, kind, term, and whether an AppendEntries or a chunk resets a timer), the
  length of the frame it came from, which env 4 does not list and Q12's byte figures need
  (SHARD.md:1957-1965); a run-length hint that counts work; nodes added to and removed
  from a running simulation.
- The folds: checks 11 and 12; check 18's merge clause; check 22's clause for a merging
  or subsumed range; check 13's question for a range that has merged another one (§8);
  the subsume bound; the balance check; the timer check's skip for a stalled replica
  (§8); and the assertion on when a coordinator may propose, both halves of it (§6,
  D-208).
- `sim/merge.rs` (a) to (f) (§10); `sim/shard.rs` draws merges and a `Change` sent to a
  range it is merging (§10; built in D-280); `sim/balance.rs` (§10; Q30, Q39); `sim/scale.rs`, a node with
  many ranges that do not move, in its two forms (§12's rule on seeds, D-208).
- The devlog.

**Entry criterion.** Stage D's exit, with one exception (D-208). A pull request may land
before it that meets four conditions:

- it changes nothing that a scenario of Stages A to D does or decides: its code is new and
  unused there, or off by default, or a speed-up with the same verdicts;
- it moves no pinned trace hash;
- it conflicts with no open Stage D branch where `main` does not already, apart from the
  three files that are resolved by hand (CONTRIBUTING.md, "Several approved pull requests
  in one");
- nothing measured with it before Stage D's exit counts as evidence for Stage E's exit.

Stage D goes first wherever the two want the same review, the same place on GitHub, the
laptop or the same merge. Question 1 is answered (D-191, D-208).

**Exit criteria.**

- `sim/merge.rs`: the correct system passes every seed; per seed, (a) the correct
  coordinator refuses the first merge and completes the second; (b) traces
  `RangeMergeAborted` and a later `RangeUnfrozen`; (c) a request naming R reached node 2
  while its R was subsumed; (d) node 1 appended `MergeAbort` while it led L and no abort of
  the attempt took effect before its office ended; (e) in all three runs node 1 took
  office with `m` unapplied; the correct system appended neither `Merge` nor `MergeAbort`
  there before it had applied an entry of its own term; with the rule lifted node 1
  appended `MergeAbort` above `m` and the assertion on the rule failed; and in both `m`
  applied as a merge, with no `RangeUnfrozen` of the attempt; (f) a new leader of L took
  office with L `Merging` and no entry of the attempt after `MergeBegin` in L's log (§10).
  Shape (e)'s third run is under `UnfreezeBeforeAbortCommitted`, below.
- Shape (f)'s timing, measured, not argued: the per-seed assertion above holds on every
  seed of every tier that runs `sim/merge.rs`. If it does not, shape (d) is reworked to
  catch `MergeNotResumed` and (f) is dropped, with the reason in the merge's entry.
- SPEC §4's first exit criterion, "Linearizability holds across split/merge/rebalance
  under faults" (SPEC §4): every key linearizable on every seed of `sim/shard.rs` with
  splits, merges and moves, of `sim/balance.rs` at its tiers, and of `sim/split.rs`,
  `sim/merge.rs` and `sim/move.rs`; on each, every check it runs holds. `sim/shard.rs`,
  `sim/split.rs`, `sim/merge.rs` and `sim/move.rs` run checks 1 to 4 and 6 to 26 and the
  re-add window assertion. Where a run leaves a range with two voters on purpose, check 15
  has to name that change (D-285). `sim/balance.rs` runs what Q39 listed — the balance check,
  checks 7 to 26 and linearizability, not the timer check — and two things more:
  - the state of checks 1 to 4 that checks 11, 13 and 18 fold — check 1's map, check 2's
    replayed logs, check 3's configurations and check 4's applied index
    (SHARD.md:1248-1250, 1271-1272, 1312-1313) — which is those checks' own folds, so
    checks 1 to 4 are asserted with them. This follows from checks 11, 13 and 18 as §8
    defines them, not a widening of Q39's list, which excludes only the timer check;
  - the re-add window assertion, which Q26 asks on every sweep seed, and which Q39's list
    names since D-208. `sim/balance.rs` moves replicas off and back onto nodes, and so can
    draw a re-add, and there the assertion has something to find. This reading of Q26 is
    settled (D-208).
- SPEC §4's second, a 1 000-range cluster in simulation balanced within 10 % after node add
  and remove (SPEC §4): `sim/balance.rs`, a thousand ranges made by driver splits
  (Q18) on ten nodes, an eleventh added and a non-bootstrap node removed (Q9), under
  Phase 2's network faults with every crash restarted, passes the checks above, without the
  timer check (Q39), on every seed of every tier that runs it, and the balance check on every
  one of them that is scheduled uniformly, as every check about time is asked (§8, D-242).
  The folds can read such a run: a written one of 1 000 ranges takes both layers 0.2 s and
  took them 2.6 s. What `sim/raft.rs` asks once at the end still walks the whole trace for
  each range (D-248).
  The common rule's every tier does not apply to it. Its tiers are set by its measured
  cost within D-040's budget (Q30): it runs in CI, as D-011 requires of an exit criterion
  (DECISIONS.md:173-174), on the seed count its cost allows there, and at the gate, the
  premerge and the nightly on the counts its cost allows at each; the counts and the
  measured cost per seed are recorded in the rebalancer's entry beside the premerge
  figure. If its cost allows no seed in CI, that goes to the owner.
  Measured: a seed under faults takes up to 8 minutes of one core and 9.52 GB, so CI has
  one, a merge two, the night thirteen and the gate none, each alone on its machine (D-284).
- Measured before asserted (Q39): the subsume bound; the balance bound, set from the
  worst gap measured on the correct system plus a margin (Q30); the move counts and
  convergence that fix Q42's parameters.
- Q12's proof at 1 000 ranges, on `sim/balance.rs`'s correct runs. Pass: in every round
  that persists nothing, each ordered node pair carries at most one heartbeat frame and
  one response frame per tick, as §4 derives for frames drained whole
  (SHARD.md:482-490), counted over the rounds whose inbox drained each arriving frame
  whole; in rounds with persists, at most that plus the frames per later flush Stage B
  measured; and the step cost, measured again as Stage B measured it on the node as it
  stands at this stage, below the 20 µs an idle tick at 1 000 ranges allows. Recorded
  beside §4's computed figures: the frames and bytes per ordered node pair, from each
  record's frame length.
  The frames are asked on `sim/scale.rs`, whose ranges do not move: those of a tick off the
  wire, and those of a round off `NodeRound`, where one with persists may make one more for
  each of them (D-274).
- The equivalence test, each fold against the variant of this stage that trips it:
  check 11 against `MergeDivergentReplicas` and `MergeBeforeRightApplied`; check 12
  against `UnfreezeBeforeAbortCommitted`; check 18's merge clause against
  `MergeTakesLeftGeneration`; check 22's clause on a range that merges or is frozen against
  `ChangeWhileFrozen`, and its first-entry clause against the core's
  `ChangeBeforeFirstApply`; check 13's question for a range that has merged against
  `JoinWithoutTheMerge`; check 9's on the fence of a merge against `MergeWithoutTheFence`;
  the bound on a stall against `EndedRangeStandsInTheWay`; the balance check against
  `RebalancerIgnoresLeaders` (D-242); and check 19 as Stage C's question 2 settles. Of
  these, the folds on a merge are each held against a plain reading of their check over
  the whole run, which shares no code with them, and both have to break at the same
  record. The bound on a stall is read one way: the reading shows that the fold does not
  speak too early (D-285). Check 26 and the balance check have a second reading of their
  own. All other folds are compared with themselves over prefixes, and the bound on a
  frozen range has one reading.
- Every variant of Stages C and D still caught to its standard, and Phase 2's to Stage B's.
- The devlog written.

**Commits that move pinned hashes or schedules.** Merge, the rebalancer and the large
runs' records run in no Phase 2 scenario and in no scenario whose seeds Stages C and D
pinned, except `sim/shard.rs`, whose draws of merges move its schedule; that commit
re-audits its pins. A commit that changes a path the node shares with Phase 2's scenarios
says so and re-audits theirs.

**Buggy variants it must catch (8).**

- `MergeDivergentReplicas` — breaks SPEC §4's and §6's identical replica sets; caught by
  check 11 at the first `RangeMerged` on a node that holds both; `sim/merge.rs` (a);
  *every seed*.
- `MergeBeforeRightApplied` — breaks §6's wait for every replica of R and each node's own
  check; caught by check 11 (`right_applied` below `f`), and by linearizability on some
  seed where that node's L serves without writes R committed below `f` (§9);
  `sim/merge.rs` (b); *every seed*.
- `MergeTakesLeftGeneration` — breaks §1's and §6's max(g_L', g_R) + 1; caught by check 18
  at the merge's apply, check 10, and the meta convergence bound; `sim/merge.rs` (a);
  *every seed*.
- `ServeAfterSubsume` — breaks §6's rule that a subsumed range serves and applies nothing
  from `f`; caught by check 9, and by linearizability on some seed where a read through R
  returns a value L overwrote (§9); `sim/merge.rs` (c); *every seed*.
- `UnfreezeBeforeAbortCommitted` — breaks §6's rule that `Unfreeze` is proposed only once
  the abort has taken effect or its record has been read (Q24); caught by check 12's first
  clause in (d), and in (e)'s third run, where the unfreeze lands on node 2 or 3 while
  node 1 leads L. Check 12's second clause at node 1's apply of `m`, and check 10 and
  linearizability on the seeds where both R and the merged L then take right-span writes,
  are measured there (D-191); `sim/merge.rs` (d) and (e); *every seed*.
- `MergeNotResumed` — breaks §6's rule that a new leader of L finding L `Merging` completes
  or aborts; caught by the subsume bound (§8); `sim/merge.rs` (f); *every seed*.
- `ChangeWhileFrozen` — breaks §6's refusal of `Change` for a range merging or subsumed;
  caught by check 22's clause on that at the acceptance; `sim/merge/changed.rs`, *every
  seed*, and the sharded sweep's `Change` to a range it is merging, *rate*. Q23's refusal
  before a leader's first entry of its term is the core's, and a variant of the core lifts
  it, `ChangeBeforeFirstApply` (RAFT.md §5, D-285): caught by check 22's clause on that at the
  acceptance; `sim/merge/early.rs`, on a plain range and on one that is frozen while its new
  leader has yet to learn it, where no other rule holds the change back; *every seed*.
- `RebalancerIgnoresLeaders` — breaks SPEC §4's balance of range count and leader count;
  caught by the balance check (§8); `sim/balance.rs`; *rate*: the scenario does not
  assert per seed that leaders were left gathered where splits put them (Q21), so the
  catch is asserted at the tier its measured rate supports among the tiers that run
  `sim/balance.rs`.

**Issues.** Carries #44 (Q33): the rebalancer moves quarantined replicas off before any
other move, and a range with two quarantined replicas and no leader can neither elect nor
be moved, which stays the issue's and which the checks about time do not ask (§8). Carries
#45, #43 and #47 unchanged, and #21: merge batches will need to carry the session table
when #21 lands (Q11). The phase is done by D-011's definition (DECISIONS.md:173-174) only
once the owner tags and publishes it; the release notes of that release record 0.3.0's
format break (Q5, condition 3).

**DECISIONS.md entries.** Merge (Q24, Q25; Q27's exception for a merged L's snapshot;
Q26's R quarantine not taken), with the subsume bound as measured and shape (e)'s figures
under its own setting of the wait (D-191). The rebalancer (Q29 to Q33, Q42 with its
parameters as measured, Q8's drain, Q9), with `sim/balance.rs`'s tiers and cost per seed.
SPEC §4's exit criteria as measured, with Q30's balance bound and Q12's figures at 1 000
ranges.

**Every variant of §10, placed once.** The twenty-eight of §10's table are placed eight in
Stage C, twelve in Stage D and eight in Stage E, each in the stage where its catching
check and its named scenario first both exist; none is left unplaced. Outside that count,
each proposed before the code that needs it: the engine variants Stage A adds under
CONTRIBUTING.md's pair rule; the re-seed shape's variant (Stage B, question 3); a variant
for check 19, if Stage C's question 2 chooses one; and the re-add window assertion's variant
(Stage D, question 1), which §8 leaves to that stage. The five variants §9 also asserts
caught by linearizability are placed with their stages: `TrustStaleDescriptor` and
`ApplyIgnoresSpan` in C, `SplitNotAtomicWithDescriptor` in D, `ServeAfterSubsume` and
`MergeBeforeRightApplied` in E.

Each stage stops for review.

| Stage | Builds | Exit scenario(s) | §10 variants |
|---|---|---|---|
| A | RAFT.md corrected (Q1); span checkpoint and live install (Q2) first; `SimEnv`'s queue (Q16); the per-range stream method (Q13); #46; Q5's layout and format break; seek, range delete | the live install's crash test and its two-switch variant; `sim/engine.rs`; `sim/membership.rs` past the threshold; `sim/raft.rs`, `sim/quorum.rs` on the queue | 0 (one engine variant per primitive) |
| B | §4's node in `ananke-shard` with four static ranges per node (Q14, Q40, Q41); trace and checks 1–4 keyed by range; live installs; follower compaction; Q15's refusal and re-seed | `sim/raft.rs`, `sim/membership.rs`, sharded `sim/quorum.rs`; the re-seed shape; step cost, apply lag and follower log measured | 0 (Phase 2's 16 re-asserted; re-seed variant proposed) |
| C | descriptors, routing and `RangeMismatch` (Q10); bootstrap (Q7); root and meta (Q3, Q4); id blocks (Q17); split, placeholders, overlap rule (Q18–Q23, Q27) | `sim/shard.rs` with splits and `Fault::MetaReorder`; `sim/split.rs` (i), (ii) | 8 |
| D | node records (Q8); moves by joint consensus (§7); collection (Q27); the change guard (Q23); re-add window (Q26) | `sim/shard.rs` with moves, splits refused while the voters change, and re-adds; `sim/move.rs` (a)–(c); `sim/split.rs` (iii); `sim/collection.rs` | 12 (re-add variant proposed) |
| E | merge (Q24); the rebalancer (Q29–Q33, Q42); large runs (env 4–6); SPEC §4's exit criteria; devlog | `sim/merge.rs` (a)–(f); `sim/shard.rs` with merges; `sim/balance.rs` at its measured tiers; `sim/scale.rs` | 8 |

## 13. Decisions

The owner's answers to the questions this document proposed, approved on 2026-09-15, in
the proposal's numbering. Each is marked *load-bearing*, the owner's decision with any
amendment the owner made; *tunable*, approved as a block; or *answered by precedent*,
settled by a rule or entry that already exists. Each answer is stated as approved, with
its reason. None is a DECISIONS.md entry yet: each becomes one, or part of one, as the
stage that implements it lands, and an answer that changes SPEC §4 or RAFT.md supersedes
the text it changes with a forward pointer, as D-048 did (DECISIONS.md:3206). Issues #43
to #47 record what an answer does not accept silently or leaves for later.

**Q1. Phase 2's tag, and RAFT.md's drift.** _Tunable._ The tag is done (v0.3.0 on
0d30df5). The first Phase 3 commit corrects RAFT.md where it describes what the code
lacks (`Scan`, `VoteBeforePersist`, `ApplyNotAtomicWithIndex`, the frame's field order
`kind | from | term`, `src/read.rs`), with forward pointers as D-048 did, and SHARD.md's
stale "not tagged / unpublished" lines. Reason: Phase 2 was tagged on
2026-09-15, with `ananke-raft` at 0.3.0 (never published, D-322), so only the drift, which
has no entry, remains before code relies on RAFT.md. SHARD.md's stale lines were
corrected with the approval (the preamble).

**Q2. One engine per node.** _Load-bearing._ One engine per node. **Phase 3 entry
criterion:** the crash test that swaps a range's data into a running engine (the live
install: a span's keys removed and its tables added in one manifest switch, sequence
numbers above the live engine's) is written and green before any split code. Wrong if
that cannot be made crash-safe. Reason: split and merge are then one batch and move no
data, with one WAL and one memtable budget per node; one engine per replica would copy
data at every split and merge with no atomic primitive, and grow tasks, memory and fsync
streams with replicas (§4). The price is §11's storage items 3 to 6 and a loss that
refuses the whole node (Q15).

**Q3. The authority for a descriptor.** _Load-bearing._ The range's own descriptor copy
is the authority; the meta range is an index, merged by generation, resent until
acknowledged, repaired by each leader on taking office; a periodic repair is a later
parameter. Reason: the two copies cannot be atomic without a transaction spanning two
groups, and cross-shard atomic commit is Phase 4 (D-006); a meta that lags costs a
client a round trip, never a wrong answer (§3).

**Q4. Addressing levels.** _Tunable._ Range 0 the root and range 1 the meta range,
neither splitting in Phase 3; meta records keyed by end key; a partly overwritten record
cut in the same batch. Reason: SPEC's "range 0 is found via config, then meta range via
range 0" implies two groups (SPEC §4), and one meta range holds every record
Phase 3 makes (§1).

**Q5. The key layout.** _Load-bearing._ The new key layout, breaking 0.3.0's on-disk
format:

- system tenant 1 holds root and meta (and later Phase 5's catalog); user tenants from
  2, today's user data (tenant 1) moves to tenant 2;
- per-range Raft state under tenant 0 as a table per range:
  `0 / <range: u64 BE> / <purpose> / name`, so a replica's whole Raft state is one key
  interval;
- ranges may span tenants for now.

Conditions: (1) the on-disk format version is bumped; (2) a store in the old format is
refused at open with a clear error naming the format versions, never misread; (3) the
break is recorded in the implementing DECISIONS entry and in the release notes of the
release that ships it. Reason: a 0.x release with no users; correctness of the layout
outlives it. This replaces the proposal's ground, D-027's and D-043's that no store had
been released (DECISIONS.md:947-950, 2317-2320), which 0.3.0 ended. §1 and §11,
storage 1, carry the layout.

**Q6. What raises a generation.** _Load-bearing._ A generation is raised by splits,
merges and every committed membership change. Reason: replica sets are then ordered by
the same number clients and meta merge by, and check 14 can prove a removal committed
(§7, §8).

**Q7. Bootstrapping a fresh cluster.** _Tunable._ Every bootstrap node whose store is
fresh writes the identical initial state from configuration in one synced batch before
its tasks run; exactly three bootstrap nodes (the replication factor); a digest of the
bootstrap configuration recorded in range 0's initial state. **Not silently accepted:**
a bootstrap node whose disk was replaced looks fresh and can vote twice — issue #43. So no
node starts on an empty disk under an id that has been in use (RAFT.md §3, D-212).
Reason: SPEC finds range 0 through configuration and says no more; §7's one-for-one
moves never change a voter count, so the bootstrap nodes fix every range's replication
factor, and the digest puts the configuration every bootstrap node must share, which
the proposal left unchecked, into range 0's state (§2).

**Q8. Nodes: membership, removal, failure.** _Tunable._ Operator `AddNode`/`RemoveNode`
records in range 0 carrying node id and address; a node removed by draining (moving its
replicas off) before it stops, and the rebalancer says when it is empty (§7, D-277); no automatic
failure detection in Phase 3. Reason: SPEC's
exit criterion says "after node add/remove" (SPEC §4) and not how; liveness records
would bring failure detection into Phase 3 (§7).

**Q9. Placement of ranges 0 and 1.** _Tunable._ Ranges 0 and 1 fixed on the bootstrap
nodes; a bootstrap node is never removed; the exit criterion's add and remove use
non-bootstrap nodes. Reason: configuration is static and SPEC finds range 0 through it,
so moving range 0 or 1, or removing a bootstrap node, would need another way to find
range 0 (§2).

**Q10. Requests, `RangeMismatch`, retries.** _Load-bearing._ Every request carries
(range, generation); the span is checked at arrival (advisory), at a read's serving and
at apply (both safety); range ids are a fixed 8 bytes; `RangeMismatch` carries the
node's descriptors for the key; a write a replica answered `RangeMismatch` is resent
under a fresh sequence number that the history pairs with the original, and the leader
keeps (does not forget) its record of the original; one a node with no replica of the
range answered is resent under the same number, to the same range only, if every send of
that number so far was refused by such a node; otherwise, and when a replica refuses it
after such a node has, it sends nothing more, waits out its deadline for its outcome and
is abandoned as pending; with nothing to wait for, it is abandoned at once when the key
has moved or every server has refused it (§3, D-195). "Definite" is for the one delivery
refused: a duplicate of a write can reach any replica that an earlier send of the same
number went to, the leader that proposed it or a follower that answered it `NotLeader`,
after that replica applied a split. A refusal of it races the write's own outcome, so a
resend under a fresh number could apply the write twice. D-195 recorded that residual and
left it open (issue #327). §3's three rules close it: the proposer reads its record before
its span and does not refuse the copy, a refusal counts only from the last send's target,
and the write takes a fresh number only if every send went to the server that refused it
(D-249). A proposer that has lost its record is the one case left. A second one waits for
client sessions (D-195, issue #21): the network's late copy of a send, proposed
again by the server that send went to, which leads the range by then and has no record of
the write. It can be a replica that answered the send `NotLeader`; a node that had no
replica when it answered and holds the range since, as a voter does that had not applied a
split yet; or the replica that proposed the write, once it has lost its record by a
restart. A client still waiting on that replica can send the second copy itself: when the
replica, its lead lost too, answers a late copy `NotLeader`; when its node, the range lost
as well, refuses the copy, where nodes with no replica refused every other send too, or
answers `NotLeader` while the range is being created again; and when a `NotLeader` comes
late, one that the replica gave before it led or, before a node with no replica has
refused the write, one from any other server. Wherever the client is still waiting when
the write is proposed again, a `Cas` can answer that it failed though it took effect. So a
write that goes on past the refusal of a node with no replica can take effect twice, where
a client that stopped there would have applied it at most once. The hole the review found
— a refused write forgotten by the leader, resent, applied in R, then R merged back so a
delayed copy of the original applies again — is the same class as seed 42's
duplicate-proposal bug (D-026, DECISIONS.md:872-876), and the implementing entry says so.
Reason: a receipt check alone lets a split miss proposals in flight, and the apply check
makes `RangeMismatch` definite; a fresh `seq` with the original's record kept answers the
resend without letting a copy of the original apply twice (§3, §9).

**Q11. Client sessions in Phase 3.** _Answered by precedent._ No client sessions in
Phase 3 (CONTRIBUTING.md: never widen scope inside a phase; D-026). A write with no answer
is abandoned as pending; issue #21 stays before Phase 4. The per-range layout leaves room
for a later session table, so #21 adds keys and moves none; split and merge batches will
need to carry it when #21 lands.

**Q12. Heartbeats.** _Load-bearing._ Batching per peer only, proven at 1 000 ranges.
**10 000 ranges is an explicit non-goal of Phase 3**, not a paper claim: SPEC §4 is
amended to say so, with the reason — at 10 000 ranges on ten idle nodes batching alone
carries about 135 MB/s over the cluster and steps each node's cores about 500 000 times
a second, figures derived from today's constants in §4, not measured. Coalescing and
quiescence get their own decision in a later phase; no lease or check-quorum redesign
inside Phase 3. Reason: both coalescing and quiescence touch the lease's per-request
promise (RAFT.md §1, D-028) and check quorum's per-follower counting (D-049), whose
arguments are made for one group.

**Q13. A seed per range.** _Tunable._ A named stream per node and range,
`n{id}/r{range}/protocol`, through a new `Environment` method (derived stream in
`SimEnv`, OS entropy in `RealEnv`), decided before the stage that first pins Phase 3
seeds. Reason: core seeds drawn from the node's protocol stream would let a split move
every later range's election timeouts, against D-017's purpose (DECISIONS.md:336-341).

**Q14. Tasks, inbox and streams on a node.** _Load-bearing._ One apply task per node,
applying every range's entries, snapshot takes and structural batches one at a time. After
a take each range has up to four of its waiting jobs done before the next take (D-278). If
too slow: several ranges' ready applies grouped into one synced batch inside that task,
never more tasks. Tunable: one inbox per node bounded in bytes with constant- or
log-time admission; per-node caps on streams received and assembled (one assembly per
(range, sender)); no per-node cap on streams sent that would stop a leader feeding all
of a range's designated followers at once. Reason: one range's take then stalls every
range's applies on the node, since applies wait behind a take (D-036,
RAFT.md:177-181), a cost this answer accepts for one take and not for several in a row, as
a node is asked for them when many ranges that it leads get a new voter at once (D-278).
How long the take of a large range may stall the node is open. An inbox whose
capacity grows with ranges needs admission that does not scan the queue (§11, raft
item 11), and D-043 streams to every designated follower at once.

**Q15. A loss in a shared engine.** _Load-bearing._ Refuse the whole node on a loss in
its shared engine. Re-seed into a fresh engine in a new directory beside the refused one
(which stays marked lost and quiesced), opened at once. Ranges 0 and 1 are made in it, and
every user range comes back by a snapshot that brings its descriptor, installed live as its
stream completes (D-225). Each replica has a durable refused mark in the new engine before it
serves, and the new directory is marked whole after those of ranges 0 and 1, without which no
start opens it (#99, D-212).
Issue #45 records the "wrong if": revisit whole-node refusal if losses
in a shared engine turn out to be mostly attributable table drops. Reason: lost log
records cannot be attributed to ranges, so refusal per range is not safe in general
(D-022, D-044); the cost is that every re-seeded replica is quarantined (D-035), which
Q33's moves and issue #44 take up (§4, §11 storage 8), and that each range's leader appends
one entry, a fence, before it counts the re-seeded replica (RAFT.md §1, D-212).

**Q16. A bounded queue per destination in `SimEnv`.** _Tunable._ Add a bounded,
drop-oldest queue per (sending socket, destination) to `SimEnv` as a simulator model,
traced `MessageDropped` with a queue-full reason, capacity a `SimConfig` setting
defaulting to `RealEnv`'s 1 024, filled against a modelled per-link drain rate; landed
before batching puts many ranges on one socket; every pinned hash moved once in one
commit and pinned seeds re-audited. Reason: D-015 states a bound per destination and
only `RealEnv` implements it, so with many ranges on one socket the sweep would not see
the drops a real node takes (§11, env 3).

**Q17. Allocating range ids.** _Load-bearing._ Range ids from a never-reused u64 counter
in range 0, **allocated in blocks leased to each node**: a split takes the next id from
its node's block with no write to range 0; range 0's availability gates refilling a
block, not performing a split. An id taken and never used is a harmless gap. (The block
size and the refill threshold are tunable.) Reason: the proposal's compare-and-set in
range 0 before every split would make every split wait on range 0; leased blocks keep
ids one fixed-width counter without that wait (§5).

**Q18. What splits, where.** _Tunable._ Splits by operator command and the sweep's
driver only; the balance scenario makes its ranges by driver splits; size-triggered
splits wait for the span size estimate. Reason: SPEC says a leader "proposes split at
key `k`" and not why or which `k`, and the engine has no size of a span (§11,
storage 7).

**Q19. Which half keeps the parent's id.** _Tunable._ The left half keeps P's id and
Raft group; the right half takes the new id. Reason: as CockroachDB's does; it decides
whose meta record and whose client caches stay right.

**Q20. The right half's starting term and floor.** _Tunable._ The right half starts at
current term 1, no vote, floor `(s, 1)` — keeping SPEC's "term 1" with no superseding
entry (differs from the draft's (a), which took both from the split entry's term).
Reason: a floor at `(s, t_s)` under current term 1 is a state no Raft server reaches,
while `(s, 1)` under term 1 is one, and it keeps SPEC §4's words without the
floor of term 0 above index 0 that no code path has been read for (§5).

**Q21. The right half's first election.** _Tunable._ The replica of R on the node whose
P replica led at the split's apply starts its pre-vote at once and repeats it every
heartbeat interval until it hears from a leader of R or its own timer fires; the others
wait for their timers. Reason: timers alone leave R's keys unavailable for 100 to 200 ms
after every split, and the first pre-vote usually meets placeholders (Q22), since the
other replicas learn that `s` committed up to a heartbeat interval after the leader
applies it; a pre-vote changes no term, so a repeat disturbs nothing (§5).

**Q22. Uninitialised replicas.** _Load-bearing._ Placeholders grant no vote or pre-vote
and acknowledge nothing; they answer AppendEntries as a refused server does (hint 1, echo
0, incarnation 0), counted for nothing in lease or read-index rounds and for check
quorum only as D-049 counts a refused server. Its own DECISIONS entry, departing from
D-033 for placeholders. Reason: D-033's "usual rules" (RAFT.md:163-168) were written for
a server with a store, and a placeholder has none to hold a vote; a silent placeholder is
never designated for a snapshot (core.rs:1446-1455, 1930-1937, 2071), and the refused
server's answer designates it (§5).

**Q23. Splits, merges and configuration changes together.** _Load-bearing._ The strict
rules: a split refused at proposal while a change is catching up and at apply while the
configuration at or below the split index is joint; a replica that is not a voter of P
at `s` creates no R and range-deletes the right span; a leader accepts no `Change` before
it has applied its own term's first entry, nor from its proposal of `MergeBegin`, nor for
a range that is merging or subsumed. Reason: every descriptor stays a plain committed
voter set, which can be loosened later but not easily tightened.

**Q24. The merge protocol.** _Load-bearing._ The draft's merge protocol: L's leader
coordinates; waits for every replica of R at `f`; abort and unfreeze; attempts named by
`MergeBegin`'s index `h`, re-checked at apply; `Unfreeze` proposed only on the abort's
effect or on reading its durable record; no `Merge` or `MergeAbort` proposed before the
leader has applied an entry of its own term, and no abort after its own `Merge` in that
term (D-208); both a new leader of L and R's leader after a bound may unfreeze, and R's
leader asks again as long as R is frozen; the merge goes on only with the R that was
frozen, read as it stands after the freeze (D-208); range commands resent; a replica
lacking R at `f` stalls without refusing its node; L's pre-merge snapshot not streamed
after the merge; the operator or the scenario makes replica sets equal before a merge
(D-208). Reason: SPEC says "two-phase with a subsume command" and no more; each rule
closes a case §6 works through, among them a `Merge` earlier in L's log than an abort,
which an unfreeze on the abort's mere commit would defeat, and which the rule on when a
coordinator may propose keeps from arising.

**Q25. What merges.** _Tunable._ Merges by operator command and the sweep's driver only.
Reason: SPEC is silent and the balance criterion needs no merge.

**Q26. Replica identity and per-replica state.** _Load-bearing._ A replica is (range,
node); `ServerId` stays the node; a replica must be collected before its range is added
back to that node; incarnation (drawn fresh at every creation) and quarantine are per
replica; **a split does not copy P's quarantine to R** (differs from the draft), **except
where P's replica is quarantined** (D-130); a merge does not take R's. **The "wrong if" is a named sweep assertion**, not prose: on every
sweep seed, no leader's `matched` for a re-added replica is ever set from an answer
stamped with the collected replica's incarnation (D-042's one-message window on a
re-add), asserted and pinned when a seed reaches the shape (§8, the re-add window). A
replica that comes back is the same identity with a fresh incarnation, so it comes back at
or above its removal, with the term and the vote of the one before it, and the design is
wrong too if a replica is made below its removal (§5, §8 check 23; D-211). Reason: in
Phase 3 removing and re-adding a replica on one node is a normal move, and Q15 re-seeds each replica of a
refused node from its own leader, so incarnation and quarantine must be per replica; R
is a new group, none of whose votes a re-seed of P before the split can have lost (§5).
A re-seed after the split can have lost them, and the apply that replays the split cannot
tell, so a replica of R made on a quarantined replica of P takes its quarantine (D-130, the
owner's ruling of 2026-11-09 on #175).

**Q27. Collecting removed replicas, and the overlap rule.** _Load-bearing._ A replica
collects itself only on a descriptor at a higher generation that excludes its node, or
on its own where that already excludes it (D-166), or, where its range was merged, on
the second proof of D-208 (§6); an install overlapping an initialised replica is refused
with a new `Overlaps` answer; the leader streams again after a minimum election timeout,
from a fresh take only if its checkpoint predates the range's last split or merge; a
snapshot of a merged L at or above `m` replaces the R it merged, and so does one of any
other range that holds R's start key at a higher generation, unless R is frozen, the
node's own initialised L is below `h` or `Merging` with it, and the same snapshot does
not replace that L too (§6, D-208, D-272). The leader answers a collector after a round and
never by its lease, and the node keeps a mark of the range for good, below which it
takes no state of it (§5, §7; D-211): a late message has no bound on its age. Trigger:
after ten maximum election timeouts with no message from a leader of its range, the
replica asks the voters that meta names for the range (measured, D-234), and after one
where it stands in the way of a new replica (D-255). Meta
names no leader, and of those voters only the range's leader answers (D-166); a replica
silent that long finds its range's leader only through meta. Reason: D-029 leaves
removed servers "never told to shut down" (DECISIONS.md:1157-1159), a replica emptied
before its removal commits forgets what it had promised (§7), and without the overlap
rule a lagging replica of P writes right-half keys over the newer state R's snapshot put
there (§5).

**Q28. "Caught up" for a move.** _Answered by precedent._ "Caught up" for a move is
D-029's round as built (RAFT.md:153-156): a snapshot-fed learner counts once an append
after its install succeeds within a round; no applied-index or install gate. In a range
that has merged another one the learner has applied the last merge first (§7, D-208). On
an engine that a re-seed built it does not count before it has its leader's word that
the loss is settled (RAFT.md §1, D-212).

**Q29. Where the rebalancer runs.** _Tunable._ The rebalancer runs on the node whose
replica of range 0 leads, for as long as it leads; a new leader's rebalancer begins nothing
until it has heard from a leader of every range, or for 4 s, and treats moves it did not start
as in flight until the range's leader says that no change is and gives its descriptor (D-269).
What it remembers ends with the lead, and it traces the moves that are then open abandoned
(D-265). A leader transfer that
it did not ask for counts as under way for two minimum election timeouts after it first saw
it, and its range is then left alone for five rounds (D-257). Reason: SPEC's
"leaseholder-elected node" names a lease
the tree does not define, and two rebalancers at once cost liveness, not safety, since
one change is in flight per group (D-029, DECISIONS.md:1099-1104).

**Q30. The rebalancer's goal, and SPEC's 10 %.** _Tunable._ Each node's replica count and
leader count, separately, within 10 % of their means over the nodes that are registered, not
removed and not re-seeded; asserted in a window after the add and in one after the remove,
each a bound after the later of that change and the end of the last fault (§8, D-242), the
bound set from the worst gap measured on the correct system plus margin; ten nodes, adding an eleventh and
removing a non-bootstrap node; Phase 2's network faults with every crash restarted; at
most four moves across the cluster, two per node (D-265) and one per range at once; tier chosen
by measured cost within D-040's budget. Reason: SPEC §4 gives the number and nothing else, and a
bound the correct system has not been measured against checks nothing (D-039).

**Q31. What the rebalancer reads.** _Tunable._ The voters of each range from meta; which
replicas each node holds, which of them lead and which are quarantined, asked of the node and
answered from memory; a move's completion read from the moved range's leader. Reason: SPEC is
silent; meta lags by one update at most, and an answer from memory puts no write on any Raft
group (§7). A node answers with the ranges' ids and not with counts, since the policy has to
name a range that a node leads (D-246).

**Q32. The replication factor.** _Tunable._ Three replicas for every range, three
bootstrap nodes. Reason: no document named one; Phase 2's scenarios run three and five
servers, and check 15 needs a number.

**Q33. Quarantined replicas.** _Tunable._ Move quarantined replicas off, one per range at
a time, before any balancing move; each node's quarantined replicas counted apart. **Not
silently accepted:** a range with two quarantined replicas and no leader cannot elect and
cannot be moved — issue #44. Reason: D-035 rejected replacing a quarantined server for
want of machinery Phase 3 has (DECISIONS.md:1522-1524), and with Q15's whole-node
refusal about 67 of 1 000 ranges have one replica that can vote once two nodes have each
lost a table (§4).

**Q34. Membership changes and snapshots on one schedule.** _Tunable._ Extend
`sim/membership.rs` past the snapshot threshold before `sim/move.rs`; file it as an
issue first (the rule against widening a phase) — issue #46. Reason: the membership
scenario never crosses the snapshot threshold (OVERNIGHT.md:188-191), and a moved replica
is usually fed by snapshot, so a bug in the interaction should show on one group before
it shows inside sharding (§7).

**Q35. `Scan` in Phase 3.** _Tunable._ No scan in Phase 3; `Scan` and its check removed
from RAFT.md §4 in Q1's correction, pointing at SPEC §6. Reason: a cross-range scan has
no linearizable form without transactions (§9), and SPEC puts distributed scans in
Phase 5 (SPEC §6).

**Q36. Meta lookups in the history.** _Tunable._ Meta lookups stay out of the
linearizability history. Reason: the meta range's state machine is a maximum by
generation, not a register (§1), so the search would need a second model, and check 16
and the meta convergence bound hold meta to account (§8, §9).

**Q37. Where Phase 3's variants live.** _Tunable._ A variant set of the range layer's
own, in `ananke-shard`, carried beside `ananke-raft`'s unchanged `Variants(u32)`; Phase 2
variants re-asserted on the new node keep their bits. Reason: §10's twenty-eight beside
sixteen bits used would pass the width D-045 fixed "before the width is a decision to
revisit" (DECISIONS.md:2704-2705), and `ananke-raft` never names a range (Q40).

**Q38. The stale-descriptor variant.** _Tunable._ Ship both `TrustStaleDescriptor` and
`ClientIgnoresMismatch`. Reason: the owner's request names the client, while §3 makes a
client's staleness harmless unless a server trusts it, so the rule whose breach reaches
linearizability is the server's and the owner's named case is the client's (§10).

**Q39. Scenarios, faults, bounds and cost.** _Tunable._ Five nodes in the sharded sweep,
three of them bootstrap nodes; directed scenarios take the fault subsets they need; every
bound and hold measured on the correct system before it is asserted; Phase 2 variants
re-asserted at the tier each uses today; `sim/balance.rs` records without payloads or
polls, raises its record cap, runs the balance check, checks 7-24, linearizability and the
re-add window assertion (D-208) but not the timer check; the
`GcBeforeRemovalCommitted`-to-a-client shape filed as an issue rather than built — issue
#47; seed shares sized so premerge stays near fifteen minutes. Reason: premerge is meant
to take about a quarter of an hour (D-040, DECISIONS.md:1735-1738), and cost is a
constraint the owner has enforced: the adoption storm was cut to one seed in four when it
took premerge from about thirteen minutes to forty (DECISIONS.md:1896-1913).

**Q40. Crate boundaries.** _Tunable._ `ananke-shard` holds §4's node (tasks, round, batch
frames, inbox), descriptors, split and merge, the meta state machine, the rebalancer, the
range client, checks 7-24 and the range variants; `ananke-raft` keeps the core, codec,
store (parameterised by a key prefix), snapshots, refusal and adoption, checks 1-4 over a
generic group key, and its Phase 2 variants; it never names a descriptor or span.
Reason: the crate does not exist yet, `run` in node.rs today is both the tasks and the
group, and BOOTSTRAP_PROMPT.md:75 gives `ananke-shard` "Range management, multi-raft".

**Q41. The node's `raft` task and its round.** _Load-bearing._ One `raft` task per node.
In each round, flush before the sync every send RAFT.md §3 already lets leave early
(those preceding a core's Persist, and all sends of a core that persisted nothing);
submit the round's persists together so group commit syncs them once; flush each
persisting core's later sends when its own persist resolves and step that core no
further until then; snapshot chunks stay unbatched on the snapshot task's socket. This
keeps RAFT.md §3's and D-026's per-core order with no superseding entry. Reason: the
proposal's merged persist would have held every send of a round, those of cores that
persisted nothing included, behind every group's persist, putting one sync's latency on
every co-hosted range's heartbeats and superseding RAFT.md §3's order (RAFT.md:562-564;
DECISIONS.md:831-834); chunks batched with heartbeats would lose small messages with
large ones under a frame-length limit (§4, §10). Keeping that order covers every output
that follows a core's `Persist`, not only its sends: its `Apply`, `ReadReady` and
`ReadDropped`, snapshot actions and trace events also wait for that core's own persist,
as `execute` makes them wait today ([node.rs:2447–2559][single-group-outputs]), and the core's messages and
ticks are held until then (§4).

**Q42. How the rebalancer chooses a move.** _Tunable._ Start with §7's policy
(most-loaded to least-loaded node if they differ by at least two, lowest id first among
equals, one leader transfer in the same step, quarantine moves and then drains first; no
random tie-break, D-241; a leader through other nodes where none goes straight, D-265), each
choice open until `sim/balance.rs` has measured move counts
and convergence. Reason: SPEC names what is balanced, range count
and leader count (SPEC §4), and not how, and the greedy pairing is one policy
among several whose move counts and convergence times nobody has measured (§7). The first
figures, of 118 ranges on six nodes, stand in D-283, with what is still a guess.

### Decided after the approvals (2026-09-15)

Bringing the body into line with §13's answers took six choices the answers did not
make. The owner answered them on 2026-09-15; each is decided as follows, and the body
states it.

- **Q17's lease rules (§5), approved as written.** A block is granted by one apply in
  range 0 that advances the counter past it and records the block and the node's run
  nonce in the node's lease record; a node adopts only a block granted to its current
  run; its position in a block is kept in memory only, so a restart abandons the rest and
  leaves a harmless gap. Durability per id would buy density nothing needs. **Range ids
  are unique, but neither dense nor ordered by creation, and no consumer may build on
  either.** Still unsettled, and Stage C's question 1: what a split does when its node's
  block is exhausted and range 0 cannot refill it.
- **`IdBlockResumed` (§10), approved, with its "wrong if" as a check.** Its test fails,
  naming the variant and saying that the sharded sweep does not reach it, if the variant
  is caught on no seed at a tier that runs it; the fix is then a directed shape, never a
  silent pass. No variant ships uncaught (as D-042 put it for Phase 2's variants, "a
  variant the sweep does not catch is a hole in the sweep to be named, not a test to be
  skipped", DECISIONS.md:2030-2032).
- **Q26's and Q10's trace additions (§8, §9, §11), approved.** `RaftMatchStarted`,
  `incarnation` on `RangeRemoved` and `invoked` on `ClientSend` are recorded by the
  system that decides them, so the checker does not reconstruct them: D-047's lesson.
  A replica's incarnation is drawn at its creation from the node's generator.
- **`sim/merge.rs` shape (f) and four nodes (§10), approved on a measured condition.** The
  timing argument is measured, not argued: Stage E's exit shows shape (f) producing a new
  leader of L that takes office with L `Merging` and no entry of the attempt after
  `MergeBegin`, on every seed at its tier. If it does not, shape (d) is reworked to catch
  `MergeNotResumed` instead, and (f) is dropped. Shape (e)'s wait bound stays Stage E's
  question 1, which D-191 and D-208 answer.
- **Missed ticks (§4), approved as built.** A core held on its own persist steps every
  tick it missed once the persist resolves, in order, none collapsed. Collapsing ticks
  would change the protocol's timing to save cost. Stage B measures the replay burst; if
  it breaks the tick budget at 1 000 ranges, that is a scheduling decision then, with its
  own DECISIONS.md entry.
- **Q27's trigger: the leader meta names.** A removed replica that has heard from no leader
  of its range for ten maximum election timeouts asks the leader meta names for the range.
  "Its range's leader", the approval's wording, and "the leader meta names" coincide in
  practice: a replica silent that long can find its range's leader only through meta. The
  implementing entry (Stage D) says so. As built, meta names a range's voters and no leader.
  The replica asks each of them, and only the leader answers (D-166). One that stands in
  the way of a new replica asks much sooner (D-255).

[raft-check-quorum]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L375-L389
[raft-snapshot-fed]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L338-L346
[raft-installed-without-switching]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L288-L290
[raft-step-down]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L375-L378
[raft-leader-compaction]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L338-L339
[raft-staged-install]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L291-L313
[raft-snapshot-repair]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L291-L299
[single-group-socket]: https://github.com/pchrysostomou/ananke/blob/6baa99c786ce4da601c490abdd04d7c2f1c4c4aa/crates/ananke-raft/src/node.rs#L689-L697
[single-group-core]: https://github.com/pchrysostomou/ananke/blob/6baa99c786ce4da601c490abdd04d7c2f1c4c4aa/crates/ananke-raft/src/node.rs#L876-L890
[single-group-ticker]: https://github.com/pchrysostomou/ananke/blob/6baa99c786ce4da601c490abdd04d7c2f1c4c4aa/crates/ananke-raft/src/node.rs#L1032-L1044
[single-group-outputs]: https://github.com/pchrysostomou/ananke/blob/6baa99c786ce4da601c490abdd04d7c2f1c4c4aa/crates/ananke-raft/src/node.rs#L2447-L2559
[raft-stream-restart]: https://github.com/pchrysostomou/ananke/blob/b65e193432930c977522b731bd48495d0127e521/docs/RAFT.md?plain=1#L231-L235

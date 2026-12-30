# Releases

What each release changes for whoever uses it. Why it was built so is in [docs/DECISIONS.md](docs/DECISIONS.md), and the
story of each phase in its [devlog](docs/devlog).

## The next release

What has changed since 0.4.0. It has no number yet, and it is not published.

### What is mended

- An error of the disk while the engine writes a table, while a snapshot is installed or while an entry is applied ends
  the server, and `run` returns that error. Up to 0.4.0 it went on. After a failed apply it led and answered nobody
  ([#432](https://github.com/pchrysostomou/ananke/issues/432)), and after a failed flush it kept every write in the log and in memory alone
  ([#455](https://github.com/pchrysostomou/ananke/issues/455), [#55](https://github.com/pchrysostomou/ananke/issues/55)). Its next start goes on from
  the log. `run` returns an error of the server's socket too. Your program has to end its process then, since tasks of
  the server live on (D-294).
- A program that uses `ananke-storage` alone can give `Engine::on_failure` a function, which the engine calls once when
  it cannot go on (D-294).
- A server of `ananke-raft` alone ends at a start where an error of its disk leaves open which store is in force, and
  no longer goes on with one of them ([#435](https://github.com/pchrysostomou/ananke/issues/435), D-293).
- A node with ranges refuses a read while as many of that range wait as its setting `reads_outstanding` allows. The
  answer is `NotLeader` without a hint: ask again later. Up to 0.4.0 it kept each of them, however many they were, and
  said in its trace that it had failed ([#448](https://github.com/pchrysostomou/ananke/issues/448), D-295). So look at your
  number again: it has to be more than the reads that your clients have in flight at once. Where a snapshot replaces a
  replica that leads its range, the reads that wait on it get the same answer. Before, they got none.

What stays: a leader whose only follower that could confirm a read is down answers none until that one is back, but for
those that it refuses.

## 0.4.0: many ranges on one cluster

This release ends Phase 3. Up to 0.3.0 the key-value store was one Raft group. Now the keyspace is cut into ranges, each
with a Raft group of its own, and a node holds many of them on one socket, one ticker and one storage engine. It is a
library: no program in it starts such a node yet, and such a node has run in the simulator only.

The crates are `ananke-env`, `ananke-storage`, `ananke-raft`, `ananke-shard` (its first version) and `ananke`, which
holds the name and has no code. They depend on each other at 0.4.

### Before you update

**A Raft store of 0.3.0 does not open.** The layout of the keys has changed: a range's Raft state has a table of its own,
and user data has moved from tenant 1 to tenant 2. The format has the number 2 now, in a file `RAFT-FORMAT`, which 0.3.0
did not write. A server of this release that finds a store without it refuses to open it, names both formats, and changes
nothing in it (D-059). There is no migration, and an older server must not be started on a new store. What is in a 0.3.0
store can be read with 0.3.0 only: read it there, and write it to a new cluster.

**A store of `ananke-storage` alone**, from 0.2.0 or 0.3.0, opens as it is. Copy it before this release opens it for the
first time, since there is no way back: 0.2.0 loses the log of any later release without an error. If your program sets
`refuse_log_damage`, one case needs a step of yours. The log of 0.2.0 cannot tell a damaged length from a write that a
crash cut short, so the open refuses a store that ends in such a write. Copy the store, and open it once without that
option. That open cuts the log where reading stops and deletes what stands behind it (D-288).

**0.3.0 has a fault here, which this release mends** ([#445](https://github.com/pchrysostomou/ananke/issues/445)). It
loses the log of a store that 0.2.0 wrote, and with it every write that is in no table yet, without an error. Whoever has
such a store goes from 0.2.0 to this release, not by way of 0.3.0. Where it has to be 0.3.0, open the store with 0.2.0,
make a checkpoint, and open that. What 0.3.0 has already cut off is gone; this release does not bring it back.

**Do not mix builds in one cluster.** A node skips an entry of the log that its build cannot read. It reports no error, and
its data then differs from the others' ([#409](https://github.com/pchrysostomou/ananke/issues/409); D-240, D-259, D-277).
No 0.3.0 server can join a cluster of this release, so this matters to whoever ran a build from between the two. There,
every node has to have this release before the first merge is asked for, before the first command that takes a node out
or takes it back in, and before the first client that names a range's generation in its writes.

### What is new

- **Ranges.** The descriptors of all ranges lie in a range of their own, which is replicated as well. Clients keep what
  they have read there, and ask again when a server tells them that it has the range no more.
- **Split.** A range is cut in two at a key, on request.
- **Move.** A replica goes from one node to another by joint consensus: the new server catches up first, and only then
  does the old one leave. A move that comes to nothing is given up within a bound and can be asked for again.
- **Merge.** Two neighbours whose replicas are on the same nodes become one range, on request. The right one takes no reads and no
  writes while the merge is under way.
- **A rebalancer** on the node that leads the first range evens out replicas and leaders, empties a node that an
  operator takes out, and replaces the replicas of a store that was lost. It runs only if your program sets `rebalance`,
  on every node.
- **A split or a merge does not make a write take effect twice, but for the case of #21, below.** A client that hears that
  its server has the range no more may take a new number for its write only where the refusal is final, and only if it sent
  that write to no other server (D-249, D-267).
- **A loss of power no longer costs a store that is in use.** An open does not go by what a crash can still take, and does
  not take a torn record that was never synced for a damaged disk (D-266, D-275). One case is left, in a server's very
  first start (#431, below).

All of it is tested in the simulator, under lost, doubled and late messages, cuts, crashes, damaged disks and wrong
clocks. A cluster of 1,000 ranges on ten nodes gets an eleventh and then loses one while the network fails and nodes crash,
and each time every node is back within 10 % of its share of replicas and leaders (D-284).

### Known, and open

These can give wrong data, each in a rare case:

- A server that starts on an empty disk, under an id that the cluster knows, takes itself for a new one. It can vote twice,
  or for a leader that lacks acknowledged writes ([#43](https://github.com/pchrysostomou/ananke/issues/43)). Never start a
  server so. An empty directory where a disk is not mounted looks the same to it, so see that the disk is there before it
  starts. Give a server whose disk is gone a new id, and take the old one out. One of the first three nodes cannot be
  taken out yet, since the cluster's own two ranges stay on those three. If its disk is gone, the cluster goes on without
  it, but not without a second of the three (#426, below).
- An older copy of a server's disk does the same harm ([#43](https://github.com/pchrysostomou/ananke/issues/43)), be it a
  backup or an earlier snapshot of a virtual machine. The server has forgotten what it acknowledged since, and nothing
  notices. Never let it go on from such a copy, and treat it as one whose disk is gone. Copies of all servers fit together
  only if none of them ran while the copies were made.
- A write can take effect twice ([#21](https://github.com/pchrysostomou/ananke/issues/21)). A server remembers in its own
  memory alone which writes it has taken. So a copy that comes late, after a restart or at another server, can be taken for
  a new write, or be refused although the write was done. A client that hears nothing of a write must not send it again,
  under any number: it may have taken effect, or may do so yet.
- A leader whose machine was suspended can answer a read by a lease that ran out meanwhile, and so give an old value
  ([#356](https://github.com/pchrysostomou/ananke/issues/356)). Do not suspend the machine of a running node, and do not
  pause it or take a snapshot of it where it is a virtual one.
- A server of `ananke-raft` alone passes over two errors of its disk at a start, and an old copy of the data can then
  come back over newer writes ([#435](https://github.com/pchrysostomou/ananke/issues/435)). One is a failed sync, after
  a kill between two steps and before a loss of power. The other takes less: a snapshot that has arrived whole cannot be
  listed once, the server goes on with its older store, and a later start puts the snapshot over what was written since.
- `ananke-storage`, on a disk that says that it has synced and has not: a loss of power can take an acknowledged write, and
  the open does not report it ([#61](https://github.com/pchrysostomou/ananke/issues/61)). It was seen once, in 30,000 runs
  of September.

These can keep a range, or a server, from answering. None of them deletes what was written. But where two of three stores
are lost, a write that only those two had is gone with them, so keep the damaged disks:

- A server goes on leading after an apply that fails, and answers no more. On a node with ranges this holds for that one
  range ([#432](https://github.com/pchrysostomou/ananke/issues/432)).
- A leader whose only follower that could confirm a read is down answers no read until that one is back, and keeps those
  that come, however many they are. Once more of one range wait than your program's setting `reads_outstanding` allows,
  its server says in its trace that it has failed, and goes on all the same
  ([#448](https://github.com/pchrysostomou/ananke/issues/448)).
- A store that its server finds damaged at a start is filled again from the others, and never votes again
  ([#457](https://github.com/pchrysostomou/ananke/issues/457)). In a cluster of three nodes each range then needs both
  others: while one of them is away, it has no leader or answers no read. A server on an empty disk is not this case: it
  does vote (#43, above).
- With the stores of two of the first three nodes lost, no client can look up a range
  ([#426](https://github.com/pchrysostomou/ananke/issues/426)).
- A range with no leader, two of whose three replicas have lost their data, cannot be moved or repaired
  ([#44](https://github.com/pchrysostomou/ananke/issues/44)).
- After two lost stores, a move that an operator asks for can leave a range without a leader for good
  ([#369](https://github.com/pchrysostomou/ananke/issues/369)). Let the rebalancer replace the lost replicas first.
- One node applies one entry at a time, for all its ranges, so a start with a thousand ranges keeps clients waiting
  ([#427](https://github.com/pchrysostomou/ananke/issues/427)).
- A server of `ananke-raft` alone that loses power in its very first start can take its new store for a lost one, and waits
  for a snapshot ([#431](https://github.com/pchrysostomou/ananke/issues/431)). If this happens to two of three servers, the
  new cluster never comes up. Only if it has never answered a client: delete the directories of all its servers, and
  start again.
- `ananke-storage`: after a failed write in a flush or a compaction the engine flushes no more until it is opened again. It
  still takes writes, and its log and its memory grow ([#55](https://github.com/pchrysostomou/ananke/issues/55)). A server
  on top of it does not notice ([#455](https://github.com/pchrysostomou/ananke/issues/455)).
- `ananke-storage`: a memtable that is full waits in a queue until it is written to the disk, and the queue has no bound.
  Where writes come faster than the disk takes them, for long enough, memory grows until the process ends
  ([#456](https://github.com/pchrysostomou/ananke/issues/456)). The log has what was acknowledged.
- Where 64 entries of one range that follow each other are larger than 16 MiB together, their leader cannot send them, and
  the range can stand still until another server leads, as after a stop of that one
  ([#454](https://github.com/pchrysostomou/ananke/issues/454)). Keep each write under 250 KiB: its key and its value
  together, and for a compare-and-set the expected value as well.

And these are limits:

- A node that was called empty can still get a replica that was asked for before
  ([#446](https://github.com/pchrysostomou/ananke/issues/446)). Look again before you stop it.
- Nothing asks for a split or a merge by itself: an operator or a program has to.
- Ten thousand ranges on one cluster are no aim of this release.
- No program in this release starts a node with ranges. Such a node has run in the simulator only, and in no production.
  On real files the tests run the storage engine and the stores of older releases.

## Before 0.4.0

There were no notes. The tags `v0.1.0`, `v0.2.0` and `v0.3.0` say what each brought: the runtime and the simulator, the
storage engine, and Raft.

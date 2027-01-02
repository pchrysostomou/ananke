# Releases

What each release changes for whoever uses it. Why it was built so is in [docs/DECISIONS.md](docs/DECISIONS.md), and the
story of each phase in its [devlog](docs/devlog).

## The next release

- **A program runs a node with ranges.** `ananke-server node --config FILE` runs one from a file, and `ananke-client` writes,
  reads or deletes one key from a shell. [docs/RUNNING.md](docs/RUNNING.md) starts three nodes by hand on one machine, and
  `crates/ananke-server/node.toml` is the sample file: each key with its default, and what each exit code means. It is to try,
  and not for real data. Nothing on the way between nodes is encrypted, and a node asks nobody who he is. So it takes local
  addresses only, unless its file says otherwise.
- **A person founds a cluster once, and a node on an empty disk waits.** `ananke-server init` founds a cluster of three
  nodes. From then on each node has a file on its disk that says who it is, and each packet says which store sends it. A
  node that finds nothing on its disk founds nothing, votes for nobody, and says so in its log. Up to 0.4.0 such a node
  takes itself for a new one, and a write that a client was told is done can be lost
  ([#43](https://github.com/pchrysostomou/ananke/issues/43)). A program of your own that runs `ananke_shard::server::run`
  has this only where it gives the node an identity. Such a server founds nothing. At one of the three founding nodes its
  start ends on an empty disk, but not once its store has been rebuilt. Then, and at any other node, it starts there as a
  new one, so your program has to look at the disk before each start. Still open: a node of `ananke-server` whose disk is
  lost cannot be filled again ([#459](https://github.com/pchrysostomou/ananke/issues/459)), and one that goes on from an
  older copy of its disk is not stopped ([#460](https://github.com/pchrysostomou/ananke/issues/460)).
- **A node may get another address, and the nodes go by one list of their stores.** A node keeps where it heard the others
  last, and asks for them at each start. [docs/RUNNING.md](docs/RUNNING.md) says how to give one another address.
  `ananke-client --cluster NUMBER` names the cluster that you mean. Where a node runs on an older copy of its disk, the log
  of the others can say so. A vote, its answer and the word that a loss is settled name the store that they are for. And two
  nodes hear each other only where both have the same list of the three stores: the one with the older list gets the newer
  one first. This is for a node with a new disk, and the command that gives it one is still open (#459, above). All this too
  is there only for a node that has an identity.
- **The cluster can have on record which disk a node beyond the first three has, and no older release reads that.** So
  every node has to run this release before the first command that names a disk, and after such a record there is no way
  back to an older one. A node of an older release skips such a command in its log without an error, and its data then
  differs from the others'. No command of `ananke-server` names a disk yet (D-330).
- **A node whose store was given up and filled again votes again.** Where a start finds that something of the store is lost,
  the node gives it up and the others fill it. Up to 0.4.0 such a store never votes again, so from then on each range of a
  cluster of three has no leader or answers no read whenever one of the other two is away
  ([#457](https://github.com/pchrysostomou/ananke/issues/457)). With `ananke-server node` it votes again in each range once
  it has caught up and the leader has told it so. [docs/RUNNING.md](docs/RUNNING.md) says which lines of the log to wait for
  before another node may be away. A program of your own turns this on with `names_stores` and `rebuilt_stores_vote` of
  `RaftConfig`. A change of the voters waits then until the voters that it counts on have shown that they vote, or it is
  given up.
- **A leader copies a range only for a node that needs the copy, and a log has a bound on its bytes.** Up to 0.4.0 it copies
  at each `snapshot_threshold` entries, needed or not, and meanwhile no range of that node applies anything
  ([#461](https://github.com/pchrysostomou/ananke/issues/461)). Where another node needs a copy, no range of the leader's
  node applies anything while it is made, as before. With `ananke-server node` a log is due to be cut at 4,096 entries or 8
  MiB, whichever comes first, and a leader keeps up to four times as much for a node that lags. A program of your own turns
  this on with `copies_on_demand` and `log_bytes` of `RaftConfig`.
- **`ananke-env`: a program can run on one thread, and a second one watches it.** `RealEnv::run_on_one_thread` runs
  everything on the thread that calls it. Where a call to the disk hangs for longer than `Watch` allows, the watch writes
  which one and ends the process. A step that holds the thread for long is traced and ends nothing. `ananke-server node`
  runs so, and `RealEnv::run` is what it was. A connection that the other side has closed is closed here too now, and the
  next frame goes out on a new one. What was written to the old one can be lost, as before.
- **A node refuses a key above 4 KiB and a value above 128 KiB,** with the new answer `SplitRefusal::TooLarge`. That holds for
  each program that runs `ananke_shard::server::run`
  ([#454](https://github.com/pchrysostomou/ananke/issues/454)).
- **Large entries no longer stop a group: an append is cut by its bytes too.** Up to 0.4.0 a leader cuts an append by the
  number of its entries alone. 64 large ones can be more than a frame of 16 MiB, and such an append is never sent. A follower
  that was away gets nothing more then, and where both followers of three lack the entries no write is answered (#454,
  above). Now an append ends at 1 MiB, or has one entry. What can never travel is refused for good with
  `SplitRefusal::TooLarge`, before it is in the log: a command above 16 MiB less 1,024 bytes by the server of one group too,
  and by a node also a split at a key above 4 KiB and a node whose address has more than 512 bytes. A program of your own
  that names each field of `RaftConfig` or each `Output` needs the new ones: `max_append_bytes`, `max_command` and
  `Output::TooLarge`. One thing is as before: an entry that an earlier release let into a log, and that fits no frame alone,
  stops its group until another server leads.
- **A disk that is slower than the clients makes them wait, and no longer costs the node its memory.** Up to 0.4.0 the full
  memtables had no bound, so a node that got more writes than its disk takes ended for want of memory, with all its ranges.
  Now at most `EngineConfig::full_memtables` of them wait, four unless you say otherwise, and a node with ranges lets a write
  wait before it is proposed ([#456](https://github.com/pchrysostomou/ananke/issues/456), D-331, D-334). A write that is one
  too many to wait gets `NotLeader` without a hint: nothing was done, so ask again later. The server of one group in
  `ananke-raft` does not ask its engine for room.
- **A node with ranges refuses a read while as many of that range wait as its setting `reads_outstanding` allows.** The
  answer is `NotLeader` without a hint: ask again later. Up to 0.4.0 it kept each of them, however many they were, and
  said in its trace that it had failed ([#448](https://github.com/pchrysostomou/ananke/issues/448), D-295). So look at your
  number again: it has to be more than the reads of one range that your clients have in flight at once. Where a snapshot
  replaces a replica that leads its range, the reads that wait on it get the same answer. Before, they got none.
  `ananke-server node` allows 4,096, and its log says when a range begins to refuse and when it has stopped. Two things
  stay as they were. A leader whose only follower that could confirm a read is down answers none until that one is back,
  but for those that it refuses. And a server of `ananke-raft` alone has no such setting: it refuses none and keeps each
  read that waits, however many they are.

## 0.4.0: many ranges on one cluster

_31 December 2026, the tag `v0.4.0`, on crates.io._

This release ends Phase 3. Up to 0.3.0 the key-value store was one Raft group. Now the keyspace is cut into ranges, each
with a Raft group of its own, and a node holds many of them on one socket, one ticker and one storage engine. It is a
library: no program in it starts such a node yet, and such a node has run in the simulator only.

The crates are `ananke-env`, `ananke-storage`, `ananke-raft`, `ananke-shard` (its first version) and `ananke`, which
holds the name and has no code. They depend on each other at 0.4.

### Do not use 0.3.0

Each server of 0.3.0 has these two faults, and each of them can lose a write that a client was told is done:

- A server that gets a copy of the data from its leader goes on working in the files of its old store
  ([#463](https://github.com/pchrysostomou/ananke/issues/463)).
- A server whose store does not open once takes it for lost and gives it up for good, although a file that cannot be read
  at that moment is enough for it. Where all servers start under the same condition, nobody has a copy left
  ([#467](https://github.com/pchrysostomou/ananke/issues/467)).

0.3.0 was never published on crates.io. Whoever has it took it from the tag `v0.3.0`. It is still good for one thing: to
read what a store of 0.3.0 holds, as the next section says. The versions on crates.io before this one, 0.1.0 and 0.2.0,
have no Raft in them and neither of these faults. But 0.2.0 has one of its own that can lose data, and 0.3.0 has it too: an
open that cannot read a table once goes on without it, and the next flush loses it for good
([#468](https://github.com/pchrysostomou/ananke/issues/468)). The issue says what to do with a store of 0.2.0 until you
change to this release. For this fault `ananke-storage` 0.2.0 was withdrawn from crates.io on 31 December 2026: no new
project gets it, and one that has it in its `Cargo.lock` still builds.

### Before you update

**A Raft store of 0.3.0 does not open.** The layout of the keys has changed: a range's Raft state has a table of its
own, and user data has moved from tenant 1 to tenant 2. The format has the number 2 now, in a file `RAFT-FORMAT`, which
0.3.0 did not write. A server of this release that finds a store without it refuses to open it, names both formats, and
changes nothing in it (D-059). There is no migration, and an older server must not be started on a new store.

What is in a 0.3.0 store can be read with 0.3.0 only, and a server of 0.3.0 gives up a store that does not open once
(above). So stop all servers, and copy the directory of each of them before you start 0.3.0 again. Then read what is
there, and write it to a new cluster. Write nothing to the old one. If a server says at its start that it refuses its
store, or that its store lost state, stop all servers. Remove the cause that it names, for example a file that it may
not read or a limit of open files that is too low. Put a copy of each directory back, keep the first copies, and start
again. If the same server says so again and names damage, its store is damaged: read from the other two.

**A store of `ananke-storage` alone**, from 0.2.0 or 0.3.0, opens as it is. Copy it before this release opens it for the
first time, since there is no way back: 0.2.0 loses the log of any later release without an error. If your program sets
`refuse_log_damage`, one case needs a step of yours. The log of 0.2.0 cannot tell a damaged length from a write that a
crash cut short, so the open refuses a store that ends in such a write. Copy the store, and open it once without that
option. That open cuts the log where reading stops and deletes what stands behind it (D-288).

**0.3.0 has a fault here, which this release mends** ([#445](https://github.com/pchrysostomou/ananke/issues/445)). It
loses the log of a store that 0.2.0 wrote, and with it every write that is in no table yet, without an error. Whoever has
such a store goes from 0.2.0 to this release, not by way of 0.3.0. What 0.3.0 has already cut off is gone; this release
does not bring it back.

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

### What is mended

- **A leader whose machine had been suspended could give an old value**
  ([#356](https://github.com/pchrysostomou/ananke/issues/356)). It answered reads by a lease that had run out meanwhile.
  A server answers by a lease now only where your program says so: `lease_reads` in the configuration of a server and of
  a node has no default. Set it to `false` wherever a machine can be suspended or paused while the node runs. A read
  then costs a round of heartbeats, which the reads that come together share.
- **A follower that had just got a snapshot could lose it again**
  ([#463](https://github.com/pchrysostomou/ananke/issues/463)). On a server of `ananke-raft` alone nobody stopped the
  storage engine of the store that the snapshot replaced. If that was writing or merging tables just then, it went on in
  the directory of the new store. So the server could find the new copy damaged and ask for it once more, or end
  although its disk was sound. Where one operation of the disk took long, it could also lose writes that it had
  acknowledged since, or go on with the store from before the snapshot, and nothing said so. A group can lose in that
  way a write that a client was told is done. The old engine ends its work first now.
- **A server whose store did not open once gave it up for good**
  ([#467](https://github.com/pchrysostomou/ananke/issues/467)). One file that could not be read at that moment was
  enough, or too low a limit of open files. Where all servers of a group started so, nobody had a copy left, and writes
  that a client was told are done were gone. Such a start ends with the error now, and the next one has the whole store.
- **The storage engine went on without a table that it could not read once**
  ([#468](https://github.com/pchrysostomou/ananke/issues/468)). The next flush lost the table for good, and no later open
  said so. `Engine::open` returns the error of the disk now, and drops a table only where the table itself is damaged or
  not there. Where a table can never be read, copy the directory and move that file away: the open then drops the table
  and says so.
- **An old copy could come back over newer writes** ([#435](https://github.com/pchrysostomou/ananke/issues/435)). A
  server of `ananke-raft` alone passed over two errors of its disk at a start. Such a start ends with the error now.
- **A server went on leading after an apply that failed, and answered no more**
  ([#432](https://github.com/pchrysostomou/ananke/issues/432)). `run` returns the error now, and another server leads.
  End the process when `run` returns: other tasks of the server still live then.
- **After a failed write of a table the storage engine went on taking writes, while its log and its memory grew**
  ([#55](https://github.com/pchrysostomou/ananke/issues/55)). Each later write gets the error now, a program that uses
  the engine alone hears of it through `Engine::on_failure`, and a server ends with it.

### Known, and open

These can give wrong data, each in a rare case:

- A server that starts on an empty disk, under an id that the cluster knows, takes itself for a new one. It can vote twice,
  or for a leader that lacks acknowledged writes ([#43](https://github.com/pchrysostomou/ananke/issues/43)). Never start a
  server so. An empty directory where a disk is not mounted looks the same to it, so see that the disk is there before it
  starts. Give a server whose disk is gone a new id, and take the old one out. One of the first three nodes cannot be
  taken out yet, since the cluster's own two ranges stay on those three. If its disk is gone, the cluster goes on without
  it, but not without a second of the three (#426, below).
- An older copy of a server's disk does the same harm ([#460](https://github.com/pchrysostomou/ananke/issues/460)), be it a
  backup or an earlier snapshot of a virtual machine. The server has forgotten what it acknowledged since, and nothing
  notices. Never let it go on from such a copy, and treat it as one whose disk is gone. Copies of all servers fit together
  only if none of them ran while the copies were made.
- A write can take effect twice ([#21](https://github.com/pchrysostomou/ananke/issues/21)). A server remembers in its own
  memory alone which writes it has taken. So a copy that comes late, after a restart or at another server, can be taken for
  a new write, or be refused although the write was done. A client that hears nothing of a write must not send it again,
  under any number: it may have taken effect, or may do so yet.
- A server whose disk says that it has synced and has not can forget its vote, or an entry that it acknowledged, in a loss
  of power, and nothing notices ([#23](https://github.com/pchrysostomou/ananke/issues/23)). A cluster can lose an
  acknowledged write by it. Use disks that keep what they have synced, without a write cache that a loss of power empties.
- With `lease_reads` on, a node whose machine was suspended can tell another one that it has left a range when it has not,
  and that one deletes a replica that counts ([#470](https://github.com/pchrysostomou/ananke/issues/470)). It was found by
  reading and never seen. Leave `lease_reads` off wherever a machine can be suspended or paused.
- `ananke-storage`, on a disk that says that it has synced and has not: a loss of power can take an acknowledged write, and
  the open does not report it ([#61](https://github.com/pchrysostomou/ananke/issues/61)). It was seen once, in 30,000 runs
  of September. Use the disks that the line on #23 asks for.

These can keep a range, or a server, from answering. None of them deletes what was written. But where two of three stores
are lost, a write that only those two had is gone with them, so keep the damaged disks:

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
- A call to the disk that never returns gives no error, so a server on such a disk stays up and does nothing
  ([#455](https://github.com/pchrysostomou/ananke/issues/455)). Your program has to watch for that, and end the process.
- `ananke-storage`: a memtable that is full waits in a queue until it is written to the disk, and the queue has no bound.
  Where writes come faster than the disk takes them, for long enough, memory grows until the process ends
  ([#456](https://github.com/pchrysostomou/ananke/issues/456)). The log has what was acknowledged.
- `ananke-storage`: a copy of the data for another server waits until the flusher has nothing to do, and a node applies no
  entry while one waits. Where the disk has work without a pause, its clients get no answers until that ends
  ([#471](https://github.com/pchrysostomou/ananke/issues/471)). It was seen in the simulator only, with a memtable of 16 KiB.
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
storage engine, and Raft. 0.3.0 is not to be used any more, as the notes above say.

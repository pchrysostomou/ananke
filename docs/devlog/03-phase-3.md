# Phase 3: a thousand ranges

_December 2026. The close of Phase 3, tagged `v0.4.0`; its five crates are on crates.io._

## What Phase 3 built

At the end of Phase 2 the store was one Raft group: every server held every key. Phase 3
cuts the keyspace into *ranges*. Each range is a Raft group of its own, with its
replicas on some of the nodes, and a node holds the replicas of many ranges on one
socket, one ticker and one storage engine (`ananke-shard`). Where a range lies is
written in its *descriptor*. The descriptors are kept in a range as well, and clients
read them there and remember them.

Four things happen to a range. It is **split** at a key, and each half goes on alone. A
replica of it is **moved** to another node, by joint consensus. It is **merged** with
its neighbour. And a **rebalancer**, on the node that leads the first range, decides
which moves are worth making, so that every node ends up with about as many replicas and
as many leaders as the others.

SHARD.md is the design. It was written before the code, reviewed, and changed wherever a
run showed that it was wrong. The deliverable is the sweep again: whole clusters in the
simulator, under lost, doubled and late messages, cuts, crashes, damaged disks and
clocks that run wrong. 26 numbered checks read what the nodes say they did. The first
six are those of Phase 2, asked of each range. The code has 199 faults that can be
switched on, and tests that say how each is seen.

This post is about what that sweep found. The main lines: a write that took effect
twice, in two different ways, and a check that saw a third where there was none; a
merge, which has nobody to ask when things go wrong; a few seeds that showed what
thousands before them had not; checks that were wrong themselves; and what it takes to
run a thousand ranges in a simulator at all.

## A write that took effect twice

A client gives each of its writes a number. While it has no answer it sends the write
again under that number, and the server that has already put it in the log does not do
so again. While a range stays whole, that is enough.

A split breaks it. Take a write W to a key in the right half of a range. The server does
W, and then the range is split. Now a late copy of W arrives. The server no longer has
the key, so it refuses: *range mismatch*. That is true of the copy and says nothing of
W. The client believed that its write had been refused, wrote again under a new number
to the new range, and W took effect twice. Nothing in the server was broken. The server
and the client each did something sensible, and the two together were wrong.

The repair is three rules (D-249). The server looks in its record of past writes
*before* it looks whether it still has the key. The client believes a refusal only from
the server that it asked last. And it takes a new number only if it sent the old one to
no other server than the one that refused. Without the first or the third there is an
order of events in which W takes effect twice. The second only spares the client a write
whose end it would never learn. A small model runs the three rules through every order of
one split on three servers, and prints the shortest one that goes wrong when a rule is
left out.

A merge opened the same hole from the other side. When the right range ends, its record
of past writes ends with it, and a copy that comes late meets a range that has the key
and has never heard of the write. So a merged range keeps a *fence*: a write that names
a generation from before the merge is refused, and that refusal is final (D-267).
Clients name the generation that they go by since then, which is a new form of the
request and one reason why all nodes have to be updated before the first merge.

The third way was only in a check. With merges in the big sweep, one seed in a thousand,
479, was red: a client had been refused by a server, gone to a second one, and come back
to the first, which had caught up meanwhile and did the write. The check called that a
write behind a refusal. The server was right. A replica that lags behind a merge holds
the key again once it has caught up, so its refusal is not final, and the check had to
learn it (D-280).

## A merge has nobody to ask

A split is one entry in one log. A merge needs two logs to agree. The left range's
leader writes that a merge begins. It asks the right range to stop, and the right range
is *frozen* from that entry on. When every replica of the right range has come to the
freeze, one entry in the left range's log makes the two one. If something is in the way
the leader gives the attempt up, and tells the right range to go on.

The dangerous part is the frozen range. Nobody can write to it, so it must not stay so
for long, and it can not decide alone to go on: the merge may have been written already,
in a log that it does not see. So its leader asks. While the left range answers, that
takes one round. When the left range has lost its majority the right one stays shut for
as long, and that is the price of the design. It is written down as such (SHARD.md §6).

Everything else is about who carries the attempt on. The leader that began it can crash
at any point, and the next one finds the attempt in its log. The rule said: go on with
it. That left out one order. A leader that has just been elected may have the end of the
attempt in its log and not have applied it yet. It saw an attempt that was open, asked
for the freeze of a range that had been freed a moment before, then applied the end and
dropped the matter. Now nobody had the right range in hand, and it stood frozen until
its own leader had waited its second and asked.

No check named this, since no write was lost. It was seen as clients that got no answer:
on 215 of 1,000 seeds the first one had none. A leader now goes on with an attempt only
once it has applied an entry of its own term, so it has seen everything that was decided
before it (D-281). The longest freeze fell from 2.73 to 2.63 s with it, and the median
grew by up to 23 ms, since a new leader begins a little later.

## A thousand seeds green, and what the night found

As in Phase 2, a thousand seeds were not enough. Before a branch is merged, a night runs
ten thousand.

**Seed 1268: a snapshot that never ended.** A server had crashed, and one bit of its
snapshot had flipped on the disk. It led again and streamed that snapshot to a follower.
The follower took all of it, found the damage, and asked for a new start. At the third
such request a leader drops the snapshot and takes a new one. But a late copy of the
first pass's last chunk came right behind the second pass's first file. The follower
took the stream for complete, asked again, and then let the *second* file begin a
stream, because any file could. From then on it answered "I have the first file", and
the leader sent the second, which the follower refused as a repeat. The same answer came
650 times in 4.3 s. The fault had been in the server for longer than the branch (D-254).
Now only a stream's first file can begin it.

**Seeds 2635 and 3497: a store given up for nothing.** A server that finds its log
damaged gives up its store and is built anew from the others. That is right for a disk
that lost what it was told to keep. These two seeds showed a server that did so after a
plain loss of power. A record had been written without a sync, as it was allowed to be.
The next manifest named it as flushed all the same, the crash tore it, and the next open
took the torn record for damage. A second fault is of the same family: a process is
killed, its successor reads what was never synced, builds on it, and then the power
fails. Two entries hold the rule now, that an open goes by nothing which a loss of power
can still take (D-266, D-275).

**Seed 577: two seconds by whose clock?** Not every such find needs a night. Each range
has to complete a write within ten election timeouts after the last fault has healed. On
this seed it did not, and the server was right. Only one server could win the election,
and its clock was slow, as one server's is on a quarter of the seeds: it runs at between
a quarter and 35 % of the true rate. Two seconds of true time were a few of its
timeouts, two messages were lost, and the run ended 0.34 s after the third election was
won. The bound counts by the clock of a server that can win now (D-268).

## Checks that were wrong

Not every red run was the server's fault. Some checks would have failed a right system,
and others could not fail.

The first kind had been written for ranges that stay where they are. Once replicas move,
a replica that is gone, or not there yet, or cut off with its own removal, is no fault,
and each of these cases was a false alarm that had to be read, understood and taken out
without letting a real one through (D-237, D-256).

Of the second kind was one clause of the check on changes of voters. No fault that we
plant had ever tripped it, and the design named one for it that cannot come there at
all. The list of the stage's exit asks for each clause for a run that breaks it, and
that is how it was found. It has a fault of its own now, and two runs in which nothing
else stands in the way.

The best tool against both is a second reading. For the checks on a merge there is now a
plain form beside the fast one. It was written from the sentences of the design before
the fast form's code was read, it lays the whole run out and asks the question directly,
and both have to name the same record. They did so on 1,000 of 1,000 seeds for each of
nine pairs of a check and a fault; the tenth can be read one way only. It took three
corrections: two in the plain form, and one in the check that had been running all
along. That one judged writes by the generation that a merge *should* give and not by
the one that the range had (D-285).

## What a thousand ranges cost

The first cost was in the tests. A check that walks over all ranges at each record is
quick with four ranges. With a thousand, a run would have spent its time there. No check
does so any more, and a test counts the steps: the dearest record costs as many in a run
of 1,000 ranges as in one of ten (D-248). A trace that keeps every message fills the
memory, so a trace can be lean: a thousand ranges at rest on three nodes take 189 MB in
the place of 621 (D-264, D-273).

Then the store itself. All ranges of a node lie in one engine, and three things in it
grew with every range. A walk over a few keys read a block of *every* table. An update
of the table of ranges read all of that table. And tables that came with snapshots were
never merged. Ten nodes that were to split a hundred ranges into a thousand came to
between 200 and 280 in 90 s, and the nodes with the table of ranges spent 40 to 48 of 50
s in reading it. It was the run at that size that showed it (D-282).

The traffic at rest came out as the design had reckoned it. With a thousand ranges at
rest, one node sends another two frames in each tick, one of heartbeats and one of
answers, however many ranges they share. A step of one range's core takes 0.1 to 0.45
µs. The cluster carries 14.3 MB/s, and SHARD.md had computed 13.5 before there was any
code (D-273).

## Balanced within 10 %

The rebalancer asks every node what it holds, and moves a replica only where two nodes
differ by two or more, so that it comes to rest. At most two moves at once go to one
node, and at most four are open in the cluster. Leaders are spread by asking a range's
leader to hand over, one hand-over in a step.

*Balanced* is a statement about time. While a node is being filled nothing is even, and
a fault can throw any cluster back. So the check asks for balance from a bound after the
last change and the last fault, and says nothing before (D-242).

The first run of a real size has 118 ranges on five nodes, gets a sixth and loses one,
while a node crashes or is cut off every 0.5 to 2.5 s. On a thousand seeds it comes to
rest within 13.4 s of the last fault, with 72 replicas on each of five nodes and 60 on
each of six (D-283).

The run that the criterion asks for has a thousand. Ten nodes start with ten ranges, and
splits make a thousand of them. Then the faults begin: an eleventh node joins, and after
that one goes. No clock runs wrong in this run. Counted from the last fault, the
replicas are even again after 39 to 64 s when the node has joined, and after 1 to 39 s
when one has gone. Every node is then within 10 % of its share, of replicas and of
leaders. One such run writes 44 to 50 million records and takes six to eight minutes, so
CI has one and the night has 13 (D-284).

It found two things that a smaller run does not meet. A node without a vote can be the
first to apply a split. It makes no right half, as it should, and a check asked it for one.
And the last chunk of a small snapshot, delivered twice, begins a new snapshot all by
itself. Nothing wrong is ever installed, but a stream has to start again (#444).

## A store that nobody had opened

The last find was not the simulator's, and could not be. It makes every store with the code
that it tests, so it never meets one that older code wrote. The release notes wanted a
sentence on older stores, so we opened one of release 0.2.0 with the build of the day. The
tables were read. The log was not. Since 0.3.0 a record's header has a checksum of its own
and is four bytes longer (D-027), and nothing in a log says which form it has. The open
took the first old record for one that a crash had torn, and cut the log there, as it
should with a torn one. So it gave no error, and every write that was in no table yet was
gone. Release 0.3.0 has the fault too (#445).

The first record of each part of a log tells now which form it is. And the tests hold a
small store of every release, written by that release's own code, and fail when a new
version comes without one (D-288).

## What the sweep is now

- 20 seeds of every scenario at the gate, 100 in CI, 1,000 before a merge, 10,000 in the
  night, in 28 jobs side by side.
- The 1,000 seeds take 17 minutes on the slowest of these machines but one, and the
  thousand ranges, on a machine of their own, 20. The 10,000 take up to an hour and
  three quarters more.
- Two scenarios have counts of their own, set by what a seed costs: the clusters that
  the rebalancer works on, and the nodes with a thousand ranges.
- A table compares two nights, fault by fault, since a green night says that a fault was
  caught and not how often. Between the end of Stage D and the night of #443, three of
  139 shares fell by more than a fifth, and for each an entry names the change that did
  it.

## Phase 3 exit criteria

- *Linearizability holds across split, merge and rebalance under faults.* The sharded
  sweep draws all three among its other faults, and every key of every seed is
  linearizable, on 10,000 seeds in the
  [night](https://github.com/pchrysostomou/ananke/actions/runs/52365548685) of #443.
- *A 1,000-range cluster stays balanced within 10 % after a node is added and after one
  is removed.* The run of a thousand ranges on ten nodes asks it on every seed with a
  uniform schedule, one of them in CI on each change (D-284), and a smaller cluster of 118
  ranges on a thousand seeds in the night (D-283).

The closing entry of DECISIONS.md goes through SHARD.md's longer list, clause by clause.

## What is open

- An operator has to ask for a merge, and the two ranges need the same voters first.
  Nothing brings them together by itself.
- A server whose apply fails goes on leading and applies nothing (#432).
- A bootstrap node whose disk was replaced looks fresh and can vote twice (#43). A range
  that has lost two of three replicas and has no leader cannot be moved (#44). #21, #45
  and #47 are carried on.
- A node applies one entry at a time for all its ranges (#427), which is what a start
  with a thousand ranges waits for.
- Ten thousand ranges were no aim of this phase. At that size heartbeats alone would be
  about 135 MB/s by SHARD.md's reckoning, and what to do about it is a question for a
  later one.

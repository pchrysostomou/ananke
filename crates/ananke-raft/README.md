# ananke-raft

Raft for [ananke](https://github.com/pchrysostomou/ananke), in three parts: a pure
protocol core stepped by inputs and producing ordered outputs, with no I/O in it; the
persistent state under a reserved tenant of the ananke storage engine, one key interval
per Raft group and its on-disk format recorded beside it, where an entry's
writes and the applied index land in one batch; and the server that runs a core under
the ananke `Environment`. The simulator partitions, delays, duplicates and crashes that very
server. It has pre-vote, check quorum, read-index and lease reads, leadership transfer,
changes of voters by joint consensus, and snapshots.

**No program runs this server on real sockets.** It runs in the simulator only. The core and the
state on disk are used on real machines too, by the node of `ananke-shard`. Some faults are known
and open. A store of 0.3.0 does not open with 0.4.0.
[RELEASES.md](https://github.com/pchrysostomou/ananke/blob/main/RELEASES.md) has both.

The design is [RAFT.md](https://github.com/pchrysostomou/ananke/blob/main/docs/RAFT.md) in the
repository: the variant with its sources, the invariants the crash sweep folds from the trace,
and the known-buggy variants the sweep must catch.

Licensed under MIT or Apache-2.0, at your option.

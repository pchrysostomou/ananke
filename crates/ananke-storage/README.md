# ananke-storage

The storage engine of [ananke](https://github.com/pchrysostomou/ananke): a write-ahead log,
versioned memtables, SSTables under a manifest, leveled compaction, snapshots, scans, write
batches and checkpoints. It is generic over the `ananke-env` `Environment`, so the same code
runs on a real disk and under the deterministic simulator, which crashes it with torn writes,
lost fsyncs, bit rot and lost directory entries, on ten thousand seeds every night.

**It is young.** Its tests on real files are few beside those in the simulator, and no use in
production is known. `examples/bench.rs` measures it on your disk.

**A store of 0.2.0 or 0.3.0 opens as it is.** Do not go from 0.2.0 to 0.3.0, though: 0.3.0
loses the log of a store that 0.2.0 wrote, without an error. 0.4.0 reads it. 0.2.0 was withdrawn
from crates.io, since one failed read can cost it a whole table
([#468](https://github.com/pchrysostomou/ananke/issues/468)).
[RELEASES.md](https://github.com/pchrysostomou/ananke/blob/main/RELEASES.md) has the details, and
the faults that are open.

Read the repository's
[SPEC.md](https://github.com/pchrysostomou/ananke/blob/main/docs/SPEC.md) §2 for the contract,
and [DECISIONS.md](https://github.com/pchrysostomou/ananke/blob/main/docs/DECISIONS.md) for why
it is shaped this way.

Licensed under MIT or Apache-2.0, at your option.

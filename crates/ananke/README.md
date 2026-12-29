# ananke

A distributed database in Rust, built so that every failure it can have is reproducible: every
source of non-determinism goes through one `Environment` trait, so the same code runs inside a
deterministic simulator, whose traces open in the
[moirae](https://github.com/pchrysostomou/moirae) studio.

**This crate holds the name and has no code yet.** What there is lies in four crates:
`ananke-env` (the `Environment` and the simulator), `ananke-storage` (the storage engine),
`ananke-raft` (Raft) and `ananke-shard` (many ranges on one node). No program runs the database
on real machines yet, and transactions and SQL are still to come.
[The repository](https://github.com/pchrysostomou/ananke) says what is done, and
[RELEASES.md](https://github.com/pchrysostomou/ananke/blob/main/RELEASES.md) what each release
changes.

Licensed under MIT or Apache-2.0, at your option.

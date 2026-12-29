# ananke-env

The `Environment` trait through which every source of non-determinism in
[ananke](https://github.com/pchrysostomou/ananke) flows: clock, filesystem, network,
randomness and task spawning. Two implementations: `RealEnv` on tokio, and `sim::Sim` /
`SimEnv`, a single-threaded deterministic simulator with a virtual clock, seeded streams,
an in-memory network with drops, delays, duplicates and partitions, and an in-memory disk
with torn writes, lost fsyncs, bit rot and lost directory entries. A simulation's trace
exports as a [moirae](https://github.com/pchrysostomou/moirae) trace and opens in the moirae
studio.

It is made for ananke, and its trace events are those of ananke's own layers. The trait and
the simulator can be used without them. Read the repository's
[SPEC.md](https://github.com/pchrysostomou/ananke/blob/main/docs/SPEC.md) §1 for the contract,
and [DECISIONS.md](https://github.com/pchrysostomou/ananke/blob/main/docs/DECISIONS.md) for why
it is shaped this way.

Licensed under MIT or Apache-2.0, at your option.

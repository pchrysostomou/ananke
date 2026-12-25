//! The ananke storage engine (SPEC.md §2): a write-ahead log, versioned memtables and
//! SSTables under a manifest, an LSM tree as Phase 1 proceeds. Everything is generic over [`ananke_env::Environment`], so the
//! code that runs on a real disk is the code the simulator crashes ten thousand times.
//!
//! This is the one crate the workspace permits `unsafe` in (BOOTSTRAP_PROMPT.md,
//! principle 3). Nothing here uses it yet, so the crate carries no `allow` and the
//! workspace lint still denies it.
//!
//! # Fault-model tests
//!
//! Every piece of this crate ships with a [`wal::Variant`]-style pair: the correct
//! code and known-buggy versions of it. The crash sweeps in `sim/` must pass the
//! former and catch the latter; either alone proves nothing (CLAUDE.md).

/// rf383: which break is on, for a test that sets it itself.
pub static ZZ: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
/// rf383: that a table was refused once.
pub static ZZ_REFUSED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// rf383: whether break `n` is on, by the environment's ZZ or by [`ZZ`].
#[must_use]
pub fn zz(n: u32) -> bool {
    static ENV: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    let env = *ENV.get_or_init(|| {
        std::env::var("ZZ")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    });
    env == n || ZZ.load(std::sync::atomic::Ordering::Relaxed) == n
}

pub mod compaction;
pub mod crc32c;
pub mod engine;
pub mod ikey;
pub mod manifest;
pub mod memtable;
pub mod merge;
pub mod sst;
pub mod turnstile;
pub mod wal;

pub use compaction::Compaction;
pub use engine::{
    CheckpointInfo, Engine, EngineConfig, EngineRecovery, InstallInfo, InstallRefused, OpenRefused,
    Rejected, Snapshot, SpanInstall, SpanSource, Write, WriteBatch,
};
pub use memtable::{Memtable, Value};
pub use wal::{
    Append, CoveredStop, HeadGap, HeadGapPolicy, Recovery, Seq, Variant, Wal, WalConfig,
};

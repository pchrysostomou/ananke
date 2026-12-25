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

/// Trial only.
#[allow(missing_docs)]
pub mod trial {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    static KIND: AtomicU64 = AtomicU64::new(0);
    static ARG: AtomicU64 = AtomicU64::new(0);
    static PREFIX: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    std::thread_local! {
        static RUN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
    pub fn set(kind: u64, arg: u64, prefix: &[u8]) {
        KIND.store(kind, SeqCst);
        ARG.store(arg, SeqCst);
        *PREFIX.lock().unwrap() = prefix.to_vec();
    }
    pub fn start_run() {
        RUN.set(0);
    }
    #[must_use]
    pub fn run_acts() -> u64 {
        RUN.get()
    }
    /// Whether the plant takes the user key `user`, which is number `seen` of its install, and
    /// whether it loses it (and does not change it).
    pub fn takes(user: &[u8], seen: &mut u64) -> Option<bool> {
        let kind = KIND.load(SeqCst);
        if !(101..=104).contains(&kind) || !user.starts_with(&PREFIX.lock().unwrap()) {
            return None;
        }
        *seen += 1;
        if *seen != ARG.load(SeqCst) + 1 || (kind >= 103 && RUN.get() > 0) {
            return None;
        }
        RUN.set(RUN.get() + 1);
        Some(kind % 2 == 1)
    }
}

pub use compaction::Compaction;
pub use engine::{
    CheckpointInfo, Engine, EngineConfig, EngineRecovery, InstallInfo, InstallRefused, OpenRefused,
    Rejected, Snapshot, SpanInstall, SpanSource, Write, WriteBatch,
};
pub use memtable::{Memtable, Value};
pub use wal::{
    Append, CoveredStop, HeadGap, HeadGapPolicy, Recovery, Seq, Variant, Wal, WalConfig,
};

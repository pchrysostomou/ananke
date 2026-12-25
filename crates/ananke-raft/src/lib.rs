//! Raft for ananke (SPEC.md §3, RAFT.md): a pure protocol core, its persistent state
//! in the storage engine, and the invariants the crash sweep folds from the trace.
//!
//! [`core::Raft`] is Figure 2 of the paper with pre-vote, batching and pipelining,
//! stepped by [`core::Input`]s and producing [`core::Output`]s in an order the server
//! must keep: a persist before the messages that depend on it. [`store::RaftStore`]
//! keeps the hard state and the log under a reserved tenant of the engine, in one key
//! interval per Raft group, and applies an entry's writes with the applied index in
//! one batch; [`mod@format`] is the store's on-disk format, recorded in a file beside the
//! store and read before anything writes, so a store in another format is refused
//! rather than misread (D-059). [`message`] is the wire
//! form and the studio's view of it, and [`client`] the requests and responses that
//! share the servers' socket. [`invariants`] are the four log properties of Figure 3
//! and three folds of the rules behind them, over trace events. [`node`] runs a core
//! under the `Environment` as the `raft`, `net` and `apply` tasks, joined by
//! [`queue`]s, and [`ticker`] says when such a server steps its ticks; the sweep and the
//! linearizability checker live in `sim/`.
//!
//! # Fault-model tests
//!
//! [`core::Variant`] carries the known-buggy cores beside the correct one; the
//! paper's scenarios in `tests/` show each buggy core breaking its rule and the
//! correct one holding, and the sweep must catch each under faults (CLAUDE.md).

pub mod apply;
pub mod client;
pub mod core;
pub mod format;
pub mod invariants;
pub mod message;
pub mod node;
pub mod queue;
pub mod snapshot;
pub mod store;
pub mod ticker;
pub mod types;

/// Trial only.
pub mod trial {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering};
    static KIND: AtomicU64 = AtomicU64::new(0);
    static ARG: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static INSTALLS: Cell<u64> = const { Cell::new(0) };
        static CHUNKS: Cell<u64> = const { Cell::new(0) };
        static OFF: Cell<bool> = const { Cell::new(false) };
        static OFF_AT: Cell<u64> = const { Cell::new(0) };
        static LAST: Cell<u64> = const { Cell::new(0) };
    }
    /// Chooses the broken server.
    pub fn set(kind: u64, arg: u64) {
        KIND.store(kind, Ordering::SeqCst);
        ARG.store(arg, Ordering::SeqCst);
    }
    /// Which broken server runs, and its argument.
    pub fn plant() -> (u64, u64) {
        // A follower that installs again without end is a correct one after its eighth install, so that the run ends.
        if OFF.get() && KIND.load(Ordering::SeqCst) == 13 { return (0, 0); }
        (KIND.load(Ordering::SeqCst), ARG.load(Ordering::SeqCst))
    }
    /// A run starts on this thread.
    pub fn starts() {
        INSTALLS.set(0);
        CHUNKS.set(0);
        OFF.set(false);
        OFF_AT.set(0);
        LAST.set(0);
    }
    /// How many chunks this run had, and when it had so many that its follower became a correct one.
    pub fn storm() -> (u64, u64) { (CHUNKS.get(), OFF_AT.get()) }
    /// One install more in this run.
    pub fn installs() {
        INSTALLS.set(INSTALLS.get() + 1);
        OFF.set(OFF.get() || INSTALLS.get() >= 8);
    }
    /// One chunk more in this run.
    pub fn chunk(now: u64) {
        CHUNKS.set(CHUNKS.get() + 1);
        if CHUNKS.get() == 20_000 && KIND.load(Ordering::SeqCst) == 13 { OFF.set(true); OFF_AT.set(now); }
        assert!(CHUNKS.get() <= 200_000, "TRIAL: more than 200,000 chunks after {} installs", INSTALLS.get());
    }
    /// Whether the leader sends this chunk: after 20,000 of them no more than one in a millisecond.
    pub fn sends(now: u64) -> bool {
        let sends = !OFF.get() || now >= LAST.get() + 1_000_000;
        if sends { LAST.set(now); }
        sends
    }
}

pub use apply::{Command, Outcome};
pub use core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant};
pub use message::{Frame, Message};
pub use node::{NodeConfig, run};
pub use store::{LostState, RaftStore};
pub use types::{Configuration, Entry, Index, Payload, ServerId, Term};

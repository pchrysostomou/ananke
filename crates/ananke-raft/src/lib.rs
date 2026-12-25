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
#[allow(missing_docs)]
pub mod trial {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    static KIND: AtomicU64 = AtomicU64::new(0);
    static ARG: AtomicU64 = AtomicU64::new(0);
    static ACTS: AtomicU64 = AtomicU64::new(0);
    static NOTES: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
    std::thread_local! {
        static RUN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
    pub fn start_run() {
        RUN.set(0);
    }
    #[must_use]
    pub fn run_acts() -> u64 {
        RUN.get()
    }
    pub fn note(which: usize) {
        NOTES[which].fetch_add(1, SeqCst);
    }
    pub fn notes() -> [u64; 2] {
        [NOTES[0].swap(0, SeqCst), NOTES[1].swap(0, SeqCst)]
    }
    #[must_use]
    pub fn plant() -> (u64, u64) {
        (KIND.load(SeqCst), ARG.load(SeqCst))
    }
    pub fn set(kind: u64, arg: u64) {
        KIND.store(kind, SeqCst);
        ARG.store(arg, SeqCst);
        ACTS.store(0, SeqCst);
    }
    pub fn act() {
        RUN.set(RUN.get() + 1);
        ACTS.fetch_add(1, SeqCst);
    }
    #[must_use]
    pub fn acts() -> u64 {
        ACTS.load(SeqCst)
    }
}

pub use apply::{Command, Outcome};
pub use core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant};
pub use message::{Frame, Message};
pub use node::{NodeConfig, run};
pub use store::{LostState, RaftStore};
pub use types::{Configuration, Entry, Index, Payload, ServerId, Term};

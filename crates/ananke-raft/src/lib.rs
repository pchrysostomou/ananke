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
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    static KIND: AtomicU64 = AtomicU64::new(0);
    static ARG: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static COUNT: Cell<u64> = const { Cell::new(0) };
        static DONE: Cell<u64> = const { Cell::new(0) };
        static LAST: Cell<u64> = const { Cell::new(0) };
        static TAKEN: RefCell<BTreeMap<u64, Vec<(u64, u64)>>> = const { RefCell::new(BTreeMap::new()) };
        static SENT: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    }
    /// Chooses the broken server.
    pub fn set(kind: u64, arg: u64) { KIND.store(kind, Ordering::SeqCst); ARG.store(arg, Ordering::SeqCst); }
    /// Which broken server runs, and its argument.
    pub fn plant() -> (u64, u64) { (KIND.load(Ordering::SeqCst), ARG.load(Ordering::SeqCst)) }
    /// A run starts on this thread.
    pub fn starts() { COUNT.set(0); DONE.set(0); LAST.set(0); SENT.set((0, 0)); TAKEN.with_borrow_mut(BTreeMap::clear); }
    /// `server` has taken a snapshot.
    pub fn took(server: u64, index: u64, term: u64) { TAKEN.with_borrow_mut(|t| t.entry(server).or_default().push((index, term))); }
    /// An older snapshot of `server` than the one at `index`, for its first `arg` streams.
    pub fn older(server: u64, index: u64, arg: u64) -> Option<(u64, u64)> {
        let (times, sent) = SENT.get();
        let old = if times < arg { TAKEN.with_borrow(|t| t.get(&server).and_then(|t| t.iter().rev().find(|s| s.0 < index && s.0 > sent).copied())) } else { None };
        SENT.set((times + 1, old.map_or(index, |o| o.0)));
        old
    }
    /// One more of what the plant counts.
    pub fn count() -> u64 { COUNT.set(COUNT.get() + 1); COUNT.get() }
    /// A stream of a leader has ended with an install.
    pub fn installed() { DONE.set(DONE.get() + 1); }
    /// The leader's stream is alive at `now`.
    pub fn mark(now: u64) { LAST.set(now); }
    /// When it last was.
    pub fn last() -> u64 { LAST.get() }
    /// How many have.
    pub fn done() -> u64 { DONE.get() }
}

pub use apply::{Command, Outcome};
pub use core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant};
pub use message::{Frame, Message};
pub use node::{NodeConfig, run};
pub use store::{LostState, RaftStore};
pub use types::{Configuration, Entry, Index, Payload, ServerId, Term};

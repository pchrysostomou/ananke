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
    use std::sync::OnceLock;
    static PLANT: OnceLock<(u64, u64)> = OnceLock::new();
    /// Which broken server runs, and its argument.
    pub fn plant() -> (u64, u64) {
        *PLANT.get_or_init(|| {
            let text = std::env::var("DELTA_B").unwrap_or_default();
            let mut parts = text.split(':').map(|p| p.parse().unwrap_or(0));
            (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
        })
    }
}

pub use apply::{Command, Outcome};
pub use core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant};
pub use message::{Frame, Message};
pub use node::{NodeConfig, run};
pub use store::{LostState, RaftStore};
pub use types::{Configuration, Entry, Index, Payload, ServerId, Term};

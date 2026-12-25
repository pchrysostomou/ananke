//! The [`Environment`] trait through which every source of non-determinism in ananke
//! flows: clock, filesystem, network, randomness and task spawning.
//!
//! Two implementations live here (SPEC.md §1.1):
//!
//! - [`RealEnv`] — tokio, `std::fs` with fsync semantics honoured, OS entropy, system
//!   clock.
//! - [`sim::SimEnv`] — a single-threaded deterministic executor with a virtual clock,
//!   seeded RNG, and in-memory network and filesystem with fault models (§1.3, §1.4),
//!   driven by [`sim::Sim`].
//!
//! This is the only crate permitted to touch `std::time`, `std::fs`, `std::net`, tokio's
//! I/O and timers, or OS entropy, and inside it only the [`real`] module may do so.
//! Everything else in the workspace is generic over `E: Environment` (DECISIONS.md
//! D-003).
//!
//! # Conventions
//!
//! - Async trait methods return `impl Future<Output = _> + Send` rather than being
//!   `async fn`, so generic code can spawn the futures it builds.
//! - Time is [`Instant`] and [`WallTime`], never `std::time` (D-013).
//! - A simulation's trace leaves through [`moirae`] as a moirae trace (SPEC §1.5).
//! - Hash maps are [`DetHashMap`] / [`DetHashSet`], seeded from an [`Rng`] (D-014).

mod clock;
mod collections;
mod env;
mod fs;
mod future;
mod net;
mod node;
mod rng;
mod task;
mod time;
mod trace;

/// Trial only.
#[allow(missing_docs, unsafe_code)]
pub mod trial {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::io::Write as _;
    use std::sync::Mutex;
    thread_local! { static NAME: RefCell<Option<String>> = const { RefCell::new(None) }; }
    pub fn name() -> String {
        NAME.with_borrow(Clone::clone).unwrap_or_else(|| std::thread::current().name().unwrap_or("?").to_owned())
    }
    pub fn set_name(name: Option<String>) -> Option<String> { NAME.replace(name) }
    type Hold = (u64, u64, u64, u64, u64, &'static str);
    static ALL: Mutex<BTreeMap<(String, u64, u64), (u64, u64, Vec<Hold>, BTreeMap<&'static str, u64>)>> = Mutex::new(BTreeMap::new());
    unsafe extern "C" { fn atexit(f: extern "C" fn()) -> i32; }
    extern "C" fn tell() {
        for ((name, min, max), (runs, holds, longest, ends)) in &*ALL.lock().unwrap() {
            let first: Vec<_> = longest.iter().take(4).map(|h| format!("{}us seed {} n{} r{} at {}us {}", h.0, h.1, h.2, h.3, h.4, h.5)).collect();
            let _ = writeln!(std::io::stderr(), "HOLD|{name}|disk {min}-{max}us|{holds} holds in {runs} runs|{ends:?}|{first:?}");
        }
    }
    pub struct Holds { pub seed: u64, pub disk: (u64, u64), name: String, open: BTreeMap<(u64, u64), u64>, now: u64, any: bool }
    impl Holds {
        pub fn new(seed: u64, disk: (u64, u64)) -> Self { Self { seed, disk, name: name(), open: BTreeMap::new(), now: 0, any: false } }
        fn end(&mut self, key: (u64, u64), since: u64, how: &'static str) {
            let mut all = ALL.lock().unwrap();
            if all.is_empty() { unsafe { atexit(tell); } }
            let one = all.entry((self.name.clone(), self.disk.0, self.disk.1)).or_default();
            if !self.any { one.0 += 1; self.any = true; }
            one.1 += 1;
            *one.3.entry(how).or_default() += 1;
            one.2.push(((self.now - since) / 1000, self.seed, key.0, key.1, since / 1000, how));
            one.2.sort_by(|a, b| b.cmp(a));
            one.2.truncate(4);
        }
        pub fn saw(&mut self, now: u64, node: Option<u64>, event: &crate::TraceEvent) {
            use crate::TraceEvent as T;
            self.now = now;
            match (event, node) {
                (T::RangeCollectionHeld { server, range }, _) => {
                    if let Some(since) = self.open.insert((*server, *range), now) { self.end((*server, *range), since, "next hold"); }
                }
                (T::RangeCollectionReleased { server, range }, _) => {
                    if let Some(since) = self.open.remove(&(*server, *range)) { self.end((*server, *range), since, "released"); }
                }
                (T::RangeRemoved { range, .. }, Some(server)) => {
                    if let Some(since) = self.open.remove(&(server, *range)) { self.end((server, *range), since, "removed"); }
                }
                (T::NodeCrashed { node }, _) => {
                    let server = u64::from(node.get());
                    for (key, since) in self.open.clone() { if key.0 == server { self.open.remove(&key); self.end(key, since, "crash"); } }
                }
                _ => {}
            }
        }
    }
    impl Drop for Holds { fn drop(&mut self) { for (key, since) in std::mem::take(&mut self.open) { self.end(key, since, "run's end"); } } }
}
pub mod moirae;
pub mod real;
pub mod sim;

pub use clock::Clock;
pub use collections::{DetHashMap, DetHashSet, DetState, det_hash_map, det_hash_set};
pub use env::Environment;
pub use fs::{File, FileSystem, OpenOptions};
pub use future::{Either, Race, race};
pub use net::{MAX_FRAME_LEN, Network, Socket};
pub use node::NodeId;
pub use real::RealEnv;
pub use rng::Rng;
pub use task::{TaskHandle, TaskId};
pub use time::{Instant, WallTime, WallTimeOutOfRange};
pub use trace::{
    ApplyEffect, ClientOp, ClientResult, CollectionRefusal, Decision, DirEntryOp, DropReason,
    MessageId, MetaDescriptor, MismatchAt, RangeCause, RangeRemovedCause, RangeState,
    RebalancePhase, RecoveredAs, RemovalKept, StartOver, TraceEvent, WalStop, WalStopReason,
};

//! Temporary, never committed: the parts of the join that this process has off.
use std::sync::atomic::{AtomicU64, Ordering};

use crate::core::{Variant, Variants};

static OFF: AtomicU64 = AtomicU64::new(0);

/// Turns the parts of `parts` off, and every other on.
pub fn set(parts: u64) {
    OFF.store(parts, Ordering::SeqCst);
}

/// Whether `part` is off.
#[must_use]
pub fn off(part: u64) -> bool {
    OFF.load(Ordering::Relaxed) & part != 0
}

/// Temporary, never committed: `variants` with those of the parts that this process has off.
#[must_use]
pub fn raft(variants: Variants) -> Variants {
    let forced: &[(u64, Variant)] = &[
    (8, Variant::ReseededCountsAtOnce),
    (16, Variant::LeftOutNeverStands),
    (16, Variant::SilentServerKeepsItsLeader),
    (16, Variant::DeposedLeaderStandsAtOnce),
    (64, Variant::LeaseOutlivesHandOver),
    (64, Variant::HandOverMarkKept),
    (64, Variant::PromiseForgottenAtStart),
    (64, Variant::PromiseForgottenAtAnswer),
    (128, Variant::LateTicksAfterMessages),
    (128, Variant::AnswerToAnEarlierTermCounts),
    ];
    forced.iter().fold(variants, |set, (part, variant)| {
        if off(*part) { set.with(*variant) } else { set }
    })
}

/// Temporary: one event that a node's `raft` task handled.
#[derive(Clone, Debug)]
pub struct Span {
    /// The server.
    pub server: u64,
    /// What it handled.
    pub label: &'static str,
    /// Of which range.
    pub range: u64,
    /// From when, in global virtual time.
    pub from: u64,
    /// Until when.
    pub to: u64,
    /// The server's tick.
    pub tick: u64,
    /// How far past the next tick's due time the server's clock was.
    pub behind: u64,
    /// Whether it is a late tick that went first.
    pub goes: bool,
    /// What it handled since its last tick, for a late tick that went first.
    pub chain: String,
}

thread_local! {
    static SPANS: std::cell::RefCell<Vec<Span>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Notes a span of the run on this thread.
pub fn span(span: Span) {
    SPANS.with_borrow_mut(|spans| spans.push(span));
}

thread_local! {
    static KEPT: std::cell::RefCell<std::collections::BTreeMap<&'static str, (u64, u64, u64)>> = const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
}

/// Adds one event that took time to the run's sums: how many, their time together, the longest.
pub fn kept(label: &'static str, took: u64) {
    KEPT.with_borrow_mut(|all| {
        let one = all.entry(label).or_default();
        *one = (one.0 + 1, one.1 + took, one.2.max(took));
    });
}

/// The run's sums since the last call.
#[must_use]
pub fn sums() -> std::collections::BTreeMap<&'static str, (u64, u64, u64)> {
    KEPT.with_borrow_mut(std::mem::take)
}

/// The spans noted on this thread since the last call.
#[must_use]
pub fn take() -> Vec<Span> {
    SPANS.with_borrow_mut(std::mem::take)
}

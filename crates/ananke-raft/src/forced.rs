//! Temporary, never committed: the parts of the join that this process has off.
use std::sync::atomic::{AtomicU64, Ordering};

use crate::core::{Variant, Variants};

static OFF: AtomicU64 = AtomicU64::new(2039);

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

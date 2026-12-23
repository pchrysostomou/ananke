//! The checks of the build the sweeps run in (D-197, D-205).
//!
//! Every tier runs the sweeps in the `sweep` profile, which Cargo.toml defines as release
//! with overflow checks and debug assertions on, and no tier runs them in another. If that
//! definition lost a check, every sweep of every tier would run without it and still be
//! green. One of these two tests fails then: `scripts/gate.sh` runs them in the `sweep`
//! profile, and so do the premerge and the nightly. Both fail under `--release`, which has
//! neither check.

use std::hint::black_box;

#[test]
#[should_panic(expected = "attempt to add with overflow")]
fn an_overflow_panics_in_the_sweeps_build() {
    let _ = black_box(u8::MAX) + black_box(1);
}

#[test]
#[should_panic(expected = "a debug assertion ran")]
fn a_false_debug_assertion_panics_in_the_sweeps_build() {
    debug_assert!(black_box(false), "a debug assertion ran");
}

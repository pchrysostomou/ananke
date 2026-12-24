//! Temporary, never committed.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::ranges::held;
use ananke_sim::sweep;

fn window_four(cut: bool, range: RangeVariants) {
    let what = if cut { "cut off" } else { "stopped" };
    for (seed, run) in sweep(20, |seed| (seed, held::window_four(seed, range, cut))) {
        println!("PROBE window 4, {what}, {range}, seed {seed}: {run:?}");
    }
}

fn as_built() -> RangeVariants {
    RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf])
}

#[test]
fn cut_off_correct() {
    window_four(true, RangeVariants::correct());
}

#[test]
fn cut_off_as_built() {
    window_four(true, as_built());
}

#[test]
fn stopped_correct() {
    window_four(false, RangeVariants::correct());
}

#[test]
fn stopped_as_built() {
    window_four(false, as_built());
}

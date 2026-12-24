//! Temporary, never committed.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::ranges::held;

#[test]
fn window_four() {
    let as_built = RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf]);
    for cut in [true, false] {
        for range in [RangeVariants::correct(), as_built] {
            for seed in 0..20 {
                let what = if cut { "cut off" } else { "stopped" };
                let run = held::window_four(seed, range, cut);
                println!("PROBE window 4 with a long log, {what}, {range}, seed {seed}: {run:?}");
            }
        }
    }
}

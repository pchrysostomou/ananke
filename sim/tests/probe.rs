//! Temporary, never merged.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::ranges::twice;

fn arms() -> [RangeVariants; 2] {
    [
        RangeVariants::correct(),
        RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf]),
    ]
}

#[test]
fn a_parent_that_split_twice() {
    for range in arms() {
        for seed in 0..ananke_sim::seeds() {
            println!(
                "TWICE {range} seed {seed}: {:?}",
                twice::twice(seed, range, false)
            );
        }
    }
}

#[test]
fn a_parent_that_split_twice_and_a_stop_between() {
    for range in arms() {
        for seed in 0..ananke_sim::seeds() {
            println!(
                "STOP {range} seed {seed}: {:?}",
                twice::twice(seed, range, true)
            );
        }
    }
}

#[test]
fn the_right_half_comes_after_its_part() {
    for range in arms() {
        for seed in 0..ananke_sim::seeds() {
            println!("LATER {range} seed {seed}: {:?}", twice::later(seed, range));
        }
    }
}

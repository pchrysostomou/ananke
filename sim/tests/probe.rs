//! Temporary, never committed.
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::ranges::held::{self, Case};

#[test]
fn window_four() {
    for seed in 0..20 {
        println!("PROBE window 4, seed {seed}: {:?}", held::window_four(seed));
    }
}

#[test]
fn window_two() {
    for case in [Case::Voter, Case::NonVoter, Case::Part] {
        for seed in 0..5 {
            let run = held::beside(seed, case, RangeVariants::correct());
            println!("PROBE built, {case:?}, seed {seed}: {}", run.is_ok());
        }
    }
}

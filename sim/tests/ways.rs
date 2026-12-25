//! Temporary, never merged.
use ananke_sim::ranges::ways::{CASES, Case, way};

fn all(cases: &[Case]) {
    for case in cases {
        let runs = ananke_sim::sweep(ananke_sim::seeds(), |seed| {
            std::panic::catch_unwind(|| way(seed, *case))
                .unwrap_or_else(|_| Err("a panic".to_owned()))
        });
        for (seed, run) in runs.iter().enumerate() {
            println!("WAY {case:?} {seed} {run:?}");
        }
    }
}

#[test]
fn the_first_half() {
    all(&CASES[..5]);
}

#[test]
fn the_second_half() {
    all(&CASES[5..]);
}

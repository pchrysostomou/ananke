//! A node that is asked for snapshots of many ranges at once does what waits between two of them
//! (`sim/takes.rs`; SHARD.md §4, Q14).
// D-NNN

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::takes::run;
use ananke_sim::{seeds, sweep, verdict};

/// The figures of each run, with the rule and without it.
#[test]
fn measured() {
    for (name, variants) in [
        ("correct", RangeVariants::correct()),
        ("in-a-row", RangeVariants::of(&[RangeVariant::TakesInARow])),
    ] {
        let runs = sweep(seeds(), |seed| {
            let report = run(seed, variants);
            println!("{name} {}", report.figures());
            report.check()
        });
        verdict(&runs).expect("every run holds");
    }
}

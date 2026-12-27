//! A node that is asked for snapshots of many ranges at once does what waits between two of them
//! (`sim/takes.rs`; SHARD.md §4, Q14).
// D-NNN

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::takes::{RANGES, Report, STILL, WAIT, run};
use ananke_sim::{seeds, sweep, verdict};

/// One run and its figures. Every check holds on it, and the full node took a snapshot of each range.
fn taken(name: &str, seed: u64, variants: RangeVariants) -> Result<Report, String> {
    let report = run(seed, variants);
    println!("{name} {}", report.figures());
    report.check()?;
    let (takes, _) = report.takes();
    if (takes as u64) < RANGES {
        return Err(format!(
            "seed {seed}: node {} took {takes} snapshots, not one of each of its {RANGES} ranges",
            report.full
        ));
    }
    Ok(report)
}

/// The full node applies something between every two of its takes. So it is never without an apply
/// for longer than [`STILL`], and no client waits longer than [`WAIT`]. On every seed.
// D-NNN
#[test]
fn a_node_applies_what_waits_between_two_takes_of_snapshots() {
    let runs = sweep(seeds(), |seed| {
        let report = taken("correct", seed, RangeVariants::correct())?;
        let mut wrong = report.beyond();
        let (_, row) = report.takes();
        if row > 1 {
            let full = report.full;
            wrong.push(format!(
                "node {full} took {row} snapshots with no apply between them"
            ));
        }
        if wrong.is_empty() {
            return Ok(());
        }
        Err(format!("seed {seed}: {}", wrong.join("; ")))
    });
    verdict(&runs).expect("no range waits for more than one take");
}

/// The pair, `TakesInARow`, on a tenth of the seeds and at least on twenty: the node as it was takes
/// its snapshots one straight after the other. On every seed there are two or more with no apply
/// between them, and a client waits longer than [`WAIT`]. The node is without an apply for longer
/// than [`STILL`] on 966 of 1 000 seeds, 19 of the first 20. Three quarters are asked for, from
/// twenty seeds on (D-061).
// D-NNN
#[test]
fn a_node_that_takes_its_snapshots_in_a_row_holds_up_every_range() {
    let variants = RangeVariants::of(&[RangeVariant::TakesInARow]);
    let count = (seeds() / 10).max(seeds().min(20));
    let runs = sweep(count, |seed| {
        let report = taken("in-a-row", seed, variants)?;
        let (_, row) = report.takes();
        let wait = report.longest_wait();
        if row < 2 || wait <= WAIT {
            return Err(format!(
                "seed {seed}: {row} takes in a row, and the longest wait of a client is {wait:?}"
            ));
        }
        Ok(report.longest_without_an_apply() > STILL)
    });
    let still = runs.iter().filter(|run| **run == Ok(true)).count() as u64;
    let runs: Vec<_> = runs.into_iter().map(|run| run.map(|_| ())).collect();
    verdict(&runs).expect("takes in a row hold up the node's clients");
    println!("without an apply for longer than {STILL:?} on {still} of {count}");
    assert!(
        count < 20 || still * 4 >= count * 3,
        "the node was without an apply for longer than {STILL:?} on only {still} of {count} seeds"
    );
}

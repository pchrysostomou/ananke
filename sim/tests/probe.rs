//! Temporary, never merged.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::ranges::mix::{Mix, mix};

fn arm(name: &str, range: RangeVariants, joins: bool, compact: bool, tell: bool) -> usize {
    let runs: Vec<Result<Mix, String>> =
        ananke_sim::sweep(ananke_sim::seeds(), |seed| mix(seed, range, joins, compact));
    let mut bad = 0;
    let mut sums = [0_usize; 9];
    for (seed, run) in runs.iter().enumerate() {
        match run {
            Ok(run) => {
                sums[0] += 1;
                sums[1] += run.beside;
                sums[2] += usize::from(run.beside > 0);
                sums[3] += run.refused;
                sums[4] += usize::from(run.overlap.is_some());
                sums[5] += usize::from(run.under.is_some());
                sums[6] += usize::from(run.over.is_some());
                sums[7] += usize::from(!run.stuck.is_empty());
                sums[8] += usize::from(!run.wrong.is_empty());
                bad += usize::from(!run.wrong.is_empty());
                println!("MIX {name} seed {seed}: {}", run.line);
                for (what, why) in [
                    ("OVERLAP", &run.overlap),
                    ("UNDER", &run.under),
                    ("OVER", &run.over),
                ] {
                    if let Some(why) = why {
                        println!("MIX {name} seed {seed} {what}: {why}");
                    }
                }
                for why in &run.wrong {
                    println!("MIX {name} seed {seed} WRONG: {why}");
                }
                if tell && (!run.wrong.is_empty() || !run.stuck.is_empty()) {
                    for line in &run.story {
                        println!("MIX {name} seed {seed} STORY: {line}");
                    }
                }
            }
            Err(why) => {
                bad += 1;
                println!("MIX {name} seed {seed} NOT BUILT: {why}");
            }
        }
    }
    println!(
        "MIX {name} TOTAL of {}: built {}, splits beside {} on {} seeds, streams refused {}, \
         overlap {}, under {}, over {}, stuck {}, wrong {}",
        runs.len(),
        sums[0],
        sums[1],
        sums[2],
        sums[3],
        sums[4],
        sums[5],
        sums[6],
        sums[7],
        sums[8]
    );
    bad
}

fn base() -> RangeVariants {
    RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf])
}

#[test]
fn changes_on_the_correct_node() {
    let bad = arm("changes, correct", RangeVariants::correct(), true, false, true);
    println!("bad {bad}");
}

#[test]
fn changes_without_the_rule() {
    let bad = arm("changes, without the rule", base(), true, false, false);
    println!("bad {bad}");
}

#[test]
fn compaction_on_the_correct_node() {
    let bad = arm("compaction, correct", RangeVariants::correct(), false, true, true);
    println!("bad {bad}");
}

#[test]
fn compaction_without_the_rule() {
    let bad = arm("compaction, without the rule", base(), false, true, false);
    println!("bad {bad}");
}

#[test]
fn both_on_the_correct_node() {
    let bad = arm("both, correct", RangeVariants::correct(), true, true, true);
    println!("bad {bad}");
}

#[test]
fn both_without_the_rule() {
    let bad = arm("both, without the rule", base(), true, true, false);
    println!("bad {bad}");
}

#[test]
fn voters_on_the_correct_node() {
    let bad = arm("voters, correct", RangeVariants::correct(), false, false, true);
    println!("bad {bad}");
}

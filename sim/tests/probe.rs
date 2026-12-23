//! Temporary, never merged.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::ranges::mix::{Mix, mix};

fn arm(name: &str, range: RangeVariants, joins: bool) -> usize {
    let runs: Vec<Result<Mix, String>> =
        ananke_sim::sweep(ananke_sim::seeds(), |seed| mix(seed, range, joins));
    let mut bad = 0;
    let (mut built, mut beside, mut with, mut refused, mut overlaps) = (0, 0, 0, 0, 0);
    let mut near = Vec::new();
    for (seed, run) in runs.iter().enumerate() {
        match run {
            Ok(run) => {
                built += 1;
                beside += run.beside;
                with += usize::from(run.beside > 0);
                refused += run.refused;
                overlaps += usize::from(run.overlap.is_some());
                near.extend(run.near);
                bad += usize::from(!run.wrong.is_empty());
                println!("MIX {name} seed {seed}: {}", run.line);
                if let Some(why) = &run.overlap {
                    println!("MIX {name} seed {seed} OVERLAP: {why}");
                }
                for why in &run.wrong {
                    println!("MIX {name} seed {seed} WRONG: {why}");
                }
            }
            Err(why) => {
                bad += 1;
                println!("MIX {name} seed {seed} NOT BUILT: {why}");
            }
        }
    }
    near.sort_unstable();
    println!(
        "MIX {name} TOTAL: {} seeds, {built} built, {bad} bad, {with} with a split beside its \
         right half and {beside} such splits, {refused} streams refused for an overlap, \
         {overlaps} seeds with the overlap clause, the nearest twenty of {}: {:?} us",
        runs.len(),
        near.len(),
        near.iter().take(20).collect::<Vec<_>>()
    );
    bad
}

fn base() -> RangeVariants {
    RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf])
}

#[test]
fn voters_on_the_correct_node() {
    assert_eq!(arm("voters, correct", RangeVariants::correct(), false), 0);
}

#[test]
fn voters_without_the_rule() {
    let bad = arm("voters, without the rule", base(), false);
    println!("bad {bad}");
}

#[test]
fn changes_on_the_correct_node() {
    let bad = arm("changes, correct", RangeVariants::correct(), true);
    println!("bad {bad}");
}

#[test]
fn changes_without_the_rule() {
    let bad = arm("changes, without the rule", base(), true);
    println!("bad {bad}");
}

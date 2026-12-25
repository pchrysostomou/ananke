//! Temporary, never merged.
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::ranges::revj6a::{What, left};
use ananke_sim::sweep;

fn arm(name: &str, node: &NodeVariants, what: What, feed: u64, threshold: bool) {
    let seeds = ananke_sim::seeds();
    let all = sweep(seeds, |seed| left(seed, node.clone(), what, feed, threshold));
    let (mut built, mut never, mut never_after) = (0, 0, 0);
    let mut took = Vec::new();
    for (seed, found) in all.iter().enumerate() {
        match found {
            Ok(found) => {
                built += 1;
                never += usize::from(found.back.is_none());
                never_after += usize::from(found.back_after_a_start.is_none());
                took.extend(found.back);
                println!("ROW {name} {seed} back {:?} waits {} removed {} after a start {:?}: {}", found.back, found.waits, found.removed, found.back_after_a_start, found.text);
            }
            Err(why) => println!("ROW {name} {seed} NOT BUILT {}", why.chars().take(200).collect::<String>()),
        }
    }
    took.sort_unstable();
    println!("SUM {name}: built {built} of {seeds}; the third range never back in {feed} s on {never}; median {:?} max {:?}; not back after one more start on {never_after}", took.get(took.len() / 2), took.last());
}

#[test]
fn leaves() {
    let correct = NodeVariants::correct();
    let old = NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]);
    for (name, node, what, threshold) in [
        ("leaves,correct", &correct, What::Leaves, true),
        ("stays,correct", &correct, What::Stays, true),
        ("leaves,node-before-D225", &old, What::Leaves, true),
        ("stays,node-before-D225", &old, What::Stays, true),
        ("leaves,correct,whole-logs", &correct, What::Leaves, false),
        ("leaves,node-before-D225,whole-logs", &old, What::Leaves, false),
    ] {
        arm(name, node, what, 20, threshold);
    }
}

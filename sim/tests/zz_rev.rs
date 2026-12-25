//! Probe of the review, never committed: whether Raft's own checks see the variant's runs.
use std::collections::BTreeMap;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::crash::crash_splitting;
use ananke_sim::{seeds, sweep};

#[test]
fn rev_raft() {
    let two = RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor]);
    for (name, variants) in [("correct", RangeVariants::correct()), ("variant", two)] {
        let said = sweep(seeds(), |seed| {
            let run = crash_splitting(seed, variants);
            let mut raft = ananke_sim::r#move::raft_checker();
            raft.extend(ananke_sim::traced(&run.records));
            let words = raft.verdict().err().unwrap_or_else(|| "passes".into());
            words.chars().filter(|c| !c.is_ascii_digit()).take(170).collect::<String>()
        });
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for words in said {
            *counts.entry(words).or_default() += 1;
        }
        println!("REV4 {name}: {counts:?}");
    }
}

//! Check 26, "a right half keeps its majority" (SHARD.md §8, #406), in its two forms on the sweep
//! of whole nodes. The fold learns of a split on its way through the trace. The plain form walks
//! the whole trace once for each split, and knows it from the first record on. Both have to find
//! the same, and on the correct system that is nothing. The runs in which both of them find the
//! same violation are the directed ones of `sim/split/first_copy.rs`, in `split.rs`.
// D-NNN

use ananke_shard::invariants::{FirstCopies, found_plainly};
use ananke_sim::{seeds, shard, sweep};

/// Every seed's run passes all its checks, and both forms of check 26 find nothing in it. A tenth
/// of the tier's seeds, since the sweep of `shard.rs` asks check 26 of every seed.
// D-NNN
#[test]
fn both_forms_of_the_first_copys_check_agree_on_whole_nodes() {
    let count = (seeds() / 10).max(seeds().min(20));
    let judged = sweep(count, |seed| -> Result<_, String> {
        let report = shard::run(seed);
        report.check()?;
        let records = &report.checked.records;
        let mut fold = FirstCopies::default();
        records.iter().for_each(|record| fold.push(record));
        let (found, plainly) = (FirstCopies::found(records), found_plainly(records));
        if found != plainly || !found.is_empty() {
            return Err(format!(
                "seed {seed}: the fold finds {found:?}, and its plain form {plainly:?}"
            ));
        }
        Ok(fold.judged())
    });
    let judged = judged.into_iter().collect::<Result<Vec<_>, _>>();
    let judged = judged.unwrap_or_else(|why| panic!("{why}"));
    let halves: usize = judged.iter().map(|(halves, _)| halves).sum();
    let passes: usize = judged.iter().map(|(_, passes)| passes).sum();
    let without = judged.iter().filter(|(halves, _)| *halves == 0).count();
    println!(
        "check 26 on {count} seeds: {halves} right halves in all, none in {without} runs, and \
         {passes} installs and deletions behind an open split"
    );
    assert!(
        halves as u64 >= count,
        "too few right halves to compare the two forms on"
    );
}

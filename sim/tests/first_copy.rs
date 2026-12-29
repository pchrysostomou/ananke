//! Check 26, "a right half keeps its majority" (SHARD.md §8, #406), in its two forms on the sweep
//! of whole nodes. The fold learns of a split on its way through the trace. The plain form walks
//! the whole trace once for each split, and knows it from the first record on. Both have to find
//! the same, and on the correct system that is nothing. The runs in which both of them find the
//! same violation are the directed ones of `sim/split/first_copy.rs`, in `split.rs`.
//!
//! The clause beside check 9 on a node whose replica has gone has two forms too, and they are compared on the
//! same runs. A replica goes in them by a move and by a merge.
// D-262
// D-287: the clause.

use ananke_shard::invariants::{AfterRemoval, FirstCopies, found_plainly, served_plainly};
use ananke_sim::{seeds, shard, sweep};

/// Every seed's run passes all its checks, and both forms of check 26 find nothing in it, nor do both forms of
/// the clause on a replica that has gone. A tenth of the tier's seeds, since the sweep of `shard.rs` asks both
/// checks of every seed.
// D-262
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
        let mut clause = AfterRemoval::default();
        let (served, plainly) = (clause.first_wrong(records), served_plainly(records));
        if served != plainly || served.is_some() {
            return Err(format!(
                "seed {seed}: the clause on a replica that has gone names record {served:?}, and its \
                 plain form {plainly:?}"
            ));
        }
        Ok((fold.judged(), clause.judged()))
    });
    let judged = judged.into_iter().collect::<Result<Vec<_>, _>>();
    let judged = judged.unwrap_or_else(|why| panic!("{why}"));
    let halves: usize = judged.iter().map(|((halves, _), _)| halves).sum();
    let passes: usize = judged.iter().map(|((_, passes), _)| passes).sum();
    let without = judged
        .iter()
        .filter(|((halves, _), _)| *halves == 0)
        .count();
    let served: u64 = judged.iter().map(|(_, (served, _))| served).sum();
    let gone: u64 = judged.iter().map(|(_, (_, gone))| gone).sum();
    println!(
        "check 26 on {count} seeds: {halves} right halves in all, none in {without} runs, and \
         {passes} installs and deletions behind an open split"
    );
    assert!(
        halves as u64 >= count,
        "too few right halves to compare the two forms on"
    );
    println!(
        "a replica that has gone: {gone} of them on {count} seeds, and {served} applies and reads \
         that the clause has judged"
    );
    assert!(gone >= count, "too few replicas went");
}

//! A second verifier's probe: check 13 on the walks of `sim/returning.rs`,
//! on the core as it was before D-196.

use ananke_sim::returning::{self, Ended, Rules};
use ananke_sim::{seeds, sweep};

/// The walks for each seed of the tier.
const WALKS: u64 = 100;

fn probe(name: &str, walk: impl Fn(u64, Rules) -> Ended + Sync + Send) {
    ananke_raft::core::ROUND_TO_THE_LAST_INDEX.store(true, std::sync::atomic::Ordering::Relaxed);
    let walked = sweep(seeds(), |seed| {
        let of_this_seed = seed * WALKS..(seed + 1) * WALKS;
        of_this_seed
            .map(|at| (at, walk(at, Rules::CORRECT).held))
            .collect::<Vec<_>>()
    });
    let walked: Vec<_> = walked.into_iter().flatten().collect();
    let joined: usize = walked.iter().map(|(_, held)| held.joined).sum();
    let untrue: usize = walked.iter().map(|(_, held)| held.untrue).sum();
    let without: usize = walked.iter().map(|(_, held)| held.without).sum();
    let short: usize = walked.iter().map(|(_, held)| held.short).sum();
    let with =
        |of: &dyn Fn(&returning::Held) -> bool| walked.iter().filter(|(_, held)| of(held)).count();
    println!(
        "PROBE {name}: {} walks, joint entries took on {joined} voters; {untrue} of them on no \
         answer of a store that was there after the change began, {without} with no replica by \
         then and {short} with another one, short of the target",
        walked.len(),
    );
    println!(
        "PROBE {name}: {} walks have one, {} of them one with a short replica; check 13 names it \
         in {} walks, and passes {} walks whole that have one, {} of them with a short replica; \
         it fails {} walks at an entry that rests on a true answer",
        with(&|held| held.first.is_some()),
        with(&|held| held.first_short.is_some()),
        with(&|held| held.failed.is_some_and(|(_, untrue)| untrue)),
        with(&|held| held.first.is_some() && held.failed.is_none()),
        with(&|held| held.first_short.is_some() && held.failed.is_none()),
        with(&|held| held.failed.is_some_and(|(_, untrue)| !untrue)),
    );
    let missed = walked
        .iter()
        .filter(|(_, held)| held.first_short.is_some() && held.failed.is_none());
    for (at, held) in missed.take(2) {
        for line in held.history.iter().rev().take(26).rev() {
            println!("PROBE {name}: passed, walk {at}: {line}");
        }
    }
    let blamed = walked
        .iter()
        .filter(|(_, held)| held.failed.is_some_and(|(_, untrue)| !untrue));
    for (at, held) in blamed.take(2) {
        for line in held.history.iter().rev().take(26).rev() {
            println!("PROBE {name}: blamed, walk {at}: {line}");
        }
    }
    assert!(joined > 0);
}

#[test]
fn plain_walks() {
    probe("plain", returning::walk);
}

#[test]
fn walks_where_leaders_sleep_on_an_answer() {
    probe("asleep", returning::walk_asleep);
}

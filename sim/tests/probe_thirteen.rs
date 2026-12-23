//! A verifier's probe: check 13 on the walks of `sim/returning.rs`, where servers leave their
//! group, delete their replica and come back, on Raft's own cores and with no bug anywhere.

use ananke_sim::returning::{self, Rules, Thirteen};
use ananke_sim::{seeds, sweep};

/// The walks for each seed of the tier.
const WALKS: u64 = 40;

#[test]
fn probe_check_13_where_servers_leave_and_come_back() {
    let walked = sweep(seeds(), |seed| {
        let of_this_seed = seed * WALKS..(seed + 1) * WALKS;
        let walked = of_this_seed.map(|walk| {
            let ended = returning::walk(walk, Rules::CORRECT);
            (walk, ended.broken, ended.counted, ended.thirteen)
        });
        walked.collect::<Vec<_>>()
    });
    let walked: Vec<_> = walked.into_iter().flatten().collect();
    let sum = |of: fn(&Thirteen) -> usize| walked.iter().map(|(.., it)| of(it)).sum::<usize>();
    let broken = walked
        .iter()
        .filter(|(_, broken, ..)| broken.is_some())
        .count();
    let returned: u64 = walked
        .iter()
        .map(|(_, _, counted, _)| counted.returned)
        .sum();
    println!(
        "PROBE {} walks, {broken} of them break another of Raft's checks, {returned} replicas made \
         where one was deleted: joint entries took on {} voters, {} at a later term by then; {} \
         had their replica deleted after it held the target under the leader, {} of them with \
         another one by then; {} never held it",
        walked.len(),
        sum(|it| it.joined),
        sum(|it| it.gone_on),
        sum(|it| it.deleted),
        sum(|it| it.again),
        sum(|it| it.never),
    );
    let failed: Vec<_> = walked.iter().filter(|(.., it)| it.why.is_some()).collect();
    let of = |held: bool, gone: bool| {
        let these = failed
            .iter()
            .filter(|(.., it)| (it.held, it.gone) == (held, gone));
        these.map(|(walk, ..)| *walk).collect::<Vec<_>>()
    };
    println!("PROBE check 13 fails {} walks", failed.len());
    for (what, held, gone) in [
        (
            "the learner held the target, and its replica was deleted since",
            true,
            true,
        ),
        (
            "the learner held the target, and its replica is the same",
            true,
            false,
        ),
        (
            "the learner never held the target under the leader",
            false,
            false,
        ),
    ] {
        let walks = of(held, gone);
        let first: Vec<_> = walks.iter().take(12).collect();
        println!("PROBE   {} walks where {what}: {first:?}", walks.len());
        for (walk, .., it) in failed
            .iter()
            .filter(|(walk, ..)| walks.first() == Some(walk))
        {
            for line in it.history.iter().rev().take(40).rev() {
                println!("PROBE     walk {walk}: {line}");
            }
        }
    }
    assert!(sum(|it| it.joined) > 0);
}

#[test]
fn probe_check_13_on_the_leader_that_stood_still() {
    let mut ran = 0;
    let mut failed = 0;
    let mut first = Vec::new();
    for seed in 0..200 {
        if let Ok(claimed) = returning::suspended(seed, Rules::CORRECT) {
            ran += 1;
            let it = claimed.ended.thirteen;
            if it.why.is_some() {
                failed += 1;
                if first.is_empty() {
                    first = it.history;
                }
            }
        }
    }
    println!("PROBE suspended: {ran} runs, check 13 fails {failed}: {first:?}");
}

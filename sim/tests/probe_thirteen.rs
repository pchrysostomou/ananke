//! A verifier's probe: check 13 on the walks of `sim/returning.rs`, where servers leave their
//! group, delete their replica and come back, on Raft's own cores and with no bug anywhere.

use ananke_sim::returning::{self, Ended, Rules, Thirteen};
use ananke_sim::{seeds, sweep};

/// The walks for each seed of the tier.
const WALKS: u64 = 40;

fn probe(name: &str, walk: impl Fn(u64, Rules) -> Ended + Sync + Send) {
    let walked = sweep(seeds(), |seed| {
        let of_this_seed = seed * WALKS..(seed + 1) * WALKS;
        let walked = of_this_seed.map(|at| {
            let ended = walk(at, Rules::CORRECT);
            (at, ended.broken, ended.counted, ended.thirteen)
        });
        walked.collect::<Vec<_>>()
    });
    let walked: Vec<_> = walked.into_iter().flatten().collect();
    let sum = |of: fn(&Thirteen) -> usize| walked.iter().map(|(.., it)| of(it)).sum::<usize>();
    let broken: Vec<_> = walked
        .iter()
        .filter_map(|(at, broken, ..)| broken.as_ref().map(|why| (at, why)))
        .collect();
    let returned: u64 = walked
        .iter()
        .map(|(_, _, counted, _)| counted.returned)
        .sum();
    println!(
        "PROBE {name}: {} walks, {} of them break another of Raft's checks {:?}, {returned} \
         replicas made where one was deleted: joint entries took on {} voters, {} at a later term \
         by then; {} had their replica deleted after it held the target under the leader, {} of \
         them with another one by then; {} never held it, and check 13 lets {} of these go",
        walked.len(),
        broken.len(),
        broken.first(),
        sum(|it| it.joined),
        sum(|it| it.gone_on),
        sum(|it| it.deleted),
        sum(|it| it.again),
        sum(|it| it.never),
        sum(|it| it.let_go),
    );
    let failed: Vec<_> = walked.iter().filter(|(.., it)| it.why.is_some()).collect();
    println!("PROBE {name}: check 13 fails {} walks", failed.len());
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
        let these: Vec<_> = failed
            .iter()
            .filter(|(.., it)| (it.held, it.gone) == (held, gone))
            .collect();
        let first: Vec<_> = these.iter().take(12).map(|(at, ..)| at).collect();
        println!(
            "PROBE {name}:   {} walks where {what}: {first:?}",
            these.len()
        );
        for (at, .., it) in these.iter().take(2) {
            println!("PROBE {name}:     walk {at}: {:?}", it.why);
            for line in it.history.iter().rev().take(32).rev() {
                println!("PROBE {name}:     walk {at}: {line}");
            }
        }
    }
    assert!(sum(|it| it.joined) > 0);
}

#[test]
fn probe_check_13_where_servers_leave_and_come_back() {
    probe("plain", returning::walk);
}

#[test]
fn probe_check_13_where_leaders_sleep_on_a_learners_answer() {
    probe("asleep", returning::walk_asleep);
}

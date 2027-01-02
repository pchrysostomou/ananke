//! Large values written to one range at once reach the followers that lack them (`sim/large.rs`; RAFT.md §1).
// D-329

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::core::{Variant, Variants};
use ananke_shard::client::{MAX_KEY_LEN, MAX_VALUE_LEN};
use ananke_sim::large::{BACK, FRAME, Lack, Large, asked, run};
use ananke_sim::{seeds, sweep, verdict};
use bytes::Bytes;

/// The most runs of a sweep, at any tier, for what they cost: a thousand with both followers behind take 2,200 CPU seconds.
const CAP: u64 = 1_000;
/// The runs of the known-broken server.
const BROKEN: u64 = 20;

fn of(name: &str, seed: u64, lack: Lack, variants: Variants) -> Large {
    let run = run(seed, lack, variants);
    println!(
        "{name} {lack:?} {seed}: written in {:?}, had by all {:?} later, never sent to {:?}: {:?}",
        run.took.0,
        run.took.1,
        run.never_sent,
        run.check()
    );
    run
}

/// Every write is answered, and every server has them all within [`BACK`].
fn holds(lack: Lack) {
    let (written, had) = (AtomicU64::new(0), AtomicU64::new(0));
    let runs = sweep(seeds().min(CAP), |seed| {
        let run = of("correct", seed, lack, Variants::correct());
        let nanos = |took: Duration| u64::try_from(took.as_nanos()).expect("small");
        written.fetch_max(nanos(run.took.0), Ordering::Relaxed);
        had.fetch_max(nanos(run.took.1), Ordering::Relaxed);
        run.check()
    });
    verdict(&runs).expect("large values reach every server, on every seed");
    println!(
        "{lack:?}: the longest of {} runs wrote for {:?} and needed {:?} of {BACK:?} after that",
        runs.len(),
        Duration::from_nanos(written.into_inner()),
        Duration::from_nanos(had.into_inner())
    );
}

/// A server was away while eighty clients wrote large values. It has them all soon after it is back.
#[test]
fn a_server_that_was_away_gets_large_values_that_it_lacks() {
    holds(Lack::One);
}

/// Two hundred clients write large values at the same moment, and both followers lack them at once. Every
/// write is answered.
#[test]
fn large_values_that_both_followers_lack_are_committed() {
    holds(Lack::Both);
}

/// A leader that counts entries and not bytes makes an append that fits no frame. Where one server was
/// away, that server gets nothing more. Where both followers lack the values, no write is answered any
/// more. It is caught on each seed where it made such an append, and those are nine of ten at least.
#[test]
fn an_append_cut_by_its_entries_alone_is_caught() {
    for (lack, lacking, words) in [
        (Lack::One, 1, "server 3 lacks what was committed"),
        (Lack::Both, 2, " writes have no answer"),
    ] {
        let mut came_about = 0;
        let runs = seeds().min(BROKEN);
        for seed in 0..runs {
            let run = of("broken", seed, lack, Variant::AppendCutByCount.into());
            if run.never_sent.len() < lacking {
                continue;
            }
            came_about += 1;
            let why = run
                .check()
                .expect_err("an append that fits no frame is never sent");
            assert!(why.ends_with(words), "{lack:?} {seed}: {why}");
            let broken = run.broken.unwrap_or_default();
            assert!(
                broken.starts_with("every message fits a frame: "),
                "{lack:?} {seed}: {broken}"
            );
        }
        println!("{lack:?}: {came_about} of {runs} runs had an append that fits no frame");
        assert!(
            came_about * 10 >= runs * 9,
            "{lack:?}: {came_about} of {runs}"
        );
    }
}

/// The largest write that a node takes reaches all three and is read back. One byte more is refused with its reason, at
/// the door. So is a split at a longer key, and by the core a change to more servers than an entry can name.
#[test]
fn the_largest_write_reaches_every_node_and_one_byte_more_is_refused() {
    // From the second range on a key begins with its number, and this one is in the first.
    let key = |len: usize| Bytes::from([b"k0".to_vec(), vec![b'-'; len - 2]].concat());
    let put = |len: usize| Command::Put {
        key: key(MAX_KEY_LEN),
        value: Bytes::from(vec![b'v'; len]),
    };
    let split = Command::Split {
        key: key(MAX_KEY_LEN + 1),
        right: 0,
    };
    let servers = (FRAME >> 10) as u64;
    let commands = vec![
        put(MAX_VALUE_LEN),
        put(MAX_VALUE_LEN + 1),
        split,
        Command::Change {
            voters: (1..=servers).collect(),
        },
        Command::Get {
            key: key(MAX_KEY_LEN),
        },
    ];
    let too_large = Outcome::Refused(SplitRefusal::TooLarge);
    let whole = Outcome::Value(Some(Bytes::from(vec![b'v'; MAX_VALUE_LEN])));
    let expected = [
        Outcome::Done,
        too_large.clone(),
        too_large.clone(),
        too_large,
        whole,
    ];
    for seed in 0..seeds().min(BROKEN) {
        let (answers, applied) = asked(seed, commands.clone());
        let same = answers
            .iter()
            .zip(&expected)
            .position(|(answer, asks)| answer != asks);
        assert_eq!(
            (answers.len(), same),
            (expected.len(), None),
            "seed {seed}: which answer is another"
        );
        assert!(
            applied[0] > 1 && applied.iter().all(|&at| at == applied[0]),
            "seed {seed}: {applied:?}"
        );
    }
}

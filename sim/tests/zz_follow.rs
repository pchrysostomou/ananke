//! Temporary, never committed: how long a change waits for its joint entry in the harnesses that
//! step the cores, under each set of the three rules, and what a leader had heard where rule 3 acts.
use ananke_raft::core::{ACCEPTED, EXTRA, HITS, STORY, Variants, WAITED};
use ananke_sim::{cores, returning, sweep};

const SETS: &[(&str, u64)] = &[("as-found", 7 << 34), ("r2", 5 << 34), ("r3", 3 << 34), ("all", 0)];

fn print(family: &str, seeds: u64, run: impl Fn(u64) + Sync + Send) {
    for (name, bits) in SETS {
        let all = sweep(seeds, |seed| {
            EXTRA.set(*bits);
            HITS.take();
            STORY.take();
            WAITED.take();
            ACCEPTED.take();
            run(seed);
            EXTRA.set(0);
            (seed, WAITED.take(), ACCEPTED.take().len(), STORY.take(), HITS.take().len())
        });
        let mut waited: Vec<u64> = all.iter().flat_map(|(_, waited, ..)| waited.clone()).collect();
        waited.sort_unstable();
        let at = |share: usize| waited.get((waited.len().max(1) - 1) * share / 1000).copied().unwrap_or(0);
        println!(
            "T {family} {name} accepted {} joint {} ticks mean {:.3} p50 {} p90 {} p99 {} p999 {} max {} acts {}",
            all.iter().map(|(_, _, accepted, ..)| accepted).sum::<usize>(),
            waited.len(),
            waited.iter().sum::<u64>() as f64 / waited.len().max(1) as f64,
            at(500), at(900), at(990), at(999), at(1000),
            all.iter().map(|(.., hits)| hits).sum::<usize>()
        );
        let mut kinds = std::collections::BTreeMap::<String, u64>::new();
        for story in all.iter().flat_map(|(_, _, _, story, _)| story) {
            *kinds.entry(story.split('#').next().unwrap_or("").to_owned()).or_default() += 1;
        }
        println!("K {family} {name} {kinds:?}");
        if *name == "r3" {
            for (seed, _, _, story, _) in all.iter().filter(|(_, _, _, story, _)| !story.is_empty()).take(6) {
                println!("F {family} {name} seed {seed}: {}", story[0]);
            }
        }
    }
}

#[test]
fn follow() {
    print("walks", 1000, |seed| {
        for walk in seed * 10..(seed + 1) * 10 {
            returning::walk(walk, returning::Rules::CORRECT);
        }
    });
    print("walks-still", 1000, |seed| {
        for walk in seed * 10..(seed + 1) * 10 {
            returning::walk_with_leaders_that_stand_still(walk, returning::Rules::CORRECT);
        }
    });
    for world in cores::schedules::WORLDS {
        if world.name.ends_with("change") {
            print(world.name, 300, |seed| {
                cores::schedules::run(world, Variants::default(), seed * 300..(seed + 1) * 300);
            });
        }
    }
}

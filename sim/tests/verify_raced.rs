//! VERIFY ONLY (the third review of D-215): whole servers on which a hand-over and a change to the
//! old leader alone race each other (`lease::raced`).

use std::collections::BTreeMap;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::lease::{self, Raced};
use ananke_sim::raft::Cluster;
use ananke_sim::{seeds, sweep};

fn tell(cluster: Cluster, variants: Variants, slow: u64, cut: bool) -> usize {
    let runs = sweep(seeds(), |seed| {
        lease::raced(cluster, seed, variants, slow, cut)
    });
    let count = |is: fn(&Raced) -> bool| runs.iter().filter(|run| is(run)).count();
    let sum = |of: fn(&Raced) -> usize| runs.iter().map(of).sum::<usize>();
    let mut standing: Vec<String> = Vec::new();
    let mut wrong: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for run in &runs {
        let Some(report) = &run.report else {
            standing.push(run.stands.clone().unwrap_or_default());
            continue;
        };
        if let Err(why) = report.check() {
            let words: String = why
                .chars()
                .filter(|c| !c.is_ascii_digit())
                .take(110)
                .collect();
            wrong.entry(words).or_default().push(report.checked.seed);
        }
    }
    println!(
        "RACED {cluster:?} {variants:?} up to {slow} ms, cut {cut}: {} seeds; handed over {}, alone \
         after it {}, somebody else elected {}, the others are back {}; {} reads by the old lease \
         after the hand-over; {} of {} reads have an answer, fewest {:?}",
        runs.len(),
        count(|run| run.handed_over),
        count(|run| run.alone),
        count(|run| run.deposed),
        count(|run| run.back),
        sum(|run| run.by_its_lease),
        sum(|run| run.answered),
        sum(|run| run.asked),
        runs.iter().map(|run| run.answered).min(),
    );
    println!("RACED standing in the end: {} seeds", standing.len());
    let short: Vec<&Raced> = runs.iter().filter(|run| run.answered < run.asked).collect();
    println!("RACED short: {} seeds", short.len());
    for run in short.iter().take(3) {
        println!(
            "RACED short: {} of {} reads have an answer",
            run.answered, run.asked
        );
        for line in &run.told {
            println!("RACED   {line}");
        }
    }
    for how in standing.iter().take(6) {
        println!("RACED standing: {how}");
    }
    for (why, seeds) in &wrong {
        println!(
            "RACED WRONG {} seeds, first {:?}: {why}",
            seeds.len(),
            &seeds[..seeds.len().min(5)]
        );
    }
    wrong.values().map(Vec::len).sum()
}

fn both(cluster: Cluster) {
    let as_built: Variants = Variant::LeaseOutlivesHandOver.into();
    let mut found = 0;
    for (slow, cut) in [(12, false)] {
        found += tell(cluster, Variants::default(), slow, cut);
        tell(cluster, as_built, slow, cut);
    }
    assert_eq!(found, 0, "seeds on which a check fails");
}

#[test]
fn verify_raced_on_one_group() {
    both(Cluster::OneGroup);
}

#[test]
fn verify_raced_on_the_node() {
    both(Cluster::Node);
}

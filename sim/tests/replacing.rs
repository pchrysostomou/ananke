//! Two lost nodes are replaced one after the other, and then any one of the three goes away
//! ([`names::replacing::course`]).
// D-321

use std::collections::BTreeMap;

use ananke_shard::identity::Variant;
use ananke_sim::names::replacing::course;
use ananke_sim::{names, seeds, sweep};

/// The most runs of the broken node, at any tier. The right node has a run on every seed.
const BROKEN: u64 = 60;

/// Each step has to come on some seed, or the course asks nothing of it.
#[test]
fn two_lost_nodes_are_replaced_one_after_the_other() {
    let runs = sweep(seeds(), |seed| course(seed, Variant::Correct));
    let all = runs.len();
    let (ran, failed): (Vec<_>, Vec<_>) = runs.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    let first = failed.first().cloned().unwrap_or_default();
    assert!(
        failed.is_empty(),
        "{} of {all} seeds, the first: {first}",
        failed.len()
    );
    let mut steps: names::replacing::Steps = BTreeMap::new();
    for (step, times) in ran.into_iter().flatten().flatten() {
        *steps.entry(step).or_default() += times;
    }
    println!("{all} seeds: {steps:?}");
    let never: Vec<_> = steps.iter().filter(|(_, times)| **times == 0).collect();
    assert!(never.is_empty(), "the course never comes to {never:?}");
    let some = ["a leader starts anew beside it", "the first starts anew"];
    assert!(
        all < 4 || some.iter().all(|step| steps.contains_key(step)),
        "the course never comes to one of {some:?}"
    );
}

/// The new store begins with an engine that is whole and has nothing, so it votes as if it had never voted.
#[test]
fn a_new_store_that_begins_with_a_whole_engine_is_caught() {
    let runs = sweep(seeds().min(BROKEN), |seed| {
        course(seed, Variant::ReplacedOpensFresh)
    });
    let all = runs.len();
    let caught = runs.into_iter().filter_map(Result::err);
    let caught: Vec<String> = caught
        .filter(|what| what.contains("before it is told so"))
        .collect();
    println!(
        "caught on {} of {all} seeds: {:?}",
        caught.len(),
        caught.first()
    );
    assert!(
        !caught.is_empty(),
        "no seed of {all} sees that the new store votes before it is told so"
    );
}

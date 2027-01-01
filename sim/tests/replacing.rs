//! Two lost nodes are replaced one after the other, and then any one of the three goes away
//! ([`ananke_sim::names::replacing`]).
// D-323

use ananke_shard::identity::Variant;
use ananke_sim::names::replacing::{Steps, course, crashes};
use ananke_sim::{seeds, sweep};

/// The most runs of the broken node, at any tier. The right node has a run on every seed.
const BROKEN: u64 = 60;

/// How many seeds are said at most where a course is red.
const SAID: usize = 12;

/// Runs `course` on every seed, and gives how often it came to each of its steps.
fn sweeps(course: impl Fn(u64) -> Result<Steps, String> + Sync + Send) -> Steps {
    let runs = sweep(seeds(), course);
    let all = runs.len();
    let (ran, failed): (Vec<_>, Vec<_>) = runs.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    for what in failed.iter().take(SAID) {
        println!("{what}");
    }
    let first = failed.first().cloned().unwrap_or_default();
    assert!(
        failed.is_empty(),
        "{} of {all} seeds, the first: {first}",
        failed.len()
    );
    let mut steps = Steps::new();
    for (step, times) in ran.into_iter().flatten().flatten() {
        *steps.entry(step).or_default() += times;
    }
    println!("{all} seeds: {steps:?}");
    let never: Vec<_> = steps.iter().filter(|(_, times)| **times == 0).collect();
    assert!(never.is_empty(), "the course never comes to {never:?}");
    steps
}

/// Runs `course` with a broken node on [`BROKEN`] seeds at most, and asks that some seed says `words`.
fn is_caught(course: impl Fn(u64) -> Result<Steps, String> + Sync + Send, words: &str) {
    let runs = sweep(seeds().min(BROKEN), course);
    let all = runs.len();
    let red: Vec<String> = runs.into_iter().filter_map(Result::err).collect();
    let caught: Vec<&String> = red.iter().filter(|what| what.contains(words)).collect();
    let (times, first) = (caught.len(), caught.first());
    println!(
        "{words:?} on {times} of {all} seeds, {} are red: {first:?}",
        red.len()
    );
    for other in red.iter().filter(|what| !what.contains(words)).take(SAID) {
        println!("other words: {other}");
    }
    assert!(times > 0, "no seed of {all} sees that {words:?}");
}

/// Each step has to come on some seed, or the course asks nothing of it.
#[test]
fn two_lost_nodes_are_replaced_one_after_the_other() {
    let steps = sweeps(|seed| course(seed, Variant::Correct));
    let some = ["a leader starts anew beside it", "the first starts anew"];
    assert!(
        seeds() < 4 || some.iter().all(|step| steps.contains_key(step)),
        "the course never comes to one of {some:?}"
    );
}

/// The same, and while the first of the two is replaced a machine loses its power at one of the writes.
#[test]
fn a_node_is_replaced_over_a_crash_at_each_of_its_writes() {
    sweeps(|seed| crashes(seed, Variant::Correct));
}

/// A node says that it has the new store before that is on its disk. So the store has its place while one list is
/// without it, and a start of that node would hear the lost store again.
#[test]
fn a_node_that_answers_before_its_write_is_caught() {
    is_caught(
        |seed| crashes(seed, Variant::TakenBeforeWritten),
        "does not have it on its disk",
    );
}

/// The second order is taken while the first new store does not know yet that it is settled.
#[test]
fn an_order_beside_a_node_that_is_not_settled_is_caught() {
    is_caught(
        |seed| crashes(seed, Variant::UnsettledTakes),
        "which is not settled",
    );
}

/// The new store begins with an engine that is whole and has nothing, so it votes as if it had never voted.
#[test]
fn a_new_store_that_begins_with_a_whole_engine_is_caught() {
    is_caught(
        |seed| course(seed, Variant::ReplacedOpensFresh),
        "before it is told so",
    );
}

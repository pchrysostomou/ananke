//! Two lost nodes are replaced one after the other, and then any one of the three goes away
//! ([`ananke_sim::names::replacing`]).
// D-323

use std::ops::Range;

use ananke_shard::identity::Variant;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::names::replacing::crashed::three_crashes;
use ananke_sim::names::replacing::old::old_store;
use ananke_sim::names::replacing::two::two_machines;
use ananke_sim::names::replacing::{Steps, course, course_of, crashes};
use ananke_sim::{seeds, sweep};

/// The most runs of the broken node, at any tier. The right node has a run on every seed.
const BROKEN: u64 = 60;

/// How many seeds are said at most where a course is red.
const SAID: usize = 12;

/// How often the first course has come to each of its steps on 1,000 seeds (run 53167235137, as in the four below).
const COURSE: [(&str, u64); 13] = [
    ("a range is cut in two", 1000),
    ("the first has its place", 1000),
    ("a leader starts anew beside it", 500),
    ("the first is settled", 1000),
    ("the first starts anew", 500),
    ("the second order waits for the first store", 1000),
    ("the second has its place", 1000),
    ("the second is settled", 1000),
    ("each range goes on without a third", 1000),
    ("two new stores take a third one in", 500),
    ("writes", 3_068_772),
    ("reads", 9_182_076),
    ("reads of what was written once", 3_060_395),
];

/// The same of the course of an old store.
const OLD: [(&str, u64); 21] = [
    ("both hear the old store", 334),
    ("one hears the old store", 333),
    ("the old store is back between S2 and S4", 125),
    ("the old store is back between the two S4", 125),
    ("the second S4 is not over then", 125),
    ("the old store is back between S4 and S6", 125),
    ("S6 is not over then", 125),
    ("the old store is back just behind S6", 125),
    ("the old store is back much later", 125),
    ("the old store is back while one of the others is away", 125),
    ("the old store is back and hears nobody", 125),
    ("the old store is back with one of the others alone", 125),
    ("it was cut off and ran on", 504),
    ("it was started again", 496),
    ("the new one has its place", 1000),
    ("the old one ends", 1000),
    ("each range goes on without a third", 1000),
    ("a range is cut in two", 1000),
    ("writes", 2_974_221),
    ("reads", 8_898_433),
    ("reads of what was written once", 2_965_810),
];

/// The same of the second course, without the steps that it has from the first.
const CRASHES: [(&str, u64); 17] = [
    ("the power goes at S2", 200),
    ("the power goes at S2, and the write is there", 31),
    ("the power goes at S2, and the write is not there", 169),
    ("the power goes at S4", 400),
    ("the power goes at S4, and the write is there", 63),
    ("the power goes at S4, and the write is not there", 337),
    ("the power goes at S5", 200),
    ("the power goes at S5, and the mark is there", 48),
    ("the power goes at S5, and the mark is not there", 152),
    ("the power goes at S6", 200),
    ("the power goes at S6, and the write is there", 37),
    ("the power goes at S6, and the write is not there", 163),
    ("nobody types it again", 416),
    (
        "the second order waits while the first store is cut off",
        500,
    ),
    ("writes", 1_921_916),
    ("reads", 5_741_572),
    ("reads of what was written once", 1_913_535),
];

/// The same of the course of three crashes.
const THREE: [(&str, u64); 13] = [
    ("the first time the power goes before S4", 615),
    ("the first time the power goes behind S4", 385),
    ("the first time the power goes before S6", 643),
    ("the first time the power goes behind S6", 357),
    ("the second time the power goes before S4", 410),
    ("the second time the power goes behind S4", 254),
    ("the second time the power goes before S6", 245),
    ("the second time the power goes behind S6", 91),
    ("each range goes on without a third", 1000),
    ("a range is cut in two", 668),
    ("writes", 1_387_462),
    ("reads", 4_138_162),
    ("reads of what was written once", 1_379_056),
];

/// The same of the course of two machines with one order.
const TWO: [(&str, u64); 9] = [
    ("one of the two has the place", 841),
    ("none has the place until one is stopped", 159),
    ("the one that is left gets the place", 575),
    ("their seconds are close", 500),
    ("each range goes on without a third", 1000),
    ("a range is cut in two", 968),
    ("writes", 1_515_380),
    ("reads", 4_521_978),
    ("reads of what was written once", 1_507_018),
];

/// The seeds of the first of the two tests that share a course, or of the second. The first has them all, up to 1,000.
/// In the night each has a half, for a course of 10,000 seeds is more than one machine has time for.
fn half(second: bool) -> Range<u64> {
    let all = seeds();
    let first = if all > 1000 { all / 2 } else { all };
    if second { first..all } else { 0..first }
}

/// Runs `course` on `these` seeds, and asks that it comes to each step of `shown` often enough.
fn holds(
    these: Range<u64>,
    course: impl Fn(u64) -> Result<Steps, String> + Sync + Send,
    shown: &[&[(&str, u64)]],
) {
    let count = these.end - these.start;
    if count == 0 {
        println!("no seed of this tier is this test's");
        return;
    }
    let steps = sweeps(these, course);
    for shown in shown {
        came(&steps, shown, count);
    }
}

/// Asks that a course came to each step of `shown` at least half as often as that says, by the `count` of its seeds.
fn came(steps: &Steps, shown: &[(&str, u64)], count: u64) {
    let times = |step| steps.get(step).copied().unwrap_or_default() as u64;
    let seldom: Vec<_> = shown
        .iter()
        .map(|&(step, of)| (step, times(step), count * of / 2000))
        .filter(|(_, times, least)| times < least)
        .collect();
    assert!(
        seldom.is_empty(),
        "the course comes too seldom to a step, which is said with its times and the least: {seldom:?}"
    );
}

/// Runs `course` on each of `these` seeds, and gives how often it came to each of its steps.
fn sweeps(these: Range<u64>, course: impl Fn(u64) -> Result<Steps, String> + Sync + Send) -> Steps {
    let runs = sweep(these.end - these.start, |nth| course(these.start + nth));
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

/// Each step has to come often enough, or the course asks nothing of it.
#[test]
fn two_lost_nodes_are_replaced_one_after_the_other() {
    holds(
        half(false),
        |seed| course(seed, Variant::Correct),
        &[&COURSE],
    );
}

/// The same on the other half of the night's seeds. It has none at the other tiers ([`half`]).
#[test]
fn two_lost_nodes_are_replaced_one_after_the_other_on_the_other_half() {
    holds(
        half(true),
        |seed| course(seed, Variant::Correct),
        &[&COURSE],
    );
}

/// The same, and while the first of the two is replaced a machine loses its power at one of the writes.
#[test]
fn a_node_is_replaced_over_a_crash_at_each_of_its_writes() {
    holds(
        half(false),
        |seed| crashes(seed, Variant::Correct),
        &[&COURSE[..9], &CRASHES],
    );
}

/// The same on the other half of the night's seeds. It has none at the other tiers ([`half`]).
#[test]
fn a_node_is_replaced_over_a_crash_at_each_of_its_writes_on_the_other_half() {
    holds(
        half(true),
        |seed| crashes(seed, Variant::Correct),
        &[&COURSE[..9], &CRASHES],
    );
}

/// The node that counts as lost runs on, or its disk is started again.
#[test]
fn a_store_that_was_replaced_ends_whenever_it_is_back() {
    holds(
        half(false),
        |seed| old_store(seed, Variant::Correct),
        &[&OLD],
    );
}

/// The same on the other half of the night's seeds. It has none at the other tiers ([`half`]).
#[test]
fn a_store_that_was_replaced_ends_whenever_it_is_back_on_the_other_half() {
    holds(
        half(true),
        |seed| old_store(seed, Variant::Correct),
        &[&OLD],
    );
}

/// Two machines get the order for one lost node.
#[test]
fn one_of_two_machines_with_one_order_gets_the_place() {
    holds(
        half(false),
        |seed| two_machines(seed, Variant::Correct),
        &[&TWO],
    );
}

/// The same on the other half of the night's seeds. It has none at the other tiers ([`half`]).
#[test]
fn one_of_two_machines_with_one_order_gets_the_place_on_the_other_half() {
    holds(
        half(true),
        |seed| two_machines(seed, Variant::Correct),
        &[&TWO],
    );
}

/// Two nodes are replaced, and three machines lose their power meanwhile.
#[test]
fn two_nodes_are_replaced_over_three_crashes() {
    holds(
        half(false),
        |seed| three_crashes(seed, Variant::Correct),
        &[&THREE],
    );
}

/// The same on the other half of the night's seeds. It has none at the other tiers ([`half`]).
#[test]
fn two_nodes_are_replaced_over_three_crashes_on_the_other_half() {
    holds(
        half(true),
        |seed| three_crashes(seed, Variant::Correct),
        &[&THREE],
    );
}

/// The old store is told that another one has its place, and goes on.
#[test]
fn an_old_store_that_goes_on_is_caught() {
    is_caught(|seed| old_store(seed, Variant::OldStoreStays), "runs on");
}

/// The new node says `Take` while one of the others hears the old store.
#[test]
fn a_new_store_that_asks_beside_the_old_one_is_caught() {
    is_caught(
        |seed| old_store(seed, Variant::TakesBesideTheOld),
        "asks for its place while the old store is heard",
    );
}

/// A node writes the store of the second machine under the count that it has given to the first one.
#[test]
fn a_count_that_is_given_twice_is_caught() {
    is_caught(
        |seed| two_machines(seed, Variant::OneCountTwice),
        "writes two stores of node",
    );
}

/// A new store has its place once one of the two others has it, and that is so for both machines.
#[test]
fn a_new_store_that_runs_after_one_answer_is_caught() {
    is_caught(
        |seed| two_machines(seed, Variant::RunsAfterOneAnswer),
        "does not have it on its disk",
    );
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

/// What fills a store leaves out the keys of its ranges, and nobody is told. Each range goes on, and the keys that are
/// written all the time soon have a value again.
#[test]
fn a_new_store_without_the_writes_from_before_it_is_caught() {
    let skips = NodeVariants::of(&[NodeVariant::TakeSkipsTheUserKeys]);
    is_caught(
        |seed| course_of(seed, skips),
        "was written once, before the first order, and a read gives Value(None)",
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

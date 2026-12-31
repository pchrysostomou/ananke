//! A node of the program that builds a new engine, and another that goes away for good (`ananke_sim::own::again`).
// D-316

use ananke_shard::identity::Variant;
use ananke_shard::variant::NodeVariant;
use ananke_sim::own::again::resized::{self, Course};
use ananke_sim::own::again::{Report, run};
use ananke_sim::{seeds, sweep, write_trace};

/// The runs of nodes that go by `rules`, each with what its check says.
fn runs(name: &str, rules: Variant) -> Vec<(Report, Result<(), String>)> {
    let runs = sweep(seeds(), |seed| {
        let mut report = run(seed, rules);
        let checked = report.check();
        if checked.is_err() && rules == Variant::Correct {
            write_trace(&format!("again-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    for (report, _) in &runs {
        println!("{name}: {}", report.figures());
    }
    runs
}

/// The two that stayed go on. On a third of the seeds at least the vote of the rebuilt store elected the other one, and on
/// a third at least it led itself.
///
/// The third is chosen by a run of 1,000 seeds, where it elected on 709 and led on 733. By such shares 20 seeds that are
/// drawn come to less than a third in 2 of 10,000 cases, and 100 seeds in none that counts.
#[test]
fn a_store_that_was_built_after_a_loss_elects_and_leads_once_another_node_is_gone() {
    let runs = runs("right", Variant::Correct);
    let on = |came: fn(&Report) -> usize| runs.iter().filter(|(run, _)| came(run) > 0).count();
    let (elected, led) = (on(|run| run.elected), on(|run| run.led));
    let seeds = runs.len();
    println!("right: of {seeds} seeds it elected the other one on {elected} and led on {led}");
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
    assert!(
        3 * elected >= seeds && 3 * led >= seeds,
        "of {seeds} seeds it elected on {elected} and led on {led}"
    );
}

/// Where such a store never votes, nobody can elect a leader of the user range any more (ananke#457).
#[test]
fn a_rebuilt_store_that_never_votes_leaves_the_user_range_without_a_leader_for_good() {
    for (_, checked) in runs("silent", Variant::RebuiltStaysSilent) {
        let why = checked.expect_err("a rebuilt store that never votes was not missed");
        assert!(why.starts_with("the two that stayed do not go on"), "{why}");
    }
}

/// The runs of `course` on nodes with `bug`, each with what its check says.
fn resized(
    name: &str,
    course: Course,
    bug: Option<NodeVariant>,
) -> Vec<(resized::Report, Result<(), String>)> {
    let runs = sweep(seeds(), |seed| {
        let mut report = resized::run(seed, course, bug);
        let checked = report.check();
        if checked.is_err() && bug.is_none() {
            write_trace(&format!("{name}-{seed}"), &report.jsonl());
        }
        report.records = Vec::new();
        (report, checked)
    });
    for (report, checked) in &runs {
        println!("{name}: {}", report.figures());
        if let Err(why) = checked {
            println!("{name}, wrong: {why}");
        }
    }
    let sum = |came: fn(&resized::Report) -> usize| -> (usize, usize) {
        let on = runs.iter().filter(|(run, _)| came(run) > 0).count();
        (runs.iter().map(|(run, _)| came(run)).sum(), on)
    };
    println!(
        "{name}, times and seeds: unmarked {:?}, marked {:?}, found {:?}, merged {:?}, led {:?}",
        sum(|run| run.halves.0 - run.halves.1),
        sum(|run| run.halves.1),
        sum(|run| run.found),
        sum(|run| run.merges),
        sum(|run| run.led)
    );
    runs
}

/// No run of `runs` is wrong.
fn right(runs: &[(resized::Report, Result<(), String>)]) {
    let wrong: Vec<&String> = runs
        .iter()
        .filter_map(|(_, is)| is.as_ref().err())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} seeds, the first: {}",
        wrong.len(),
        wrong[0]
    );
}

/// Two nodes are rebuilt one after the other, and the user range is split while the first one is. Once the third node is
/// gone for good, both halves go on by the votes of the two.
#[test]
fn both_halves_of_a_split_go_on_by_the_votes_of_two_rebuilt_stores() {
    right(&resized("split", Course::Split, None));
}

/// Where a right half has no mark as soon as its parent was told, some split comes into the parent's log before the word
/// and applies after it, and the right half votes.
#[test]
fn a_right_half_that_trusts_its_parents_word_votes_too_early() {
    let trusts = Some(NodeVariant::SplitTrustsTheParentsWord);
    let runs = resized("trusts", Course::Split, trusts);
    let caught = |is: &Result<(), String>| {
        is.as_ref()
            .is_err_and(|why| why.starts_with("a lost store: "))
    };
    let caught = runs.iter().filter(|(_, is)| caught(is)).count();
    println!("trusts: caught on {caught} of {} seeds", runs.len());
    assert!(caught > 0, "no seed of {} has caught it", runs.len());
}

/// The same with a merge while the first node is rebuilt, and one once the stores of both were told that they vote.
#[test]
fn a_merged_range_goes_on_by_the_votes_of_two_rebuilt_stores() {
    right(&resized("merge", Course::Merge, None));
}

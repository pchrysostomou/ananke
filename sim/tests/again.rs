//! A node of the program that builds a new engine, and another that goes away for good (`ananke_sim::own::again`).
// D-316

use ananke_shard::identity::Variant;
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

/// The two that stayed go on, and on one seed in ten at least the vote of the rebuilt store elected the other, and on one
/// in ten at least it led itself.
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
        10 * elected >= seeds && 10 * led >= seeds,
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

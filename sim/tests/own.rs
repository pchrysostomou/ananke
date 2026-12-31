//! Three nodes with what the program runs, over many seeds (`ananke_sim::own`).
// D-313

use std::collections::BTreeMap;

use ananke_raft::core::Variant;
use ananke_sim::own::{Report, Setup, run};
use ananke_sim::{seeds, sweep, verdict};

/// The runs of `setup` on the first `seeds` seeds, each with what its check says. Prints the figures of each,
/// and for each thing how often the runs came to it and on how many seeds.
fn runs(name: &str, seeds: u64, setup: Setup) -> Vec<(Report, Result<(), String>)> {
    let runs = sweep(seeds, |seed| {
        let mut report = run(seed, setup);
        let checked = report.check();
        report.records = Vec::new();
        (report, checked)
    });
    let mut reached: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for (report, _) in &runs {
        println!("{name}: {}", report.figures());
        for (what, times) in &report.reached {
            let of = reached.entry(what).or_default();
            *of = (of.0 + times, of.1 + 1);
        }
    }
    println!("{name}, times and seeds: {reached:?}");
    runs
}

#[test]
fn what_the_program_runs_keeps_its_word_under_faults() {
    let runs = runs("correct", seeds(), Setup::default());
    let checked: Vec<_> = runs.into_iter().map(|(_, checked)| checked).collect();
    verdict(&checked).expect("every check holds on every seed");
}

/// Measures only: it prints what each broken way says on the seeds that it is caught on, and asks for nothing
/// yet. A floor for each comes from these figures.
#[test]
fn what_the_broken_ways_come_to_is_measured() {
    let with = |variant: Variant| Setup {
        variants: variant.into(),
        ..Setup::default()
    };
    let lease = Setup {
        lease_reads: true,
        ..Setup::default()
    };
    for (name, setup) in [
        (
            "commit of an older term",
            with(Variant::CountOlderTermForCommit),
        ),
        (
            "sent before it is on the disk",
            with(Variant::SendBeforePersist),
        ),
        (
            "a round under way",
            with(Variant::ReadTakesTheRoundUnderWay),
        ),
        ("nothing to send", with(Variant::CutsAndHasNothingToSend)),
        ("a lease", lease),
    ] {
        for (_, checked) in runs(name, seeds().min(200), setup) {
            if let Err(why) = checked {
                println!("{name} CAUGHT {why}");
            }
        }
    }
}

//! A second reader: a `TimeoutNow` that brings a newer term, on whole servers.

use std::collections::BTreeMap;

use ananke_sim::{left_out, seeds, sweep};

#[test]
fn second_a_wish_brings_a_newer_term_on_whole_servers() {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let runs = sweep(seeds(), left_out::installed_first);
    for run in &runs {
        let what = match run.missed {
            Some(step) => format!("no: {step} did not come"),
            None => format!(
                "the leader of term {} asks a server in term {}, which is in term {} then; what \
                 reached it since it was cut off: {:?}",
                run.terms.0,
                run.terms.1,
                run.after,
                run.reached.keys().collect::<Vec<_>>()
            ),
        };
        *seen.entry(what).or_default() += 1;
    }
    for (what, times) in &seen {
        println!("SECOND {times} of {}: {what}", runs.len());
    }
    let newer = runs
        .iter()
        .filter(|run| run.missed.is_none() && run.terms.0 > run.terms.1 && run.after == run.terms.0)
        .count();
    println!(
        "SECOND a TimeoutNow brought a newer term on {newer} of {} seeds",
        runs.len()
    );
    assert!(newer > 0);
}

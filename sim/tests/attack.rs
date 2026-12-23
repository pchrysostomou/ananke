//! Issue 348 rests on D-035's quarantine: a replica that comes back after its node lost its
//! store votes for nobody and says so in every answer. A crash inside the re-seed must not
//! leave one that does neither (issues #99 and #100).

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_shard::variant::NodeVariants;
use ananke_sim::reseed_cut_short::{self, CutShort};

fn run(seed: u64, after: Duration) -> CutShort {
    reseed_cut_short::run(seed, after, NodeVariants::correct())
}

fn line(run: &CutShort) -> String {
    let states: Vec<String> = run
        .restated
        .iter()
        .map(|(range, state)| format!("{range}:{}", state.as_str()))
        .collect();
    format!(
        "seed {}, crash {:>5.2} ms after the refusal: {}{}; given nothing in 4 s {:?}; votes without a mark {:?}; ranges whose next leader has one: {:?}; checks: {:?}",
        run.seed,
        run.after.as_secs_f64() * 1e3,
        if run.refused_again { "refused again " } else { "" },
        states.join(" "),
        run.empty,
        run.votes,
        run.elected,
        run.check()
    )
}

/// Every moment of one seed's re-seed.
#[test]
fn no_crash_inside_a_reseed_leaves_a_replica_without_its_mark() {
    let mut bad = Vec::new();
    for step in 0..=40u32 {
        let run = run(3, Duration::from_millis(1) * step);
        println!("{}", line(&run));
        if !run.unmarked().is_empty() {
            bad.push((step, run.unmarked()));
        }
    }
    assert!(bad.is_empty(), "milliseconds and unmarked ranges: {bad:?}");
}

/// Other seeds, each at a few moments.
#[test]
fn no_crash_inside_a_reseed_leaves_a_replica_without_its_mark_on_any_seed() {
    let mut bad: BTreeMap<u64, usize> = BTreeMap::new();
    let mut runs = 0;
    let (mut voted, mut elected, mut starved) = (0, 0, 0);
    for seed in 0..ananke_sim::seeds() {
        for after in [4u64, 8, 12, 16, 20] {
            let run = run(seed, Duration::from_millis(after));
            runs += 1;
            if !run.unmarked().is_empty() {
                *bad.entry(seed).or_insert(0) += 1;
                voted += usize::from(!run.votes.is_empty());
                elected += usize::from(!run.elected.is_empty());
                starved += usize::from(!run.empty.is_empty());
            }
        }
    }
    let with = bad.values().sum::<usize>();
    println!(
        "{runs} runs: {with} leave a replica without its mark, on {} seeds; in {starved} its leader gives it nothing for 4 s, in {voted} it votes, in {elected} its vote elects a leader",
        bad.len()
    );
    assert!(bad.is_empty());
}

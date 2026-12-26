//! Temporary, never committed: the right half's first election, step by step.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::{split, sweep};

/// From the first replica of the right half and from the second to its first leader, and from the
/// split's first apply.
fn took(report: &split::Report) -> Option<(Duration, Duration, Duration)> {
    let (_, right) = report.split?;
    let made: Vec<_> = report
        .records
        .iter()
        .filter(|r| matches!(&r.event, TraceEvent::RangeCreated { range, .. } if *range == right))
        .map(|r| r.at)
        .collect();
    let split = report
        .records
        .iter()
        .find(|r| matches!(&r.event, TraceEvent::RangeSplit { right: named, .. } if *named == right))?
        .at;
    let led = report
        .records
        .iter()
        .find(|r| matches!(&r.event, TraceEvent::RaftLeader { range, .. } if *range == right))?
        .at;
    Some((
        led.duration_since(split),
        led.duration_since(*made.first()?),
        led.checked_duration_since(*made.get(1)?).unwrap_or_default(),
    ))
}

fn story(seed: u64, set: RangeVariants, name: &str) {
    let _ = ananke_raft::zz::take();
    let report = split::run(seed, set);
    let said = ananke_raft::zz::take();
    println!("== seed {seed} {name}: x {} split {:?} took {:?}", report.x, report.split, took(&report));
    let Some((_, right)) = report.split else {
        return;
    };
    let mut leaders = 0;
    for r in &report.records {
        let text = format!("{:?}", r.event);
        let of = text.contains(&format!("range: {right},")) || text.contains(&format!("right: {right},"));
        if of {
            println!("R {:?} {:?} {:?} {}", r.at, r.decided, r.node, &text[..text.len().min(400)]);
            if matches!(r.event, TraceEvent::RaftLeader { .. }) {
                leaders += 1;
            }
            if leaders == 1 && matches!(r.event, TraceEvent::RaftCommit { .. }) {
                break;
            }
        }
    }
    let mut printed = 0;
    for line in &said {
        if line.contains(&format!(" of {right} ")) || line.contains(&format!(" of {right}:")) {
            println!("S {line}");
            printed += 1;
            if printed > 60 {
                break;
            }
        }
    }
}

#[test]
fn stories() {
    for seed in [5, 7, 13, 19, 0] {
        story(seed, RangeVariants::correct(), "correct");
    }
    story(5, RangeVariants::of(&[RangeVariant::PlaceholderNeverVotes]), "never");
}

#[test]
fn spread() {
    for (name, set) in [
        ("correct", RangeVariants::correct()),
        ("never", RangeVariants::of(&[RangeVariant::PlaceholderNeverVotes])),
    ] {
        let found = sweep(1000, |seed| took(&split::run(seed, set)));
        let missing = found.iter().filter(|one| one.is_none()).count();
        for (at, what) in ["split to leader", "first made to leader", "second made to leader"].iter().enumerate() {
            let mut all: Vec<u128> = found
                .iter()
                .flatten()
                .map(|one| [one.0, one.1, one.2][at].as_micros())
                .collect();
            all.sort_unstable();
            let rank = |of: usize| all[(all.len() - 1) * of / 100];
            println!(
                "SPREAD {name}, {what}: {} runs ({missing} without), us min {} p10 {} median {} p90 {} p99 {} max {}; at or past 100 ms {}, past 50 ms {}",
                all.len(), all[0], rank(10), rank(50), rank(90), rank(99), all[all.len() - 1],
                all.iter().filter(|one| **one >= 100_000).count(),
                all.iter().filter(|one| **one >= 50_000).count(),
            );
        }
    }
}

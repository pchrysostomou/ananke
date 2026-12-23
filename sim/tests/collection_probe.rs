//! A probe of `sim/collection.rs`, never committed: what each shape builds, on how many seeds,
//! with what verdict and at what cost.

use std::collections::BTreeMap;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{self, Abandoned, Mark, Shape, SplitBorn};
use ananke_sim::{seeds, sweep};

const SHAPES: [Shape; 12] = [
    Shape::Blocked,
    Shape::Replayed,
    Shape::Restarted,
    Shape::Installed,
    Shape::Abandoned(Abandoned::NewLeader),
    Shape::Abandoned(Abandoned::JointSurvives),
    Shape::Abandoned(Abandoned::OldLeaderAgain),
    Shape::Voided,
    Shape::SplitBorn(SplitBorn::LedOut),
    Shape::SplitBorn(SplitBorn::CreatedLate),
    Shape::Unheld,
    Shape::HeldSuccess,
];

fn wanted(shape: Shape) -> bool {
    std::env::var("PROBE_SHAPES").map_or(true, |names| {
        names.is_empty() || names.split(',').any(|name| shape.name() == name)
    })
}

#[test]
fn probe() {
    let each = seeds();
    let show: u64 = std::env::var("PROBE_SHOW").ok().and_then(|n| n.parse().ok()).unwrap_or(3);
    for shape in SHAPES.into_iter().filter(|shape| wanted(*shape)) {
        for (label, variants) in [
            ("correct", RangeVariants::correct()),
            ("variant", RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker])),
        ] {
            let started = std::time::Instant::now();
            let lines = sweep(each, |seed| {
                let report = collection::run(seed, shape, variants);
                let from = report.marks.get(&Mark::Added).copied().unwrap_or(0);
                let rulings: Vec<String> = report
                    .rulings(0)
                    .iter()
                    .map(|r| format!("{}@{}{}", match &r.ruled {
                        Ok(held) => format!("g{}{:?}", held.generation, held.voters),
                        Err(cause) => format!("{cause:?}"),
                    }, r.server, if r.at < from { "<" } else { "" }))
                    .collect();
                let collections: Vec<String> = report
                    .collections(0)
                    .iter()
                    .map(|c| format!("g{}i{}by{:?}{}", c.generation, c.incarnation, report.proof_of(c), if c.at < from { "<" } else { "" }))
                    .collect();
                let start = report.records.first().map(|r| r.at);
                let took = report.records.last().and_then(|r| start.map(|s| r.at.duration_since(s)));
                (
                    seed,
                    report.unbuilt.clone(),
                    report.check().err(),
                    report.removal_proof().err(),
                    rulings,
                    collections,
                    report.moves.clone(),
                    report.read_back.clone(),
                    (report.leader, report.asker, report.records.len(), took),
                    (report.client.clone(), report.probes.len()),
                )
            });
            let elapsed = started.elapsed();
            let mut why: BTreeMap<String, (u64, u64)> = BTreeMap::new();
            for line in &lines {
                let key = format!(
                    "built={} check={} proof={} rulings={} collections={}",
                    line.1.as_ref().map_or("yes".to_owned(), |w| squash(w)),
                    line.2.as_ref().map_or("ok".to_owned(), |w| squash(w)),
                    line.3.as_ref().map_or("ok".to_owned(), |w| squash(w)),
                    line.4.join(" ").chars().filter(|c| !c.is_ascii_digit()).collect::<String>(),
                    line.5.len(),
                );
                let at = why.entry(key).or_insert((0, line.0));
                at.0 += 1;
            }
            println!("== {} {label}: {} seeds in {:?}", shape.name(), lines.len(), elapsed);
            let mut why: Vec<_> = why.into_iter().collect();
            why.sort_by_key(|(_, (n, _))| std::cmp::Reverse(*n));
            for (key, (n, first)) in why.iter().take(12) {
                println!("  {n} (first seed {first}): {key}");
            }
            for line in lines.iter().take(usize::try_from(show).unwrap()) {
                println!("  seed {}: {line:?}", line.0);
            }
        }
    }
}

fn squash(what: &str) -> String {
    let mut out = String::new();
    for c in what.chars() {
        if c.is_ascii_digit() {
            if !out.ends_with('#') {
                out.push('#');
            }
        } else {
            out.push(c);
        }
    }
    out
}

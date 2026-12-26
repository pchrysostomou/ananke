//! Temporary, never committed: why the two tests of an ignored right half name a fold more, and
//! how often a crash inside the switch keeps the new name. Runs on the base too.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{self, Shape, SplitBorn};
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::{seeds, sweep};

fn text(record: &TraceRecord) -> String {
    let text = format!("{:?}", record.event);
    let node = record.node.map_or(0, |at| u64::from(at.get()));
    format!("{:?} n{node} {}", record.at, &text[..text.len().min(210)])
}

/// Where the fold trips, the last things that the node it names says of the range before, and that
/// the correct node trips nowhere. How many of the seeds trip.
#[test]
fn words() {
    let ignores = RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf]);
    let trip = |records: &[TraceRecord]| {
        let mut folds = invariants::folded_for_moves(&[]);
        records.iter().position(|record| {
            folds.extend(std::slice::from_ref(record));
            folds.verdict_of(Fold::PlaceholderGrants).is_err()
        })
    };
    for case in [Case::Voter, Case::NonVoter] {
        let found = sweep(seeds(), |seed| {
            let run = held::beside(seed, case, ignores).expect("built");
            let right = held::beside(seed, case, RangeVariants::correct()).expect("built");
            let at = trip(&run.records);
            let mut lines = Vec::new();
            if let Some(at) = at {
                let who = run.records[at].node;
                let range = format!("range: {},", run.right);
                for record in run.records[..=at].iter().rev() {
                    let whole = format!("{:?}", record.event);
                    let of = whole.contains(&range) || whole.contains(&format!("range: {} }}", run.right));
                    let split = whole.starts_with("RangeSplit") || whole.starts_with("RaftRefused");
                    let skip = whole.starts_with("RaftAppend") || whole.starts_with("RangeUnheld");
                    if record.node == who && (of && !skip || split) && lines.len() < 9 {
                        lines.push(format!("S {}", &text(record)[..text(record).len().min(170)]));
                    }
                }
                lines.reverse();
                let before = at < run.applied;
                lines.push(format!("S seed {seed} {case:?}: the run is about node {}, trips before its split {before}", run.node));
            }
            (at.is_some(), trip(&right.records).is_some(), lines)
        });
        println!(
            "D {case:?}: trips on {} of {} seeds, on the correct node on {}",
            found.iter().filter(|one| one.0).count(),
            found.len(),
            found.iter().filter(|one| one.1).count()
        );
        for (_, _, lines) in found.iter().filter(|one| one.0).take(1) {
            println!("{}", lines.join("\n"));
        }
    }
}

/// Whether the crash kept the new name, by how many operations of the directory waited.
#[test]
fn draw() {
    for how in [SplitBorn::LedOut, SplitBorn::CreatedLate] {
        let found = sweep(seeds(), |seed| {
            let report = collection::run(seed, Shape::InTheSwitch(how), RangeVariants::correct());
            let kept = report.kept_in_the_switch();
            let of_node: Vec<_> = report
                .records
                .iter()
                .filter(|record| record.node.map(|node| u64::from(node.get())) == Some(report.asker))
                .collect();
            let crash = of_node
                .iter()
                .position(|record| matches!(record.event, TraceEvent::NodeCrashed { .. }))
                .unwrap_or(0);
            let lost: Vec<String> = of_node[..crash]
                .iter()
                .rev()
                .take_while(|record| record.at == of_node[crash].at)
                .filter_map(|record| match &record.event {
                    TraceEvent::DirectoryEntryLost { entry, op, .. } => Some(format!(
                        "{op:?} {}",
                        entry.file_name().map_or(String::new(), |name| name.to_string_lossy().into_owned())
                    )),
                    _ => None,
                })
                .collect();
            (seed, kept, lost)
        });
        let mut by = BTreeMap::<String, usize>::new();
        for (seed, kept, lost) in &found {
            let key = match kept {
                Ok(kept) => format!("kept {kept}, {} operations lost", lost.len()),
                Err(why) => format!("not in the switch: {}", &why[..why.len().min(60)]),
            };
            *by.entry(key).or_default() += 1;
            if *seed < 4 {
                println!("L {how:?} seed {seed}: {kept:?} lost {lost:?}");
            }
        }
        let first: Vec<u64> = found.iter().filter(|(_, kept, _)| *kept == Ok(true)).map(|(seed, _, _)| *seed).take(24).collect();
        println!("D {how:?}: {} seeds: {by:?}; kept first on {first:?}", found.len());
    }
}

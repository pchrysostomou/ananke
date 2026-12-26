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

/// The fold's words, and what the node says of the range up to where it trips.
#[test]
fn words() {
    let ignores = RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf]);
    for (case, of) in [
        (Case::Voter, &[13_u64, 15, 18, 0][..]),
        (Case::NonVoter, &[0, 4, 7, 14, 17, 1][..]),
    ] {
        for (nth, seed) in of.iter().enumerate() {
            let run = held::beside(*seed, case, ignores).expect("built");
            let mut folds = invariants::folded_for_moves(&[]);
            let mut trips = None;
            for (at, record) in run.records.iter().enumerate() {
                folds.extend(std::slice::from_ref(record));
                if trips.is_none() && folds.verdict_of(Fold::PlaceholderGrants).is_err() {
                    trips = Some(at);
                }
            }
            println!("W {case:?} seed {seed}: node {} right {} held {} trips {trips:?} applied {}", run.node, run.right, run.held, run.applied);
            for (fold, verdict) in folds.ends() {
                if let Err(why) = verdict {
                    println!("W   {fold:?}: {}", &why[..why.len().min(420)]);
                }
            }
            if nth > 1 {
                continue;
            }
            let range = format!("range: {},", run.right);
            let last = trips.unwrap_or(run.applied) + 1;
            let mut lines = Vec::new();
            for (at, record) in run.records[..last].iter().enumerate() {
                if record.node.map(|node| u64::from(node.get())) != Some(run.node) {
                    continue;
                }
                let line = text(record);
                let whole = format!("{:?}", record.event);
                let of_node = ["RaftRefused", "RangesRestated", "NodeCrashed", "RangeSplit"];
                let of_range = [
                    "RangePromised", "RaftVote", "RaftTerm", "RaftRecovered", "RangeCreated",
                    "RangeRemoved", "RangeReplicaCreated", "RaftSnapshotInstalled",
                ];
                if of_node.iter().any(|what| whole.starts_with(what))
                    || (whole.contains(&range) || whole.contains(&format!("range: {} }}", run.right)))
                        && of_range.iter().any(|what| whole.starts_with(what))
                {
                    lines.push(format!("S {at} {line}"));
                }
            }
            for line in lines.iter().rev().take(16).rev() {
                println!("{line}");
            }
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

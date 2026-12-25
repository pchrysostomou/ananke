//! Never committed: why the node sweep catches `MetaOverwritesByArrival` less often.
use std::collections::BTreeMap;

use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::{node_as_found, raft, raft_as_found, ranges_as_found, seeds, sweep};

fn arm(name: &str, variants: Variants, node: NodeVariants, extra: &[RangeVariant], found: bool) {
    let mut ranges = RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]);
    for v in extra {
        ranges = ranges.with(*v);
    }
    if found {
        ranges = ranges_as_found(ranges);
    }
    let runs = sweep(seeds(), |seed| {
        let report = raft::run_on_the_node(seed, variants, node, ranges);
        let verdict = report.check().err();
        let (applies, _) = raft::meta_applies_of(&report.records);
        // An update of a generation below one that meta has named, by its span's start.
        let splits = raft::splits_of(&report.records).applied;
        (seed, verdict, applies, splits)
    });
    let mut by: BTreeMap<String, usize> = BTreeMap::new();
    let mut on = Vec::new();
    for (seed, verdict, ..) in &runs {
        if let Some(why) = verdict {
            let why = format!("{why:?}");
            let kind = if why.contains("meta never goes back") {
                on.push(*seed);
                "meta never goes back".to_string()
            } else {
                why.chars().take(90).collect()
            };
            *by.entry(kind).or_default() += 1;
        }
    }
    let applies: usize = runs.iter().map(|r| r.2).sum();
    let splits: usize = runs.iter().map(|r| r.3).sum();
    println!(
        "METARATE {name}: {} runs, caught {}, {applies} meta applies, {splits} splits applied; by {by:?}; first {:?}",
        runs.len(),
        on.len(),
        on.iter().take(12).collect::<Vec<_>>()
    );
}

#[test]
fn m_joined() {
    arm("joined", Variants::default(), NodeVariants::correct(), &[], false);
}

#[test]
fn m_without_209_210() {
    arm(
        "without D-209 and D-210",
        Variants::default(),
        NodeVariants::correct(),
        &[
            RangeVariant::MetaHintOutlivesItsLeader,
            RangeVariant::RefillTurnMovesTwice,
            RangeVariant::AppliedCopyDropped,
        ],
        false,
    );
}

#[test]
fn m_without_209() {
    arm(
        "without D-209",
        Variants::default(),
        NodeVariants::correct(),
        &[RangeVariant::MetaHintOutlivesItsLeader, RangeVariant::RefillTurnMovesTwice],
        false,
    );
}

#[test]
fn m_without_210() {
    arm(
        "without D-210",
        Variants::default(),
        NodeVariants::correct(),
        &[RangeVariant::AppliedCopyDropped],
        false,
    );
}

#[test]
fn m_as_found() {
    arm(
        "everything as found",
        raft_as_found(Variants::default()),
        node_as_found(NodeVariants::correct()),
        &[],
        true,
    );
}

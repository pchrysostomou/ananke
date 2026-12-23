//! Temporary, never committed: a few figures that D-166's entry gives, as this tree has them.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{ranges_as_found, reseed, sweep};

/// Node 1's creations of range 14 and its refusals of an install of it, with their times.
fn story(records: &[TraceRecord]) -> Vec<String> {
    records
        .iter()
        .filter(|record| record.node.is_some_and(|node| node.get() == 1))
        .filter_map(|record| {
            let what = match &record.event {
                TraceEvent::RangeCreated {
                    range: 14,
                    cause,
                    floor_index,
                    ..
                } => format!("created by {} at floor {floor_index}", cause.as_str()),
                TraceEvent::RaftSnapshotStartOver {
                    range: 14, reason, ..
                } => format!("an install refused: {reason:?}"),
                TraceEvent::RangeReplicaCreated { range: 14 } => "a placeholder".to_owned(),
                TraceEvent::RangeSplit { right: 14, index, .. } => format!("split at {index}"),
                _ => return None,
            };
            Some(format!("{:?} {what}", record.at))
        })
        .collect()
}

#[test]
fn zz_facts_seed_522() {
    let buggy = RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]);
    for (name, variants) in [
        ("as found", ranges_as_found(buggy)),
        ("the variant alone", buggy),
        ("correct", RangeVariants::correct()),
    ] {
        for quiet in [608_000, 1_500, 12_500] {
            let mut schedule = raft::Schedule::draw_on_the_node(522);
            schedule.gaps[3] = Duration::from_micros(quiet);
            let run = raft::run_on(
                Cluster::Node,
                522,
                schedule,
                Variants::correct(),
                NodeVariants::correct(),
                variants,
            );
            println!("FACT 522 {name} quiet {quiet} us: {:?}", story(&run.records));
        }
    }
}

#[test]
fn zz_facts_split_after_reseed() {
    let worst = sweep(20, |seed| {
        let run = reseed::run_split_after_reseed(seed, NodeVariants::correct());
        run.records
            .iter()
            .filter_map(|record| {
                let text = format!("{:?}", record.event);
                let at = text.find("outstanding: ")? + "outstanding: ".len();
                let digits: String = text[at..].chars().take_while(char::is_ascii_digit).collect();
                digits.parse::<u64>().ok()
            })
            .max()
    });
    println!("FACT split-after-reseed, the most reads outstanding by seed: {worst:?}");
}

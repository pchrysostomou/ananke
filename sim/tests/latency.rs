//! Temporary, never committed: D-166's times from a change's commit to the collection of the
//! replica that the change dropped, at the switch and where the base traced it.
use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, r#move, sweep};

/// From the first commit that any server traces at or past the entry of the change to each of the
/// two records of the removal, and whether the replica had applied the change.
type Found = (Duration, Duration, Way);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Applied,
    CutOff,
    /// No configuration has named the node yet.
    Never,
}

fn read(records: &[TraceRecord]) -> Vec<Found> {
    let mut found: Vec<Found> = Vec::new();
    let mut first: BTreeMap<(Option<NodeId>, String), (usize, Instant)> = BTreeMap::new();
    let mut descriptors: BTreeMap<(u64, u64), (u64, Vec<u64>)> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RangeDescriptor { range, index, generation, voters, .. } => {
                descriptors.entry((*range, *generation)).or_insert((*index, voters.clone()));
            }
            TraceEvent::RangeRemoved { range, generation, kept: Some(kept), .. } => {
                let key = (record.node, format!("{:?}", record.event));
                if let Some((place, committed)) = first.get(&key) {
                    found[*place].1 = record.at.duration_since(*committed);
                    continue;
                }
                let node = u64::from(record.node.expect("a node's").get());
                let (dropped, index) = (*generation..=kept.excluded_at)
                    .find_map(|at| {
                        let (index, voters) = descriptors.get(&(*range, at))?;
                        (!voters.contains(&node)).then_some((at, *index))
                    })
                    .expect("a generation leaves the node out");
                let committed = records[..at]
                    .iter()
                    .find(|r| {
                        matches!(r.event, TraceEvent::RaftCommit { range: g, index: through, .. }
                            if g == *range && through >= index)
                    })
                    .expect("the change committed")
                    .at;
                first.insert(key, (found.len(), committed));
                let took = record.at.duration_since(committed);
                let way = match (index, dropped == *generation) {
                    (0, _) => Way::Never,
                    (_, true) => Way::Applied,
                    (_, false) => Way::CutOff,
                };
                found.push((took, took, way));
            }
            _ => {}
        }
    }
    found
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort_unstable();
    match times.last() {
        Some(last) => format!("{} from {:?} to {last:?}, {:?} at the median", times.len(), times[0], times[times.len() / 2]),
        None => "none".to_owned(),
    }
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| read(&run(seed)));
    for seeds in [20, all.len()] {
        for (what, ways) in [
            ("dropped by a change", &[Way::Applied, Way::CutOff][..]),
            ("which had applied the change", &[Way::Applied]),
            ("which had not", &[Way::CutOff]),
            ("that no configuration had named", &[Way::Never]),
        ] {
            let of = |pick: fn(&Found) -> Duration| {
                let some = all.iter().take(seeds).flatten();
                spread(some.filter(|one| ways.contains(&one.2)).map(pick).collect())
            };
            println!("LATENCY {family}, {seeds} seeds, a replica, {what}: at the switch {}", of(|one| one.0));
            println!("LATENCY {family}, {seeds} seeds, a replica, {what}: where the base traced it {}", of(|one| one.1));
        }
    }
}

#[test]
fn latency_membership() {
    print("membership", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn latency_move() {
    print("move", 1000, |seed| {
        r#move::crash_stayer(seed, RangeVariants::correct()).records
    });
}

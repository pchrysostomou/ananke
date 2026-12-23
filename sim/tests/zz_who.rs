//! Temporary, never committed: whose the replicas are that the membership sweep's nodes remove
//! on a descriptor equal to their own without ever having been voters, and those they get again.
use std::collections::BTreeMap;

use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, seeds, sweep};

#[test]
fn zz_who_membership() {
    let all = sweep(seeds(), |seed| {
        let run = membership::run_on(Cluster::Node, seed, Variants::default());
        // By node and range: how the replica that stands was made, and whether it was a voter.
        let mut own: BTreeMap<(u64, u64), (String, u64, bool)> = BTreeMap::new();
        let mut changed: BTreeMap<u64, bool> = BTreeMap::new();
        let mut seen: BTreeMap<String, u64> = BTreeMap::new();
        for record in &run.records {
            let node = record.node.map(|node| u64::from(node.get()));
            match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause,
                    voters,
                    generation,
                    ..
                } => {
                    let key = (node.unwrap(), *range);
                    let again = own.get(&key).is_some_and(|(cause, ..)| cause == "gone");
                    if again {
                        *seen
                            .entry(format!("made again on node {} by {}", key.0, cause.as_str()))
                            .or_default() += 1;
                    }
                    own.insert(
                        key,
                        (cause.as_str().to_owned(), *generation, voters.contains(&key.0)),
                    );
                }
                TraceEvent::RangeDescriptor { range, voters, .. } => {
                    let key = (node.unwrap(), *range);
                    if voters.contains(&key.0) {
                        own.get_mut(&key).unwrap().2 = true;
                    }
                }
                TraceEvent::RaftChangeAccepted { range, .. } => {
                    changed.insert(*range, true);
                }
                TraceEvent::RangeRemoved {
                    range,
                    cause: RangeRemovedCause::Collected,
                    ..
                } => {
                    let key = (node.unwrap(), *range);
                    let (cause, first, voter) =
                        own.insert(key, ("gone".to_owned(), 0, false)).unwrap();
                    let what = if voter { "a voter once" } else { "never a voter" };
                    let change = if changed.contains_key(range) { "after" } else { "before" };
                    *seen
                        .entry(format!(
                            "removed on node {}: made by {cause} at generation {first}, {what}, \
                             {change} the range's first change was accepted",
                            key.0
                        ))
                        .or_default() += 1;
                }
                _ => {}
            }
        }
        seen
    });
    let mut sum: BTreeMap<String, u64> = BTreeMap::new();
    for seen in all {
        for (what, times) in seen {
            *sum.entry(what).or_default() += times;
        }
    }
    for (what, times) in sum {
        println!("WHO {times} {what}");
    }
}

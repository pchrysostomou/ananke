//! Temporary, never committed: why some collections come later than ten timeouts after the
//! change's commit.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

fn told(records: &[TraceRecord]) -> Vec<String> {
    let mut lines = Vec::new();
    let mut seen = BTreeSet::new();
    let mut descriptors: BTreeMap<(u64, u64), (u64, Vec<u64>)> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RangeDescriptor { range, index, generation, voters, .. } => {
                descriptors.entry((*range, *generation)).or_insert((*index, voters.clone()));
            }
            TraceEvent::RangeRemoved { range, generation, kept: Some(kept), .. }
                if seen.insert((record.node, format!("{:?}", record.event))) =>
            {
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
                let since = |r: &TraceRecord| {
                    if r.at >= committed {
                        format!("+{:.3}", r.at.duration_since(committed).as_secs_f64())
                    } else {
                        format!("-{:.3}", committed.duration_since(r.at).as_secs_f64())
                    }
                };
                let mut told = Vec::new();
                for r in &records[..=at] {
                    let own = r.node == record.node;
                    let late = r.at.checked_add(Duration::from_secs(1)).unwrap() >= committed;
                    match &r.event {
                        TraceEvent::RaftCommit { range: g, index: through, .. }
                            if own && late && g == range => told.push(format!("{} it commits {through}", since(r))),
                        TraceEvent::RaftAppend { range: g, index: through, .. }
                            if own && late && g == range => told.push(format!("{} it appends {through}", since(r))),
                        TraceEvent::RaftLeader { range: g, server, term, .. }
                            if late && g == range => told.push(format!("{} {server} leads term {term}", since(r))),
                        TraceEvent::RangeDescriptor { range: g, generation, voters, .. }
                            if own && g == range => told.push(format!("{} it states g{generation} {voters:?}", since(r))),
                        TraceEvent::RangeCollectionAnswered { server, range: g, asker, generation, voters, lease, .. }
                            if *asker == node && g == range =>
                            told.push(format!("{} {server} answers g{generation:?} {voters:?} lease {lease}", since(r))),
                        TraceEvent::RangeCollectionRefused { server, range: g, asker, cause }
                            if *asker == node && g == range =>
                            told.push(format!("{} {server} refuses {cause:?}", since(r))),
                        _ => {}
                    }
                }
                lines.push(format!(
                    "node {node} range {range} own g{generation} dropped by g{dropped} at {index}, told g{}: removed {}: {}",
                    kept.excluded_at,
                    since(record),
                    told.join("; ")
                ));
            }
            _ => {}
        }
    }
    lines
}

#[test]
fn late() {
    let all = sweep(20, |seed| told(&membership::run_on(Cluster::Node, seed, Variants::default()).records));
    for (seed, lines) in all.iter().enumerate() {
        for line in lines {
            println!("LATE {seed} {line}");
        }
    }
}

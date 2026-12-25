//! Probe, never committed: what node 4 traces of votes and replicas between its commit of the split
//! and the crash.
use ananke_env::TraceEvent;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::PARENT;
use ananke_sim::split::crash::crash_splitting;
use ananke_sim::{seeds, sweep};

#[test]
fn votes() {
    for (name, variants) in [
        ("correct", RangeVariants::correct()),
        ("variant", RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor])),
    ] {
        let lines = sweep(seeds(), |seed| {
            let run = crash_splitting(seed, variants);
            let window = run.window().expect("the shape");
            let on4 = |r: &ananke_env::sim::TraceRecord| r.node.map(|n| n.get()) == Some(4);
            let records = &run.records;
            let crash = records
                .iter()
                .position(|r| matches!(r.event, TraceEvent::NodeCrashed { .. }))
                .unwrap();
            let commit = records
                .iter()
                .position(|r| {
                    matches!(r.event, TraceEvent::RaftCommit { server: 4, range: PARENT, index, .. }
                        if index >= window.split)
                })
                .unwrap();
            let sync = commit
                + records[commit..]
                    .iter()
                    .position(|r| on4(r) && matches!(r.event, TraceEvent::WalSynced { .. }))
                    .unwrap();
            let split = records[commit..crash]
                .iter()
                .position(|r| on4(r) && matches!(r.event, TraceEvent::RangeSplit { .. }))
                .map(|at| at + commit);
            let us = |a: usize, b: usize| {
                i128::from(records[b].at.as_nanos()) - i128::from(records[a].at.as_nanos())
            };
            let mut out = Vec::new();
            for at in commit + 1..crash {
                let of = &records[at];
                let kind = match &of.event {
                    TraceEvent::RaftVote { .. } => "vote",
                    TraceEvent::RaftTerm { .. } => "term",
                    TraceEvent::RaftAppend { .. } => "append",
                    TraceEvent::RaftLeader { .. } => "leader",
                    TraceEvent::RangeReplicaCreated { .. } => "replica",
                    _ => continue,
                };
                if !on4(of) {
                    continue;
                }
                let place = match split {
                    Some(split) if at > split => "after RangeSplit",
                    _ if at > sync => "after the sync",
                    _ => "before the sync",
                };
                out.push((
                    kind,
                    place,
                    format!(
                        "{name} seed {seed} right {}: {:?}, {place}, {} ns after the sync, {} ns before the crash",
                        window.right,
                        of.event,
                        us(sync, at),
                        us(at, crash)
                    ),
                ));
            }
            out
        });
        let mut counts = std::collections::BTreeMap::new();
        for (kind, place, line) in lines.into_iter().flatten() {
            *counts.entry((kind, place)).or_insert(0) += 1;
            if kind != "replica" {
                println!("VOTE {line}");
            }
        }
        println!("VOTE counts {name}: {counts:?}");
    }
}

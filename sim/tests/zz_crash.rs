//! Temporary, never committed: what stands between a commit of a split and the crash that is to
//! fall at its batch, and what the meta range is told before anybody has traced the split.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_shard::invariants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::crash::{Recovered, SplitCrash, VICTIM, crash_splitting};
use ananke_sim::split::restated::{self, crash_before_the_trace};
use ananke_sim::{split, sweep};

fn on(record: &TraceRecord, node: u64) -> bool {
    record.node.map(|at| u64::from(at.get())) == Some(node)
}

fn short(record: &TraceRecord) -> String {
    let text = format!("{:?}", record.event);
    let node = record.node.map_or(0, |at| u64::from(at.get()));
    format!("{:?} n{node} {}", record.at, &text[..text.len().min(260)])
}

/// Node 4's commit of the split and its crash.
fn places(run: &SplitCrash, split: u64) -> Option<(usize, usize)> {
    let committed = run.records.iter().position(|record| {
        matches!(record.event, TraceEvent::RaftCommit { server: VICTIM, range: split::PARENT, index, .. }
            if index >= split)
    })?;
    let crash = run.records[committed..].iter().position(|record| {
        matches!(record.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == VICTIM)
    })?;
    Some((committed, committed + crash))
}

/// The syncs of node 4 from its commit to its crash: for each, how many records it covered and
/// whether a promise follows at the same instant.
fn syncs(run: &SplitCrash, committed: usize, crash: usize) -> Vec<(u64, bool)> {
    let mut last = run.records[..committed].iter().rev().find_map(|record| match record.event {
        TraceEvent::WalSynced { up_to, .. } if on(record, VICTIM) => Some(up_to),
        _ => None,
    });
    let mut all = Vec::new();
    for at in committed..crash {
        let record = &run.records[at];
        if let TraceEvent::WalSynced { up_to, .. } = record.event {
            if on(record, VICTIM) {
                let promise = run.records[at..crash].iter().any(|next| {
                    on(next, VICTIM) && next.at == record.at && matches!(next.event, TraceEvent::RangePromised { .. })
                });
                all.push((up_to - last.unwrap_or(0), promise));
                last = Some(up_to);
            }
        }
    }
    all
}

#[test]
fn a_follower() {
    for (name, set) in [
        ("correct", RangeVariants::correct()),
        ("two batches", RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor])),
        ("never votes", RangeVariants::of(&[RangeVariant::PlaceholderNeverVotes])),
    ] {
        let found = sweep(200, |seed| {
            let run = crash_splitting(seed, set);
            let window = match run.window() {
                Ok(window) => window,
                Err(why) => return (format!("no window: {}", &why[..why.len().min(90)]), Vec::new(), Vec::new()),
            };
            let (committed, crash) = places(&run, window.split).expect("both are there");
            let back = match run.recovered() {
                Ok(Recovered::BothHalves) => "both halves".to_string(),
                Ok(Recovered::ParentAsItWas) => "P as it was, split applied".to_string(),
                Err(_) => "neither: P before the split".to_string(),
            };
            let story = if seed < 6 {
                run.records[committed.saturating_sub(4)..=crash]
                    .iter()
                    .filter(|record| on(record, VICTIM) || matches!(record.event, TraceEvent::NodeCrashed { .. }))
                    .map(short)
                    .collect()
            } else {
                Vec::new()
            };
            (back, syncs(&run, committed, crash), story)
        });
        let mut table: BTreeMap<(String, Vec<(u64, bool)>), Vec<usize>> = BTreeMap::new();
        for (seed, (back, syncs, story)) in found.iter().enumerate() {
            if !story.is_empty() && (seed == 0 || seed == 5) {
                println!("STORY {name} seed {seed}: {back}, syncs (records, a promise with it) {syncs:?}");
                for line in story {
                    println!("  {line}");
                }
            }
            table.entry((back.clone(), syncs.clone())).or_default().push(seed);
        }
        for ((back, syncs), seeds) in &table {
            println!(
                "TABLE {name}: {back}; syncs (records, a promise with it) {syncs:?}: {} seeds, the first {:?}",
                seeds.len(),
                &seeds[..seeds.len().min(6)]
            );
        }
    }
}

#[test]
fn a_leader() {
    let found = sweep(200, |seed| {
        let run = crash_before_the_trace(seed);
        let order = match run.order() {
            Ok(order) => order,
            Err(why) => return (format!("no order: {}", &why[..why.len().min(100)]), Vec::new()),
        };
        let checked = run.check().err();
        let records = &run.records[..];
        let leads = |range: u64, end: usize| {
            records[order.restated..end].iter().find_map(|record| match record.event {
                TraceEvent::RaftLeader { server, range: of, .. } if of == range => Some((server, record.at)),
                _ => None,
            })
        };
        let right = leads(order.right, order.named);
        let left = leads(split::PARENT, order.named);
        let promises = records[order.restated..order.named]
            .iter()
            .filter(|record| on(record, restated::FOLLOWER) && matches!(record.event, TraceEvent::RangePromised { vote: Some(_), .. }))
            .count();
        let mut named: BTreeMap<(u64, u64), usize> = BTreeMap::new();
        for record in &records[order.crashed..=order.named] {
            if let TraceEvent::MetaApplied { descriptors, .. } = &record.event {
                for of in descriptors {
                    *named.entry((of.range, of.generation)).or_default() += 1;
                }
            }
        }
        let folded = invariants::folded(&records[..=order.named]);
        let kind = format!(
            "check {:?}; R led before P was named {}; P led {}; promises with a vote by node 4 {promises}; named {named:?}; waiting {}",
            checked.map(|why| why[..why.len().min(120)].to_string()),
            right.is_some_and(|(server, _)| server == restated::LEADER),
            left.is_some(),
            folded.meta().waiting()
        );
        let mut story = Vec::new();
        if seed < 4 {
            for record in &records[order.restated..(order.traced + 12).min(records.len())] {
                let text = format!("{:?}", record.event);
                let of_right = text.contains(&format!("range: {},", order.right))
                    || text.contains(&format!("right: {},", order.right))
                    || text.contains(&format!("range: {} ", order.right));
                let wanted = match &record.event {
                    TraceEvent::RaftVote { pre, .. } => !pre,
                    TraceEvent::RaftLeader { .. }
                    | TraceEvent::RangesRestated { .. }
                    | TraceEvent::RangeSplit { .. }
                    | TraceEvent::RangeCreated { .. }
                    | TraceEvent::RangeReplicaCreated { .. }
                    | TraceEvent::RangePromised { .. }
                    | TraceEvent::MetaApplied { .. }
                    | TraceEvent::NodeRestarted { .. }
                    | TraceEvent::RangeDescriptor { .. } => true,
                    _ => false,
                };
                if wanted && (of_right || !matches!(record.event, TraceEvent::RaftVote { .. })) {
                    story.push(short(record));
                }
            }
        }
        (kind, story)
    });
    let mut table: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (seed, (kind, story)) in found.iter().enumerate() {
        if !story.is_empty() && seed < 2 {
            println!("STORY restated seed {seed}: {kind}");
            for line in story.iter().take(70) {
                println!("  {line}");
            }
        }
        table.entry(kind.as_str()).or_default().push(seed);
    }
    for (kind, seeds) in &table {
        println!("TABLE restated: {kind}: {} seeds, the first {:?}", seeds.len(), &seeds[..seeds.len().min(6)]);
    }
}

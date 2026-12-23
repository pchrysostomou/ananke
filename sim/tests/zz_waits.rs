//! Review only, never merged. The installed voters' waits, by the branch's fold and main's.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_shard::{invariants, rev_main};
use ananke_sim::{seeds, shard};

type Wait = (u64, u64, u64, u64, u64, Instant, Option<(Instant, String)>);

fn waits(records: &[TraceRecord]) -> (Vec<Wait>, Vec<Wait>) {
    let mut new = invariants::OneOwnerPerKey::default();
    let mut main = rev_main::OneOwnerPerKey::default();
    for record in records {
        new.push(record);
        main.push(record);
    }
    let new = new.installed_voters().iter().map(|w| {
        (w.node, w.parent, w.index, w.right, w.installed_at, w.since,
         w.ended.map(|(at, how)| (at, format!("{how:?}"))))
    });
    let main = main.installed_voters().iter().map(|w| {
        (w.node, w.parent, w.index, w.right, w.installed_at, w.since,
         w.ended.map(|(at, how)| (at, format!("{how:?}"))))
    });
    (new.collect(), main.collect())
}

fn told(records: &[TraceRecord], node: u64, parent: u64, right: u64) {
    let raft = |spans: &[(bytes::Bytes, bytes::Bytes)], range: u64| {
        spans.contains(&{
            let span = ananke_raft::store::KeyPrefix::group(range).span();
            (span.start, span.end)
        })
    };
    let mut down = false;
    for record in records {
        let of = record.node.map(|n| u64::from(n.get())).unwrap_or(0);
        let ours = of == node;
        let line = match &record.event {
            TraceEvent::RangeCreated { range, cause, floor_index, .. }
                if ours && (*range == parent || *range == right) =>
            {
                format!("created range {range} by {} at {floor_index}", cause.as_str())
            }
            TraceEvent::RangeDescriptor { range, applied, .. }
                if ours && down && (*range == parent || *range == right) =>
            {
                format!("restates range {range} at {applied}")
            }
            TraceEvent::RangeSplit { range, right: made, index, .. } if *range == parent => {
                format!("applies the split of {range} at {index} into {made}")
            }
            TraceEvent::RaftSnapshot { range, last_index, taken: false, .. }
                if ours && !down && (*range == parent || *range == right) =>
            {
                format!("reads back an install of range {range} at {last_index}")
            }
            TraceEvent::SpanInstalled { spans, .. }
                if ours && (raft(spans, parent) || raft(spans, right)) =>
            {
                format!("switch of range {}", if raft(spans, parent) { parent } else { right })
            }
            TraceEvent::RaftRefused { .. } if ours => "is refused".to_owned(),
            TraceEvent::NodeCrashed { .. } if ours => {
                down = true;
                "CRASHES".to_owned()
            }
            TraceEvent::RangesRestated { ranges, .. } if ours => {
                down = false;
                format!("closes its restatement, range {right} among them: {}", ranges.contains(&right))
            }
            _ => continue,
        };
        println!("waits     {:?} node {of} {line}", record.at);
    }
}

#[test]
fn waits_of_the_sharded_sweep() {
    let count = seeds();
    let all = ananke_sim::sweep(count, |seed| {
        let run = shard::run(seed);
        let (new, main) = waits(run.records());
        let differs = new != main;
        (seed, new, main, differs)
    });
    for (name, pick) in [("the branch", 0), ("main", 1)] {
        let mut lasted: Vec<(u64, u64, String)> = Vec::new();
        let mut hows: BTreeMap<String, usize> = BTreeMap::new();
        for (seed, new, main, _) in &all {
            for wait in if pick == 0 { new } else { main } {
                match &wait.6 {
                    Some((at, how)) => {
                        *hows.entry(how.clone()).or_default() += 1;
                        lasted.push((at.duration_since(wait.5).as_nanos() as u64, *seed, how.clone()));
                    }
                    None => *hows.entry("open".to_owned()).or_default() += 1,
                }
            }
        }
        lasted.sort();
        lasted.reverse();
        println!("waits by {name}, {count} seeds: {hows:?}; the longest that ended (ns, seed, how): {:?}", &lasted[..lasted.len().min(8)]);
        let made: Vec<_> = lasted.iter().filter(|(_, _, how)| how != "Refused").take(8).collect();
        println!("waits by {name}, {count} seeds: the longest a refusal did not end: {made:?}");
    }
    for (seed, new, main, _) in all.iter().filter(|(.., differs)| *differs) {
        let run = shard::run(*seed);
        println!("waits seed {seed}: by the branch {}, by main {}", new.len(), main.len());
        for wait in new.iter().filter(|wait| !main.contains(wait)) {
            println!("waits   only the branch: {wait:?}");
            told(run.records(), wait.0, wait.1, wait.3);
        }
        for wait in main.iter().filter(|wait| !new.contains(wait)) {
            println!("waits   only main: {wait:?}");
        }
    }
}

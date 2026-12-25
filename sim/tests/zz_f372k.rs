//! Never committed (issue #372, MARK-f372k): what seed 1252 does, and why `RecordNeverQueued` is
//! not caught on every seed.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{reseed, shard, sweep};

#[test]
fn f372k_1252() {
    let report = shard::run_of(1252, Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
    for r in report.records() {
        let node = r.node.map(|n| u64::from(n.get()));
        let say = match &r.event {
            TraceEvent::RangeCreated { range, .. } => [2, 27, 35].contains(range),
            TraceEvent::RaftRecovered { range, .. } => node == Some(3) && [2, 27, 35].contains(range),
            TraceEvent::RaftSnapshot { range, taken: false, .. } => [2, 27, 35].contains(range),
            TraceEvent::RaftRefused { .. } | TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } => true,
            TraceEvent::RangeSplit { range, .. } => [2, 27].contains(range),
            _ => false,
        };
        if say {
            println!("K1252 {:?} node {node:?} {}", r.at, format!("{:?}", r.event).chars().take(330).collect::<String>());
        }
    }
}

#[test]
fn f372k_record() {
    for plant in [true, false] {
        let node = || if plant { NodeVariants::of(&[NodeVariant::RecordNeverQueued]) } else { NodeVariants::correct() };
        let what = if plant { "plant" } else { "right" };
        let lines = sweep(100, |seed| {
            let report = reseed::run(seed, Variants::default(), node());
            let why = report.check().err().unwrap_or_default();
            let user = reseed::Report::streamed_ranges();
            let lost = report.records.iter().position(|r| {
                matches!(r.event, TraceEvent::NodeCrashed { .. })
            }).unwrap_or(0);
            // Each range's leaders in order, with whether each stood before the loss.
            let mut led: BTreeMap<u64, Vec<(u64, bool)>> = BTreeMap::new();
            // Who compacted a range before the loss, and by the end, and as what.
            let mut before: BTreeSet<(u64, u64)> = BTreeSet::new();
            let mut at_end: BTreeSet<(u64, u64)> = BTreeSet::new();
            let mut as_follower: BTreeSet<(u64, u64)> = BTreeSet::new();
            // The first leader to compact each range: whoever follows then has asked for a record.
            let mut first: BTreeMap<u64, u64> = BTreeMap::new();
            // Leaders that take office after that and are not that one.
            let mut heirs: BTreeSet<(u64, u64)> = BTreeSet::new();
            for (at, r) in report.records.iter().enumerate() {
                match r.event {
                    TraceEvent::RaftLeader { server, range, .. } if user.contains(&range) => {
                        let of = led.entry(range).or_default();
                        if of.last().map(|l| l.0) != Some(server) { of.push((server, at < lost)); }
                        if first.get(&range).is_some_and(|f| *f != server) { heirs.insert((range, server)); }
                    }
                    TraceEvent::RaftCompacted { server, range, .. } if user.contains(&range) => {
                        if at < lost { before.insert((server, range)); }
                        at_end.insert((server, range));
                        if led.get(&range).and_then(|of| of.last()).map(|l| l.0) == Some(server) {
                            first.entry(range).or_insert(server);
                        } else {
                            as_follower.insert((server, range));
                        }
                    }
                    _ => {}
                }
            }
            let by_victim: Vec<u64> = led.iter().filter(|(_, of)| of.iter().rfind(|l| l.1).map(|l| l.0) == Some(reseed::VICTIM)).map(|(r, _)| *r).collect();
            let survivors = |set: &BTreeSet<(u64, u64)>| set.iter().filter(|(s, _)| *s != reseed::VICTIM).count();
            let clause = why.split(": ").nth(1).unwrap_or("").chars().take(44).collect::<String>();
            (by_victim.len(), heirs.len(), why.is_empty(), clause.clone(), survivors(&at_end), format!(
                "KREC {what} {seed} victim-led {by_victim:?} heirs {heirs:?} compacted before {} end {} as-follower {} of 8 | {clause}",
                survivors(&before), survivors(&at_end), survivors(&as_follower)
            ))
        });
        let mut table: BTreeMap<(bool, bool, String), usize> = BTreeMap::new();
        for l in &lines { *table.entry((l.0 > 0, l.1 > 0, l.3.clone())).or_default() += 1; }
        for ((victim, heirs, clause), n) in table { println!("KTAB {what} victim-led-one {victim} heir {heirs} by {clause:?}: {n}"); }
        println!("KMIN {what} survivors' compacted replicas, least {:?} most {:?}", lines.iter().map(|l| l.4).min(), lines.iter().map(|l| l.4).max());
        for l in &lines { if plant || !l.3.is_empty() { println!("{}", l.5); } }
    }
}

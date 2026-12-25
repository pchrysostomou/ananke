//! Trial only: check 24's old rule and its new one on the same runs, and what the nodes list.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, TraceEvent};
use ananke_raft::apply::user_key_of;
use ananke_raft::core::Variants;
use ananke_shard::invariants::{Fold, folded, judged};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{raft, shard, split, sweep};
use bytes::Bytes;

/// The first form of the rule: the last entry that names a key is its writer. Says how many keys
/// it names, of those older than the switch and of those written since.
fn old_rule(records: &[TraceRecord]) -> (usize, usize) {
    let mut wrote: BTreeMap<(u64, Bytes), (u64, Instant)> = BTreeMap::new();
    let mut open: Vec<(u64, u64, Instant, Instant, Vec<Bytes>, Vec<Bytes>)> = Vec::new();
    let mut named = (0, 0);
    let mut judge = |open: &mut Vec<(u64, u64, Instant, Instant, Vec<Bytes>, Vec<Bytes>)>,
                     wrote: &BTreeMap<(u64, Bytes), (u64, Instant)>,
                     now: Option<Instant>| {
        open.retain(|(node, range, numbered, at, older, newer)| {
            if now.is_some_and(|now| *at >= now) {
                return true;
            }
            let own = |key: &&Bytes| {
                !user_key_of(key)
                    .and_then(|key| wrote.get(&(*node, Bytes::copy_from_slice(key))))
                    .is_some_and(|(of, at)| of != range && at >= numbered)
            };
            named.0 += older.iter().filter(own).count();
            named.1 += newer.iter().filter(own).count();
            false
        });
    };
    for record in records {
        judge(&mut open, &wrote, Some(record.at));
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        match &record.event {
            TraceEvent::RaftSnapshotLeft { range, older, newer, .. } => {
                open.push((node, *range, record.decided, record.at, older.clone(), newer.clone()));
            }
            TraceEvent::RaftApply { range, key: Some(key), effect: ApplyEffect::Applied, .. } => {
                wrote.insert((node, key.clone()), (*range, record.at));
            }
            TraceEvent::NodeCrashed { .. } => open.retain(|(of, ..)| *of != node),
            _ => {}
        }
    }
    named
}

fn tell(
    family: &str,
    seeds: std::ops::Range<u64>,
    run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send,
) {
    let from = seeds.start;
    let all = sweep(seeds.end - from, |seed| {
        let records = run(from + seed);
        let (mut older, mut newer) = (0, 0);
        for record in &records {
            if let TraceEvent::RaftSnapshotLeft { older: o, newer: n, .. } = &record.event {
                older += o.len();
                newer += n.len();
            }
        }
        let new = folded(&records).verdict_of(Fold::InstalledState).err();
        let others = judged(&records).installs.of_others;
        (older, newer, old_rule(&records), new, others)
    });
    let runs = all.iter().filter(|(older, newer, ..)| older + newer > 0).count();
    let (older, newer): (usize, usize) =
        all.iter().fold((0, 0), |sum, run| (sum.0 + run.0, sum.1 + run.1));
    let others: usize = all.iter().map(|run| run.4).sum();
    let left = |run: &&(usize, usize, (usize, usize), Option<String>, usize)| {
        run.3.as_ref().is_some_and(|why| why.contains("in the span that it gave up"))
    };
    let new_names = all.iter().filter(left).count();
    let old_names = all.iter().filter(|run| run.2 != (0, 0)).count();
    let old_only: Vec<usize> = all
        .iter()
        .enumerate()
        .filter(|(_, run)| run.2 != (0, 0) && run.3.is_none())
        .map(|(seed, _)| seed)
        .collect();
    let new_only = all.iter().filter(|run| run.2 == (0, 0) && left(run)).count();
    let old_keys = all.iter().fold((0, 0), |sum, run| (sum.0 + run.2.0, sum.1 + run.2.1));
    println!(
        "DELTA-C {family} {seeds:?}: runs with keys {runs}, older {older}, newer {newer}; new rule \
         names {new_names} runs, of others {others}; old rule names {old_names} runs, keys \
         {old_keys:?}; old alone {old_only:?}, new alone {new_only}; first {:?}",
        all.iter().find_map(|run| run.3.as_ref())
    );
}

fn shard_under(family: &str, seeds: std::ops::Range<u64>, node: NodeVariants) {
    tell(family, seeds, |seed| {
        shard::run_of(seed, Variants::default(), node, RangeVariants::correct()).records().to_vec()
    });
}

fn node_under(family: &str, seeds: std::ops::Range<u64>, node: NodeVariants) {
    tell(family, seeds, |seed| {
        raft::run_on_the_node(seed, Variants::default(), node, RangeVariants::correct()).records
    });
}

#[test]
fn delta_c_correct_shard() {
    shard_under("correct shard", 1000..3000, NodeVariants::correct());
}
#[test]
fn delta_c_correct_split() {
    tell("correct split", 1000..3000, |seed| split::run(seed, RangeVariants::correct()).records);
}
#[test]
fn delta_c_inside_shard() {
    shard_under("inside shard", 0..1000, NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]));
}
#[test]
fn delta_c_inside_node() {
    node_under("inside node", 0..1000, NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]));
}
#[test]
fn delta_c_none_shard() {
    shard_under("none shard", 0..1000, NodeVariants::of(&[NodeVariant::SplitAppliesInsideTheSwitch]));
}
#[test]
fn delta_c_copied_shard() {
    shard_under("copied shard", 0..1000, NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan]));
}
#[test]
fn delta_c_control_shard() {
    shard_under("control shard", 0..300, NodeVariants::correct());
}
#[test]
fn delta_c_control_split() {
    tell("control split", 0..100, |seed| split::run(seed, RangeVariants::correct()).records);
}

//! Temporary, never merged: how long a range is without its third replica after a lost store.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::{Instant, RangeCause, StartOver, TraceEvent};
use ananke_raft::invariants::{no_vote_after_a_loss, settled_once};
use ananke_sim::{lease, shard, sweep, traced};

struct Loss {
    node: u64,
    at: Instant,
    want: BTreeMap<u64, u64>,
    got: BTreeMap<u64, String>,
}

fn short(what: &str) -> String {
    what.replace('\n', " ").chars().take(260).collect()
}

fn run(seed: u64) -> Vec<String> {
    let report = shard::run(seed);
    let checked = &report.checked;
    let back = checked.sends_back_to_a_refuser();
    let verdict = report
        .check()
        .and_then(|()| checked.right_half_held())
        .and_then(|()| checked.writes_keep_their_seq())
        .and_then(|()| back.as_ref().map(|_| ()).map_err(Clone::clone))
        .and_then(|()| lease::promises_kept(seed, &checked.records, &checked.schedule.drifts));
    let votes = no_vote_after_a_loss(traced(&checked.records))
        .and_then(|()| settled_once(traced(&checked.records)));
    let mut committed: BTreeMap<u64, u64> = BTreeMap::new();
    let mut boot: BTreeSet<u64> = BTreeSet::new();
    let mut losses: Vec<Loss> = Vec::new();
    let mut overlaps = 0;
    let mut last = Instant::from_nanos(0);
    for record in &checked.records {
        last = record.at;
        let moved = match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Bootstrap,
                ..
            } => {
                boot.insert(*range);
                None
            }
            TraceEvent::RaftCommit { range, index, .. } => {
                let known = committed.entry(*range).or_default();
                *known = (*known).max(*index);
                None
            }
            TraceEvent::RaftRefused { server, .. } => {
                for loss in losses.iter_mut().filter(|loss| loss.node == *server) {
                    for range in loss.want.keys() {
                        loss.got.entry(*range).or_insert_with(|| "again".to_owned());
                    }
                }
                losses.push(Loss {
                    node: *server,
                    at: record.at,
                    want: committed.clone(),
                    got: BTreeMap::new(),
                });
                None
            }
            TraceEvent::RaftSnapshotStartOver {
                reason: StartOver::Overlaps,
                ..
            } => {
                overlaps += 1;
                None
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => Some((*server, *range, *index)),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => Some((*server, *range, *last_index)),
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                ..
            } => Some((*server, *range, *applied)),
            _ => None,
        };
        let Some((server, range, index)) = moved else {
            continue;
        };
        for loss in losses.iter_mut().filter(|loss| loss.node == server) {
            if loss.want.get(&range).is_some_and(|want| index >= *want) {
                let took = record.at.duration_since(loss.at).as_micros();
                loss.got.entry(range).or_insert_with(|| took.to_string());
            }
        }
    }
    let mut lines = vec![format!(
        "SEED {seed} losses {} overlaps {overlaps} votes {} verdict {}",
        losses.len(),
        votes.map_or_else(|why| short(&why), |()| "ok".to_owned()),
        verdict.map_or_else(|why| short(&why), |()| "ok".to_owned())
    )];
    for (number, loss) in losses.iter().enumerate() {
        for range in loss.want.keys() {
            let kind = match *range {
                0 | 1 => "system",
                range if boot.contains(&range) => "named",
                _ => "right",
            };
            let left = last.duration_since(loss.at).as_micros();
            let got = loss
                .got
                .get(range)
                .cloned()
                .unwrap_or_else(|| format!("never{left}"));
            lines.push(format!("BACK {seed} {number} {} {range} {kind} {got}", loss.node));
        }
    }
    lines
}

fn part(which: u64) {
    let half = ananke_sim::seeds() / 2;
    let all = sweep(half, |seed| {
        let seed = seed + which * half;
        catch_unwind(AssertUnwindSafe(|| run(seed)))
            .unwrap_or_else(|_| vec![format!("SEED {seed} PANIC")])
    });
    for line in all.iter().flatten() {
        println!("{line}");
    }
    assert_eq!(all.len() as u64, half, "every seed was run");
}

#[test]
fn back_0() {
    part(0);
}

#[test]
fn back_1() {
    part(1);
}

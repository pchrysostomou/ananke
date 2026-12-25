//! Temporary, never merged (issue #372): how long a range is without a replica that a lost store
//! held, read only of the ranges that the node was a voter of.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::{Instant, RangeCause, TraceEvent};
use ananke_sim::{shard, sweep};

struct Loss {
    node: u64,
    at: Instant,
    want: BTreeMap<u64, u64>,
    voters: BTreeMap<u64, BTreeSet<u64>>,
    can_at_loss: BTreeMap<u64, usize>,
    left: BTreeSet<u64>,
    got: BTreeMap<u64, String>,
    applied: BTreeMap<u64, u64>,
}

fn run(seed: u64) -> Vec<String> {
    let report = shard::run(seed);
    let checked = &report.checked;
    let mut committed: BTreeMap<u64, u64> = BTreeMap::new();
    let mut stacks: BTreeMap<(u64, u64), Vec<(u64, BTreeSet<u64>)>> = BTreeMap::new();
    let mut known: BTreeMap<u64, (u64, BTreeSet<u64>)> = BTreeMap::new();
    let mut boot: BTreeSet<u64> = BTreeSet::new();
    let mut lost: BTreeSet<u64> = BTreeSet::new();
    let mut down: BTreeSet<u64> = BTreeSet::new();
    let mut leader: BTreeMap<u64, (u64, Instant)> = BTreeMap::new();
    let mut losses: Vec<Loss> = Vec::new();
    let mut last = Instant::from_nanos(0);
    let mut more: Vec<String> = Vec::new();
    let mut hurt: BTreeMap<(u64, u64), BTreeMap<String, (u64, u64)>> = BTreeMap::new();
    let mut crash: BTreeMap<u64, u64> = BTreeMap::new();
    let mut crashes = 0;
    for record in &checked.records {
        last = record.at;
        let now = record.at.duration_since(Instant::from_nanos(0)).as_micros() as u64;
        if let Some(node) = record.node {
            let node = u64::from(node.get());
            let (path, rot) = match &record.event {
                TraceEvent::BlockRotted { path, .. } => (Some(path), 1),
                TraceEvent::WriteTorn { path, .. } => (Some(path), 0),
                _ => (None, 0),
            };
            if let Some(path) = path {
                let dir = path
                    .parent()
                    .and_then(|dir| dir.file_name())
                    .map_or(String::new(), |dir| dir.to_string_lossy().into_owned());
                let file = path
                    .file_name()
                    .map_or(String::new(), |file| file.to_string_lossy().into_owned());
                let kind: String = format!("{dir}/{file}")
                    .chars()
                    .filter(|c| !c.is_ascii_digit() && !c.is_whitespace())
                    .collect();
                let entry = hurt.entry((node, now)).or_default().entry(kind).or_default();
                entry.0 += rot;
                entry.1 += 1 - rot;
            }
        }
        match &record.event {
            TraceEvent::NodeCrashed { node } => {
                crashes += 1;
                crash.insert(u64::from(node.get()), now);
                more.push(format!("CRASH {seed} {} {now}", node.get()));
            }
            TraceEvent::RaftRefused { server, reason } => {
                more.push(format!(
                    "LOSS {seed} {} {server} {now} crashed {} {}",
                    losses.len(),
                    crash.get(server).copied().unwrap_or(0),
                    reason.replace('\n', " ")
                ));
            }
            _ => {}
        }
        let mut moved = None;
        let mut settled: Option<u64> = None;
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                voters,
                ..
            } => {
                if *cause == RangeCause::Bootstrap {
                    boot.insert(*range);
                }
                known
                    .entry(*range)
                    .or_insert_with(|| (0, voters.iter().copied().collect()));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                ..
            } => {
                let all: BTreeSet<u64> = old.iter().chain(new).copied().collect();
                let stack = stacks.entry((*range, *server)).or_default();
                stack.retain(|(at, _)| at < index);
                stack.push((*index, all.clone()));
                if *index == 0 && !all.is_empty() {
                    known.entry(*range).or_insert((0, all));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let most = committed.entry(*range).or_default();
                *most = (*most).max(*index);
                if let Some(stack) = stacks.get(&(*range, *server))
                    && let Some((at, all)) = stack.iter().rev().find(|(at, _)| at <= index)
                    && known.get(range).is_none_or(|(now, _)| at > now)
                {
                    known.insert(*range, (*at, all.clone()));
                    settled = Some(*range);
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                for loss in losses.iter_mut().filter(|loss| loss.node == *server) {
                    for range in loss.want.keys() {
                        loss.got.entry(*range).or_insert_with(|| "again".to_owned());
                    }
                }
                lost.insert(*server);
                leader.retain(|_, (by, _)| by != server);
                let voters: BTreeMap<u64, BTreeSet<u64>> = known
                    .iter()
                    .map(|(range, (_, all))| (*range, all.clone()))
                    .collect();
                losses.push(Loss {
                    node: *server,
                    at: record.at,
                    want: committed.clone(),
                    can_at_loss: voters
                        .iter()
                        .map(|(range, all)| (*range, all.difference(&lost).count()))
                        .collect(),
                    voters,
                    left: BTreeSet::new(),
                    got: BTreeMap::new(),
                    applied: BTreeMap::new(),
                });
            }
            TraceEvent::RaftLeader { server, range, .. } => {
                leader.insert(*range, (*server, record.at));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" && leader.get(range).map(|(by, _)| by) == Some(server) => {
                leader.remove(range);
            }
            TraceEvent::NodeCrashed { node } => {
                let gone = u64::from(node.get());
                down.insert(gone);
                leader.retain(|_, (by, _)| *by != gone);
            }
            TraceEvent::NodeRestarted { node, .. } => {
                down.remove(&u64::from(node.get()));
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => moved = Some((*server, *range, *index)),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => moved = Some((*server, *range, *last_index)),
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                ..
            } => moved = Some((*server, *range, *applied)),
            _ => {}
        }
        if let Some(range) = settled {
            for loss in &mut losses {
                if loss.want.contains_key(&range) && !known[&range].1.contains(&loss.node) {
                    loss.left.insert(range);
                }
            }
        }
        let Some((server, range, index)) = moved else {
            continue;
        };
        for loss in losses.iter_mut().filter(|loss| loss.node == server) {
            let most = loss.applied.entry(range).or_default();
            *most = (*most).max(index);
            if loss.want.get(&range).is_some_and(|want| index >= *want) {
                let took = record.at.duration_since(loss.at).as_micros();
                loss.got.entry(range).or_insert_with(|| took.to_string());
            }
        }
    }
    let none = BTreeSet::new();
    let mut lines = vec![format!(
        "SEED {seed} losses {} crashes {crashes} heal {} end {}",
        losses.len(),
        checked
            .last_heal
            .duration_since(Instant::from_nanos(0))
            .as_micros(),
        last.duration_since(Instant::from_nanos(0)).as_micros(),
    )];
    lines.append(&mut more);
    for ((node, at), kinds) in &hurt {
        let kinds: Vec<String> = kinds
            .iter()
            .map(|(kind, (rot, torn))| format!("{kind}:{rot}:{torn}"))
            .collect();
        lines.push(format!("HURT {seed} {node} {at} {}", kinds.join(" ")));
    }
    for (number, loss) in losses.iter().enumerate() {
        for (range, want) in &loss.want {
            let kind = match *range {
                0 | 1 => "system",
                range if boot.contains(&range) => "named",
                _ => "right",
            };
            let was = loss.voters.get(range).unwrap_or(&none);
            let now = known.get(range).map_or(&none, |(_, all)| all);
            let rest = last.duration_since(loss.at).as_micros();
            let got = loss
                .got
                .get(range)
                .cloned()
                .unwrap_or_else(|| format!("never{rest}"));
            let led = leader.get(range).map_or("none".to_owned(), |(by, at)| {
                format!("{by}@{}", last.duration_since(*at).as_micros())
            });
            lines.push(format!(
                "ROW {seed} {number} {} {range} {kind} {got} was {} is {} left {} can {}of{} canend {}of{} leader {led} up {} applied {} want {want} lostat {}",
                loss.node,
                u8::from(was.contains(&loss.node)),
                u8::from(now.contains(&loss.node)),
                u8::from(loss.left.contains(range)),
                loss.can_at_loss.get(range).copied().unwrap_or(0),
                was.len(),
                now.difference(&lost).count(),
                now.len(),
                u8::from(!down.contains(&loss.node)),
                loss.applied.get(range).copied().unwrap_or(0),
                loss.at.duration_since(Instant::from_nanos(0)).as_micros(),
            ));
        }
    }
    lines
}

/// The seeds `[which * each, (which + 1) * each)`: the count is here, since the trial runner
/// takes at most 1,000 seeds.
fn part(which: u64, each: u64) {
    let all = sweep(each, |seed| {
        let seed = seed + which * each;
        catch_unwind(AssertUnwindSafe(|| run(seed)))
            .unwrap_or_else(|_| vec![format!("SEED {seed} PANIC")])
    });
    for line in all.iter().flatten() {
        println!("{line}");
    }
    assert_eq!(all.len() as u64, each, "every seed was run");
}

#[test]
fn ten_thousand_0() {
    part(0, 5000);
}

#[test]
fn ten_thousand_1() {
    part(1, 5000);
}

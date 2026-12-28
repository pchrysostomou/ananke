//! The balance check of SHARD.md §8 read a second time over a whole run, from the outside (D-NNN).
//!
//! The check ([`Balance`]) folds one record after another and keeps what each node has. This reading
//! keeps nothing. It lists the changes of the cluster as moments and the faults as stretches, and says from
//! them when a window is open. Wherever the cluster is judged in one, it counts the replicas and the
//! leaders anew, from the last record back to the first. [`agrees`] holds the two against each other.
//!
//! `crates/ananke-shard/src/invariants/balance/tests.rs` does the same after every record of a short trace.
//! A run of 118 ranges has millions of records, so this reading leaves out those that speak of no node, no
//! replica, no office and no fault. The fold gets them all.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_shard::invariants::balance::{After, Balance};

/// What a reading found, up to the first state that is out of balance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reading {
    /// The windows, each with what it follows and when it opened.
    pub windows: Vec<(After, Instant)>,
    /// When the cluster was out of balance for the first time, and in the window after what.
    pub broken: Option<(Instant, After)>,
}

/// Whether a record speaks of a node, a replica, an office or a fault.
fn speaks(event: &TraceEvent) -> bool {
    match event {
        TraceEvent::RaftTerm { role, .. } => *role != "leader",
        event => {
            strike(event).is_some()
                || matches!(
                    event,
                    TraceEvent::NodeAdded { .. }
                        | TraceEvent::NodeRemoved { .. }
                        | TraceEvent::RangeCreated { .. }
                        | TraceEvent::RangeRemoved { .. }
                        | TraceEvent::RangesRestated { .. }
                        | TraceEvent::RaftRefused { .. }
                        | TraceEvent::RaftReseeded { .. }
                        | TraceEvent::RaftLeader { .. }
                        | TraceEvent::RaftRecovered { .. }
                )
        }
    }
}

/// A fault, by its kind and the nodes that it strikes.
type Fault = (&'static str, u64, u64);

fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

/// The fault that a record begins, with `true`, or ends. A crash ends a pause too, which [`read`] adds, and
/// begins none where the node was removed and has no replica.
fn strike(event: &TraceEvent) -> Option<(Fault, bool)> {
    let of = |kind, from: NodeId, to: NodeId| (kind, id(from), id(to));
    Some(match event {
        TraceEvent::NodeCrashed { node } => (("down", id(*node), 0), true),
        TraceEvent::NodeRestarted { node } => (("down", id(*node), 0), false),
        TraceEvent::NodePaused { node } => (("paused", id(*node), 0), true),
        TraceEvent::NodeResumed { node } => (("paused", id(*node), 0), false),
        TraceEvent::PartitionStarted { .. } => (("cut", 0, 0), true),
        TraceEvent::PartitionHealed { .. } => (("cut", 0, 0), false),
        TraceEvent::LinkBlocked { from, to } => (of("blocked", *from, *to), true),
        TraceEvent::LinkUnblocked { from, to } => (of("blocked", *from, *to), false),
        TraceEvent::LinkLimited { from, to, .. } => (of("limited", *from, *to), true),
        TraceEvent::LinkUnlimited { from, to } => (of("limited", *from, *to), false),
        TraceEvent::FramesHeld { from, to, .. } => (of("held", *from, *to), true),
        TraceEvent::FramesReleased { from, to, .. } => (of("held", *from, *to), false),
        _ => return None,
    })
}

/// The replicas and the leaders of each node.
type Loads = BTreeMap<u64, [u64; 2]>;

/// What each node has after `said`: those that count, and those that were removed. The last word on a
/// replica decides, and on an office that of its highest term.
fn loads(bootstrap: u64, said: &[&TraceRecord]) -> [Loads; 2] {
    let mut known: BTreeSet<u64> = (1..=bootstrap).collect();
    let (mut removed, mut lost) = (BTreeSet::new(), BTreeSet::new());
    // The replicas that are decided, and the nodes of which every one is.
    let (mut replicas, mut whole) = (BTreeMap::new(), BTreeSet::new());
    // Who left which office later on (or each of its own), and each range's leader of the highest term with
    // whether it left.
    let (mut left, mut offices) = (BTreeSet::new(), BTreeMap::new());
    for record in said.iter().rev() {
        let on = record.node.map_or(0, id);
        match &record.event {
            TraceEvent::NodeAdded { node } => {
                known.insert(*node);
            }
            TraceEvent::NodeRemoved { node } => {
                removed.insert(*node);
            }
            TraceEvent::RangeCreated { range, .. } if !whole.contains(&on) => {
                replicas.entry((on, *range)).or_insert(true);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                left.insert((on, Some(*range)));
                if !whole.contains(&on) {
                    replicas.entry((on, *range)).or_insert(false);
                }
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                if whole.insert(on) {
                    for range in ranges {
                        replicas.entry((on, *range)).or_insert(true);
                    }
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                lost.insert(*server);
                whole.insert(*server);
                left.insert((*server, None));
            }
            TraceEvent::RaftReseeded { server, .. } => {
                lost.insert(*server);
            }
            TraceEvent::RaftTerm { server, range, .. }
            | TraceEvent::RaftRecovered { server, range, .. } => {
                left.insert((*server, Some(*range)));
            }
            TraceEvent::NodeCrashed { node } => {
                left.insert((id(*node), None));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let gone =
                    left.contains(&(*server, None)) || left.contains(&(*server, Some(*range)));
                let held = offices.entry(*range).or_insert((*term, *server, gone));
                if held.0 <= *term {
                    *held = (*term, *server, gone);
                }
            }
            _ => {}
        }
    }
    let of = |node: &u64| {
        let held = replicas
            .iter()
            .filter(|((on, _), held)| on == node && **held);
        let led = offices
            .values()
            .filter(|(_, server, gone)| server == node && !gone);
        (*node, [held.count() as u64, led.count() as u64])
    };
    let counted = known
        .iter()
        .filter(|node| !removed.contains(*node) && !lost.contains(*node));
    [counted.map(of).collect(), removed.iter().map(of).collect()]
}

/// Whether no node that counts is more than a tenth of the mean away from it, with its replicas or with its
/// leaders, and none that was removed has any.
fn even(bootstrap: u64, said: &[&TraceRecord]) -> bool {
    let [counted, removed] = loads(bootstrap, said);
    let nodes = counted.len() as u64;
    let near = |which: usize| {
        let total: u64 = counted.values().map(|load| load[which]).sum();
        let off = |load: &[u64; 2]| (load[which] * nodes).abs_diff(total);
        total > 0 && counted.values().all(|load| 10 * off(load) <= total)
    };
    near(0) && near(1) && removed.values().all(|load| *load == [0, 0])
}

/// Reads the whole trace of a cluster that started with the nodes 1 to `bootstrap`: the windows `bound` after
/// each change in `after`, and the first state in one that is out of balance.
#[must_use]
pub fn read(bootstrap: u64, bound: Duration, after: &[After], records: &[TraceRecord]) -> Reading {
    let mut reading = Reading {
        windows: Vec::new(),
        broken: None,
    };
    let Some(end) = records.last().map(|record| record.at) else {
        return reading;
    };
    let said = records.iter().filter(|record| speaks(&record.event));
    let said: Vec<&TraceRecord> = said.collect();
    // Each change: when it was, after how many of `said`, and what it is. An instant is a change before the
    // records that are traced at it.
    let mut changes: Vec<(Instant, usize, After)> = Vec::new();
    for what in after {
        if let After::Instant(at) = *what
            && at <= end
        {
            changes.push((at, said.partition_point(|record| record.at < at), *what));
        }
    }
    let mut seen = BTreeSet::new();
    // Each fault: from how many of `said` on, until how many, and when it ended.
    let mut faults: Vec<(usize, usize, Instant)> = Vec::new();
    let mut lasting: BTreeMap<Fault, usize> = BTreeMap::new();
    for (n, record) in said.iter().enumerate() {
        let node = match record.event {
            TraceEvent::NodeAdded { node } => Some((node, false)),
            TraceEvent::NodeRemoved { node } => Some((node, true)),
            _ => None,
        };
        if let Some((node, gone)) = node {
            let first = gone || (node > bootstrap && !seen.contains(&(node, true)));
            if seen.insert((node, gone)) && first {
                let what = if gone {
                    After::Removed(node)
                } else {
                    After::Added(node)
                };
                changes.push((record.at, n + 1, what));
            }
        }
        let mut struck: Vec<(Fault, bool)> = strike(&record.event).into_iter().collect();
        if let TraceEvent::NodeCrashed { node } = record.event {
            let [_, removed] = loads(bootstrap, &said[..n]);
            let empty = removed
                .get(&id(node))
                .is_some_and(|[replicas, _]| *replicas == 0);
            struck.retain(|_| !empty);
            struck.push((("paused", id(node), 0), false));
        }
        for (fault, begins) in struck {
            if begins {
                lasting.entry(fault).or_insert(n + 1);
            } else if let Some(from) = lasting.remove(&fault) {
                faults.push((from, n + 1, record.at));
            }
        }
    }
    faults.extend(lasting.into_values().map(|from| (from, usize::MAX, end)));
    changes.sort_by_key(|(at, n, _)| (*n, *at));

    let mut latest = None;
    for n in 0..=said.len() {
        let next = said.get(n).map(|record| record.at);
        let begin = n.checked_sub(1).map(|last| said[last].at);
        // Nothing changes until the next of `said` but the time, and what an instant brings.
        let mut parts = vec![(begin.unwrap_or(Instant::from_nanos(0)), begin.is_some())];
        let instants = changes.iter().filter(|(at, after, what)| {
            *after == n
                && matches!(what, After::Instant(_))
                && begin.is_none_or(|begin| *at > begin)
        });
        parts.extend(instants.map(|(at, ..)| (*at, false)));
        for (part, (from, record)) in parts.iter().enumerate() {
            let to = parts.get(part + 1).map(|(at, _)| *at).or(next);
            let known = changes.partition_point(|(at, after, _)| (*after, *at) <= (n, *from));
            let Some((changed, _, what)) = known.checked_sub(1).map(|last| changes[last]) else {
                continue;
            };
            let under = faults
                .iter()
                .any(|(begun, over, _)| *begun <= n && n < *over);
            if under || !after.contains(&what) {
                continue;
            }
            let ended = faults.iter().filter(|(_, over, _)| *over <= n);
            let calm = ended.map(|(.., ended)| *ended).max();
            let Some(opens) = changed.max(calm.unwrap_or(changed)).checked_add(bound) else {
                continue;
            };
            let at = opens.max(*from);
            let judged = (*record && opens <= *from) || to.map_or(at <= end, |to| at < to);
            if !judged {
                continue;
            }
            let begun = faults.iter().filter(|(begun, ..)| *begun <= n).count();
            if latest.replace((known, begun)) != Some((known, begun)) {
                reading.windows.push((what, at));
            }
            if !even(bootstrap, &said[..n]) {
                reading.broken = Some((at, what));
                return reading;
            }
        }
    }
    reading
}

/// Whether the check, once it has folded all of `records`, says what [`read`] says: the same windows, opened at
/// the same instants, and the same first moment that is out of balance.
///
/// # Errors
///
/// What the two say, if it is not the same.
pub fn agrees(
    check: &Balance,
    (bootstrap, bound, after): (u64, Duration, &[After]),
    records: &[TraceRecord],
) -> Result<(), String> {
    let again = read(bootstrap, bound, after, records);
    let windows = check.windows().iter();
    let windows: Vec<(After, Instant)> = windows.map(|w| (w.after, w.opened)).collect();
    let said = check.verdict();
    let same = match (&said, again.broken) {
        (Ok(()), None) => true,
        (Err(why), Some((at, what))) => {
            why.ends_with(&format!(", at {at:?}, in the window after {what:?}"))
        }
        _ => false,
    };
    if windows == again.windows && same {
        return Ok(());
    }
    Err(format!(
        "the balance check and its second reading differ: {said:?} with {windows:?}, against {again:?}"
    ))
}

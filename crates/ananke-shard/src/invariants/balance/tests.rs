//! The balance check on records written by hand and on the traces of the rebalancer's model.
//!
//! Every trace that is short enough is read twice: by the check, one record after another, and by
//! [`judged`], which takes each state anew from all the records before it. [`read`] compares the
//! two after every record.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Environment, RangeCause, RangeRemovedCause, RecoveredAs, Rng};
use ananke_raft::ServerId;
use bytes::Bytes;

use super::*;
use crate::rebalance::Settings;
use crate::rebalance::model::{BOOTSTRAP, FAULTY, Run, TICK, as_splits_leave_it, loads};

/// What a check is told: how many nodes the cluster starts with, 1 and up, the bound, and what a
/// window follows.
struct Case {
    bootstrap: u64,
    bound: Duration,
    after: Vec<After>,
}

/// The bound of the traces that are written by hand, in nanoseconds.
const BOUND: u64 = 100;

/// The replicas and the leaders of each node.
type Loads = BTreeMap<u64, [u64; 2]>;

/// The loads that `records` leave: of the nodes that count, and of those that were removed. This
/// goes backwards, and the last record that speaks of a replica or of an office decides.
fn stand(bootstrap: u64, records: &[TraceRecord]) -> [Loads; 2] {
    let mut known: BTreeSet<u64> = (1..=bootstrap).collect();
    let (mut removed, mut lost) = (BTreeSet::new(), BTreeSet::new());
    // The replicas that are decided, and the nodes of which all are.
    let (mut replicas, mut settled) = (BTreeMap::new(), BTreeSet::new());
    // Who left which office, or all, and each range's office of the highest term.
    let (mut left, mut offices) = (BTreeSet::new(), BTreeMap::new());
    // D-316: the replicas, or whole nodes, of which nothing older counts, and those that since then
    // were told or said that they stand on a rebuilt store.
    let mut ended: BTreeSet<(u64, Option<u64>)> = BTreeSet::new();
    let (mut told, mut said) = (BTreeSet::new(), BTreeSet::new());
    for record in records.iter().rev() {
        let on = record.node.map_or(0, |node| u64::from(node.get()));
        let over = |server: u64, range: u64| {
            ended.contains(&(server, None)) || ended.contains(&(server, Some(range)))
        };
        match &record.event {
            TraceEvent::RaftVotesAgain { server, range, .. } => {
                if !over(*server, *range) {
                    told.insert((*server, *range));
                }
            }
            TraceEvent::NodeAdded { node } => {
                known.insert(*node);
            }
            TraceEvent::NodeRemoved { node } => {
                removed.insert(*node);
            }
            TraceEvent::RangeCreated { range, .. } if !settled.contains(&on) => {
                replicas.entry((on, *range)).or_insert(true);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                left.insert((on, Some(*range)));
                ended.insert((on, Some(*range)));
                if !settled.contains(&on) {
                    replicas.entry((on, *range)).or_insert(false);
                }
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                if settled.insert(on) {
                    for range in ranges {
                        replicas.entry((on, *range)).or_insert(true);
                    }
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                lost.insert(*server);
                settled.insert(*server);
                left.insert((*server, None));
                ended.insert((*server, None));
            }
            TraceEvent::RaftReseeded { server, range } => {
                lost.insert(*server);
                if !over(*server, *range) {
                    said.insert((*server, *range));
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => {
                left.insert((*server, Some(*range)));
            }
            TraceEvent::RaftRecovered { server, range, .. } => {
                left.insert((*server, Some(*range)));
            }
            TraceEvent::NodeCrashed { node } => {
                left.insert((u64::from(node.get()), None));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let out = [None, Some(*range)].map(|which| left.contains(&(*server, which)));
                let held = offices.entry(*range).or_insert((*term, *server, out));
                if held.0 <= *term {
                    *held = (*term, *server, out);
                }
            }
            _ => {}
        }
    }
    let load = |id: &u64| {
        let held = replicas.iter().filter(|((on, _), held)| on == id && **held);
        let leads = offices.values();
        let leads = leads.filter(|(_, server, out)| server == id && *out == [false, false]);
        (*id, [held.count() as u64, leads.count() as u64])
    };
    let heals = |id: u64| {
        told.iter().any(|(on, _)| *on == id) && !said.difference(&told).any(|(on, _)| *on == id)
    };
    let counts = |id: &&u64| !removed.contains(*id) && (!lost.contains(*id) || heals(**id));
    [
        known.iter().filter(counts).map(load).collect(),
        removed.iter().map(load).collect(),
    ]
}

/// No node is further from the mean than a tenth of the mean, and there is a mean.
fn even(bootstrap: u64, records: &[TraceRecord]) -> bool {
    let [counted, removed] = stand(bootstrap, records);
    let nodes = counted.len() as u64;
    let near = |which: usize| {
        let total: u64 = counted.values().map(|load| load[which]).sum();
        let off = |load: &[u64; 2]| (load[which] * nodes).abs_diff(total);
        total > 0 && counted.values().all(|load| off(load) * 10 <= total)
    };
    near(0) && near(1) && removed.values().all(|load| *load == [0, 0])
}

/// The faults that the last of `records` begins, with `true`, and that it ends.
fn faults(bootstrap: u64, records: &[TraceRecord]) -> Vec<(Fault, bool)> {
    let Some((last, before)) = records.split_last() else {
        return Vec::new();
    };
    match &last.event {
        TraceEvent::NodeCrashed { node } => {
            let [_, removed] = stand(bootstrap, before);
            let gone = removed.get(&u64::from(node.get()));
            let missed = gone.is_none_or(|[replicas, _]| *replicas > 0);
            let down = missed.then_some((Fault::Down(*node), true));
            down.into_iter()
                .chain([(Fault::Paused(*node), false)])
                .collect()
        }
        TraceEvent::NodeRestarted { node } => vec![(Fault::Down(*node), false)],
        TraceEvent::NodePaused { node } => vec![(Fault::Paused(*node), true)],
        TraceEvent::NodeResumed { node } => vec![(Fault::Paused(*node), false)],
        TraceEvent::PartitionStarted { .. } => vec![(Fault::Partition, true)],
        TraceEvent::PartitionHealed { .. } => vec![(Fault::Partition, false)],
        TraceEvent::LinkBlocked { from, to } => vec![(Fault::Blocked(*from, *to), true)],
        TraceEvent::LinkUnblocked { from, to } => vec![(Fault::Blocked(*from, *to), false)],
        TraceEvent::LinkLimited { from, to, .. } => vec![(Fault::Limited(*from, *to), true)],
        TraceEvent::LinkUnlimited { from, to } => vec![(Fault::Limited(*from, *to), false)],
        TraceEvent::FramesHeld { from, to, .. } => vec![(Fault::Held(*from, *to), true)],
        TraceEvent::FramesReleased { from, to, .. } => vec![(Fault::Held(*from, *to), false)],
        _ => Vec::new(),
    }
}

/// How many changes and how many faults there were: the same for two moments of one window only.
type Era = [usize; 2];

/// The window that `records` leave when no other record has come by `now`: what it follows and
/// when it opens. `None` if a fault lasts or the last change is one that no window follows.
fn window(case: &Case, records: &[TraceRecord], now: Instant) -> Option<(After, Instant, Era)> {
    // An instant is a change before the records that are traced at it.
    let instants = case.after.iter().filter_map(|after| match after {
        After::Instant(at) if *at <= now => Some((*at, 0, *after)),
        _ => None,
    });
    let mut changes: Vec<(Instant, usize, After)> = instants.collect();
    let (mut lasting, mut calm, mut begun) = (BTreeSet::new(), Instant::from_nanos(0), 0);
    let mut seen = BTreeSet::new();
    for (n, record) in records.iter().enumerate() {
        let what = match record.event {
            TraceEvent::NodeAdded { node } => Some((node, false, After::Added(node))),
            TraceEvent::NodeRemoved { node } => Some((node, true, After::Removed(node))),
            _ => None,
        };
        if let Some((node, removed, after)) = what {
            let first = removed || (node > case.bootstrap && !seen.contains(&(node, true)));
            if seen.insert((node, removed)) && first {
                changes.push((record.at, n + 1, after));
            }
        }
        for (fault, begins) in faults(case.bootstrap, &records[..=n]) {
            if begins {
                begun += 1;
                lasting.insert(fault);
            } else if lasting.remove(&fault) {
                calm = record.at;
            }
        }
    }
    let (changed, _, after) = *changes.iter().max_by_key(|(at, n, _)| (*at, *n))?;
    let named = case.after.contains(&after) && lasting.is_empty();
    let opens = changed.max(calm).checked_add(case.bound)?;
    named.then_some((after, opens, [changes.len(), begun]))
}

/// The moments that are judged since the record before the last of `records`, each with its
/// window and with whether the cluster is even then.
fn judged(case: &Case, records: &[TraceRecord]) -> Vec<(Instant, After, Era, bool)> {
    let Some((last, before)) = records.split_last() else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut from = before.last().map(|record| record.at);
    let instants = case.after.iter().filter_map(|after| match after {
        After::Instant(at) if *at <= last.at && from.is_none_or(|from| *at > from) => Some(*at),
        _ => None,
    });
    let mut stops: Vec<Instant> = instants.collect();
    stops.sort_unstable();
    stops.push(last.at);
    // Between two records nothing changes but the time.
    for (nth, to) in stops.into_iter().enumerate() {
        if let Some(from) = from
            && let Some((after, opens, era)) = window(case, before, from)
            && opens < to
            && (opens > from || (opens == from && nth > 0))
        {
            found.push((opens, after, era, even(case.bootstrap, before)));
        }
        from = Some(to);
    }
    if let Some((after, opens, era)) = window(case, records, last.at)
        && opens <= last.at
    {
        found.push((last.at, after, era, even(case.bootstrap, records)));
    }
    found
}

/// Folds `trace`, and compares the check after each record with the second reading.
fn read(case: &Case, trace: &[TraceRecord]) -> Balance {
    let mut check = Balance::new(1..=case.bootstrap, case.bound, case.after.clone());
    let mut windows: Vec<Window> = Vec::new();
    let (mut latest, mut broken) = (None, false);
    for n in 1..=trace.len() {
        let record = &trace[n - 1];
        check.push(record);
        for (at, after, era, even) in judged(case, &trace[..n]) {
            if broken {
                break;
            }
            if latest.replace(era) != Some(era) {
                windows.push(Window {
                    after,
                    opened: at,
                    judged: 0,
                });
            }
            windows.last_mut().expect("a window").judged += 1;
            broken = !even;
        }
        assert_eq!(check.windows(), windows, "after {n} records, {record:?}");
        let verdict = check.verdict();
        assert_eq!(verdict.is_err(), broken, "after {n} records: {verdict:?}");
    }
    check
}

/// Records written by hand.
#[derive(Clone, Default)]
struct Script(Vec<TraceRecord>);

impl Script {
    /// `event` on `node`, or on none if that is 0, at `at` nanoseconds.
    fn at(&mut self, at: u64, node: u64, event: TraceEvent) -> &mut Self {
        let at = Instant::from_nanos(at);
        self.0.push(TraceRecord {
            at,
            decided: at,
            node: (node > 0).then(|| id(node)),
            event,
        });
        self
    }

    /// Nothing happens, at `at`.
    fn tick(&mut self, at: u64) -> &mut Self {
        let to = Instant::from_nanos(at);
        self.at(at, 0, TraceEvent::TimeAdvanced { to })
    }

    /// `server` takes office for `range`.
    fn leads(&mut self, at: u64, server: u64, range: u64, term: u64) -> &mut Self {
        let event = TraceEvent::RaftLeader {
            server,
            range,
            term,
            last_index: 1,
        };
        self.at(at, server, event)
    }

    /// Every replica of range 0 traces `event`, 40 after the one before.
    fn registers(&mut self, at: u64, event: &TraceEvent) -> &mut Self {
        for n in 0..3 {
            self.at(at + 40 * n, n + 1, event.clone());
        }
        self
    }
}

fn id(node: u64) -> NodeId {
    NodeId::new(u32::try_from(node).expect("small"))
}

fn created(range: u64) -> TraceEvent {
    TraceEvent::RangeCreated {
        range,
        cause: RangeCause::Snapshot,
        parent: None,
        start: Bytes::new(),
        end: Bytes::new(),
        generation: 1,
        voters: vec![1, 2, 3],
        floor_index: 0,
        floor_term: 0,
        incarnation: 1,
    }
}

fn deleted(range: u64) -> TraceEvent {
    TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 1,
        cause: RangeRemovedCause::Collected,
        kept: None,
    }
}

fn role(server: u64, range: u64, role: &'static str) -> TraceEvent {
    TraceEvent::RaftTerm {
        server,
        range,
        term: 6,
        role,
        received: None,
    }
}

/// At 1, node 1 and those after it have as many replicas, ranges 1 and up, and as many leaders as
/// `loads` says. Node `n` leads ranges `100 * n` and up, in term 5.
fn cluster(loads: &[[u64; 2]]) -> Script {
    let mut script = Script::default();
    for (node, [replicas, leaders]) in (1..).zip(loads) {
        for range in 1..=*replicas {
            script.at(1, node, created(range));
        }
        for n in 0..*leaders {
            script.leads(1, node, 100 * node + n, 5);
        }
    }
    script
}

/// A cluster of `bootstrap` nodes, and windows after `after`.
fn case(bootstrap: u64, after: &[After]) -> Case {
    Case {
        bootstrap,
        bound: Duration::from_nanos(BOUND),
        after: after.to_vec(),
    }
}

/// The instant 1 000: the windows after it open at 1 100.
const LATER: After = After::Instant(Instant::from_nanos(1_000));

/// What each window follows and when it opened.
fn opened(check: &Balance) -> Vec<(After, u64)> {
    let windows = check.windows().iter();
    windows
        .map(|window| (window.after, window.opened.as_nanos()))
        .collect()
}

#[test]
fn a_tenth_of_the_mean_is_within_the_band_and_more_is_not() {
    let cases = [
        ([9, 10, 10, 10, 11], true),
        ([8, 10, 10, 11, 11], false),
        ([12, 10, 10, 9, 9], false),
        // The mean is 10.4, and the band goes from 9.36 to 11.44.
        ([10, 10, 10, 11, 11], true),
        ([9, 10, 11, 11, 11], false),
        // The mean is 9.6, and the band goes from 8.64 to 10.56.
        ([9, 9, 10, 10, 10], true),
        ([9, 9, 9, 10, 11], false),
    ];
    for (counts, within) in cases {
        for (which, what) in ["replicas", "leaders"].into_iter().enumerate() {
            let loads = counts.map(|count| [[count, 10], [10, count]][which]);
            let mut script = cluster(&loads);
            let verdict = read(&case(5, &[LATER]), &script.tick(1_200).0).verdict();
            assert_eq!(verdict.is_ok(), within, "{what} {counts:?}: {verdict:?}");
            assert!(verdict.err().is_none_or(|broken| broken.contains(what)));
        }
    }
}

/// Three replicas of range 0 trace each change, so its copies come after it. The window opens one
/// bound after the first, to the nanosecond, and what stands then is judged though no record says
/// so.
#[test]
fn a_window_opens_one_bound_after_the_first_record_of_its_change() {
    let added = (TraceEvent::NodeAdded { node: 4 }, After::Added(4), 3);
    let removed = (TraceEvent::NodeRemoved { node: 5 }, After::Removed(5), 5);
    for (event, after, bootstrap) in [added, removed] {
        for (repaired, within) in [(1_099, true), (1_100, true), (1_101, false)] {
            // Node 4 leads one range too few and node 5 has one replica, until both are repaired.
            let gone = event == TraceEvent::NodeRemoved { node: 5 };
            let mut script = cluster(&[[10, 10], [10, 10], [10, 10], [10, 8 + u64::from(gone)]]);
            if gone {
                script.at(1, 5, created(1));
            }
            script.at(1_000, 1, event.clone());
            script.at(1_040, 2, event.clone());
            if gone {
                script.at(repaired, 5, deleted(1));
            } else {
                script.leads(repaired, 4, 408, 5);
            }
            script.at(1_160, 3, event.clone()).tick(1_200);
            let check = read(&case(bootstrap, &[after]), &script.0);
            assert_eq!(check.verdict().is_ok(), within, "{after:?}, {repaired}");
            assert_eq!(opened(&check), [(after, 1_100)]);
        }
    }
}

#[test]
fn a_removed_node_has_neither_replica_nor_leader() {
    for (replicas, leaders) in [(0, 0), (1, 0), (0, 1)] {
        let mut script = cluster(&[[10, 10], [10, 10], [10, 10], [replicas, leaders]]);
        script.registers(1_000, &TraceEvent::NodeRemoved { node: 4 });
        let verdict = read(&case(4, &[After::Removed(4)]), &script.tick(1_200).0).verdict();
        assert_eq!(verdict.is_ok(), replicas + leaders == 0, "{verdict:?}");
        assert!(
            verdict
                .err()
                .is_none_or(|broken| broken.contains("was removed"))
        );
    }
}

/// A change that the scenario did not name closes the window, and none follows it.
#[test]
fn no_window_follows_a_change_that_the_scenario_did_not_name() {
    let mut script = cluster(&[[10, 10], [10, 10], [10, 10]]);
    script
        .tick(1_150)
        .registers(1_200, &TraceEvent::NodeAdded { node: 4 });
    script.tick(1_290).tick(1_310).tick(1_500);
    let check = read(&case(3, &[LATER]), &script.0);
    assert_eq!(check.verdict(), Ok(()));
    assert_eq!(opened(&check), [(LATER, 1_100)]);
    let named = read(&case(3, &[LATER, After::Added(4)]), &script.0);
    let broken = named.verdict().expect_err("node 4 has nothing");
    assert!(
        broken.contains("replicas, outside 10 % of the mean, 30 on 4 nodes"),
        "{broken}"
    );
    assert_eq!(opened(&named), [(LATER, 1_100), (After::Added(4), 1_300)]);
}

/// Node 1 takes two ranges of node 2 during a fault, and node 2 leads its own again at `repaired`.
fn through(begins: &TraceEvent, ends: &TraceEvent, repaired: u64) -> Script {
    let mut script = cluster(&[[10, 10]; 4]);
    script.tick(1_150).at(1_200, 2, begins.clone());
    script.leads(1_210, 1, 200, 6).leads(1_210, 1, 201, 6);
    script.at(1_300, 2, ends.clone());
    for n in 0..10 {
        script.leads(repaired, 2, 200 + n, 7);
    }
    script.tick(1_500);
    script
}

#[test]
fn a_fault_closes_the_window_and_the_next_opens_one_bound_after_its_end() {
    let (from, to) = (id(2), id(3));
    let groups = vec![vec![id(1)], vec![id(2), id(3), id(4)]];
    let healed = groups.clone();
    let (max_len, frames) = (100, 1);
    let faults = [
        (
            TraceEvent::NodeCrashed { node: from },
            TraceEvent::NodeRestarted { node: from },
        ),
        (
            TraceEvent::NodePaused { node: from },
            TraceEvent::NodeResumed { node: from },
        ),
        (
            TraceEvent::PartitionStarted { groups },
            TraceEvent::PartitionHealed { groups: healed },
        ),
        (
            TraceEvent::LinkBlocked { from, to },
            TraceEvent::LinkUnblocked { from, to },
        ),
        (
            TraceEvent::LinkLimited { from, to, max_len },
            TraceEvent::LinkUnlimited { from, to },
        ),
        (
            TraceEvent::FramesHeld { from, to, frames },
            TraceEvent::FramesReleased { from, to, frames },
        ),
    ];
    for (begins, ends) in faults {
        let mut early = through(&begins, &ends, 1_399);
        let check = read(&case(4, &[LATER]), &early.0);
        assert_eq!(check.verdict(), Ok(()), "{begins:?}");
        assert_eq!(opened(&check), [(LATER, 1_100), (LATER, 1_400)]);
        early.0.retain(|record| record.event != ends);
        let lasts = read(&case(4, &[LATER]), &early.0);
        assert_eq!(lasts.verdict(), Ok(()), "{begins:?} lasts");
        assert_eq!(opened(&lasts), [(LATER, 1_100)]);
        let late = read(&case(4, &[LATER]), &through(&begins, &ends, 1_401).0);
        assert!(late.verdict().is_err(), "{begins:?}, repaired late");
    }
}

/// The window waits for the last of the faults, and for a change that comes after all of them.
#[test]
fn a_window_waits_for_the_later_of_its_change_and_the_last_fault() {
    let pause = |node| TraceEvent::NodePaused { node: id(node) };
    let resume = |node| TraceEvent::NodeResumed { node: id(node) };
    let ends = |faults: &[(u64, TraceEvent)]| {
        let mut script = cluster(&[[10, 10]; 3]);
        for (at, event) in faults {
            script.at(*at, 1, event.clone());
        }
        script.tick(2_000).tick(3_000);
        let check = read(&case(3, &[LATER]), &script.0);
        assert_eq!(check.verdict(), Ok(()));
        opened(&check)[0].1
    };
    let before = [(100, pause(1)), (200, resume(1))];
    assert_eq!(ends(&before), 1_100);
    let across = [(900, pause(1)), (1_050, resume(1))];
    assert_eq!(ends(&across), 1_150);
    let two = [
        (900, pause(1)),
        (950, pause(2)),
        (1_020, resume(1)),
        (1_070, resume(2)),
    ];
    assert_eq!(ends(&two), 1_170);
}

/// A removed node that has nothing left can stop for good. While it has something it is missed.
#[test]
fn the_end_of_an_empty_removed_node_is_no_fault() {
    let removed = TraceEvent::NodeRemoved { node: 4 };
    let (paused, crashed) = (
        TraceEvent::NodePaused { node: id(4) },
        TraceEvent::NodeCrashed { node: id(4) },
    );
    for (left, windows) in [(0, vec![(After::Removed(4), 1_190)]), (1, vec![])] {
        let mut script = cluster(&[[10, 10], [10, 10], [10, 10], [left, 0]]);
        script.at(1_000, 1, removed.clone());
        // Its pause is a fault, and ends as the process does.
        script.at(1_050, 4, paused.clone());
        script.at(1_090, 4, crashed.clone()).tick(1_300);
        let check = read(&case(4, &[After::Removed(4)]), &script.0);
        assert_eq!(check.verdict(), Ok(()));
        assert_eq!(opened(&check), windows, "{left} left");
    }
}

/// Everything on an engine that a re-seed built is quarantined, so its node is in no mean. What
/// it had before is lost.
#[test]
fn a_node_that_lost_its_store_is_in_no_mean() {
    let refused = TraceEvent::RaftRefused {
        server: 4,
        reason: String::new(),
    };
    let reseeded = TraceEvent::RaftReseeded {
        server: 4,
        range: 1,
    };
    let mut script = cluster(&[[10, 10]; 4]);
    script.at(1_010, 4, refused.clone());
    // As if the refusal had left the ten where they are, it would be the removed node's.
    let mut gone = script.clone();
    gone.registers(1_020, &TraceEvent::NodeRemoved { node: 4 });
    let check = read(&case(4, &[After::Removed(4)]), &gone.tick(1_200).0);
    assert_eq!(check.verdict(), Ok(()));
    assert_eq!(opened(&check), [(After::Removed(4), 1_120)]);
    // Three replicas have come back to it.
    for range in 1..=3 {
        script.at(1_020, 4, created(range));
    }
    let check = read(&case(4, &[LATER]), &script.tick(1_200).0);
    assert_eq!((check.verdict(), check.windows().len()), (Ok(()), 1));
    // The record of a refusal can be missing: the next start says that the node was re-seeded.
    let mut again = cluster(&[[10, 10], [10, 10], [10, 10], [3, 0]]);
    let told = |script: &Script| read(&case(4, &[LATER]), &script.0).verdict();
    assert!(told(again.clone().tick(1_200)).is_err());
    assert_eq!(told(again.at(1_010, 4, reseeded).tick(1_200)), Ok(()));
}

/// A crash can cut the record of a creation or of a deletion, and the next start names every
/// replica that the node has.
#[test]
fn a_node_whose_rebuilt_stores_vote_again_counts_from_the_word_of_the_last() {
    let says = |range| TraceEvent::RaftReseeded { server: 4, range };
    let told = |range| TraceEvent::RaftVotesAgain {
        server: 4,
        range,
        term: 2,
        last_index: 9,
        restored: false,
    };
    let lost = || TraceEvent::RaftRefused {
        server: 4,
        reason: String::new(),
    };
    // Node 4 comes back with three replicas. As soon as it counts there are 33 on four nodes, and the ten of node 1, the
    // first that is asked, are outside the band.
    let judged = |events: &[TraceEvent]| {
        let mut script = cluster(&[[10, 10]; 4]);
        script.at(1_010, 4, lost());
        for range in 1..=3 {
            script.at(1_020, 4, created(range));
            script.at(1_020, 4, says(range));
        }
        for event in events {
            script.at(1_030, 4, event.clone());
        }
        read(&case(4, &[LATER]), &script.tick(1_200).0).verdict()
    };
    let every = [told(1), told(2), told(3)];
    assert_eq!(judged(&every[..2]), Ok(()));
    let why = judged(&every).unwrap_err();
    assert!(why.contains("33 on 4 nodes"), "{why}");
    // It starts again and says of each what its store says: they have been told all the same.
    let started = [every.to_vec(), vec![says(1), says(2), says(3)]].concat();
    assert!(judged(&started).is_err());
    // One more comes to it and is not told, and one that is not told goes.
    let more = [every.to_vec(), vec![created(4), says(4)]].concat();
    assert_eq!(judged(&more), Ok(()));
    assert!(judged(&[more, vec![deleted(4)]].concat()).is_err());
    // It loses its store again.
    let again = [every.to_vec(), vec![lost(), created(1), says(1)]].concat();
    assert_eq!(judged(&again), Ok(()));
}

#[test]
fn a_start_says_which_replicas_a_node_has() {
    for (traced, stated, within) in [(12, 10, true), (8, 10, true), (10, 12, false)] {
        let mut script = cluster(&[[10, 10], [10, 10], [10, 10], [traced, 10]]);
        let restated = TraceEvent::RangesRestated {
            ranges: (1..=stated).collect(),
            run: 2,
            departed: Vec::new(),
        };
        script.at(1_050, 4, restated).tick(1_200);
        let verdict = read(&case(4, &[LATER]), &script.0).verdict();
        assert_eq!(verdict.is_ok(), within, "{traced}, {stated}: {verdict:?}");
    }
}

/// Node 1 leads nine ranges, and with eight it is outside the band.
#[test]
fn an_office_ends_with_its_leader_and_belongs_to_the_highest_term() {
    let leads = [[10, 9], [10, 10], [10, 10], [10, 11]];
    let recovered = TraceEvent::RaftRecovered {
        server: 1,
        range: 100,
        term: 5,
        applied: 1,
        last_index: 1,
        incarnation: 1,
        state: RecoveredAs::Neither,
    };
    let later = |server, range, term| TraceEvent::RaftLeader {
        server,
        range,
        term,
        last_index: 1,
    };
    let cases = [
        (1, role(1, 100, "follower"), false),
        (1, role(1, 100, "pre-candidate"), false),
        (1, recovered, false),
        (1, deleted(100), false),
        (4, later(4, 100, 6), false),
        (1, role(1, 100, "leader"), true),
        (2, role(2, 100, "follower"), true),
        (4, later(4, 100, 4), true),
    ];
    for (on, event, within) in cases {
        let mut script = cluster(&leads);
        // At 1 150 the window is open, so the record itself has to be judged.
        script.tick(1_140).at(1_150, on, event.clone());
        let verdict = read(&case(4, &[LATER]), &script.0).verdict();
        assert_eq!(verdict.is_ok(), within, "{event:?}: {verdict:?}");
    }
    // A crash ends all of them. Nobody has taken them when the next window opens.
    let mut script = cluster(&[[10, 10]; 4]);
    script.at(1_010, 1, TraceEvent::NodeCrashed { node: id(1) });
    script.at(1_020, 1, TraceEvent::NodeRestarted { node: id(1) });
    let verdict = read(&case(4, &[LATER]), &script.tick(1_200).0).verdict();
    assert!(verdict.is_err_and(|broken| broken.contains("node 1 has 0 leaders")));
}

/// An instant is a change as it comes, whether a record comes with it or not.
#[test]
fn a_window_follows_each_instant_that_was_named() {
    let at = |at| After::Instant(Instant::from_nanos(at));
    let named = [at(0), at(1_000), at(1_150), at(1_400)];
    let mut script = cluster(&[[10, 10]; 3]);
    let check = read(
        &case(3, &named),
        &script.tick(1_200).tick(1_400).tick(1_600).0,
    );
    assert_eq!(check.verdict(), Ok(()));
    let windows = [(at(0), 100), (at(1_000), 1_100), (at(1_150), 1_250)];
    assert_eq!(opened(&check)[..3], windows);
    assert_eq!(opened(&check)[3..], [(at(1_400), 1_500)]);
}

/// Between two windows, or without one, nothing is judged, and only `windows` says so.
#[test]
fn a_trace_without_a_window_passes_and_says_that_it_had_none() {
    let mut script = cluster(&[[1, 0], [30, 9], [2, 2]]);
    let check = read(&case(3, &[LATER]), &script.tick(1_099).0);
    assert_eq!((check.verdict(), check.windows()), (Ok(()), &[][..]));
    let check = read(&case(3, &[]), &script.tick(5_000).0);
    assert_eq!((check.verdict(), check.windows()), (Ok(()), &[][..]));
}

/// Nothing of a cluster that is not there can be uneven, and that proves nothing.
#[test]
fn a_cluster_without_replicas_or_leaders_is_not_balanced() {
    for (loads, what) in [([0, 10], "no replicas"), ([10, 0], "no leaders")] {
        let mut script = cluster(&[loads; 3]);
        let verdict = read(&case(3, &[LATER]), &script.tick(1_200).0).verdict();
        assert!(verdict.is_err_and(|broken| broken.contains(what)));
    }
}

/// The state at the opening is a violation, and the next record repairs it. The verdict stays.
#[test]
fn the_first_violation_stays() {
    let mut script = cluster(&[[10, 10], [10, 10], [10, 10], [10, 8]]);
    script.leads(1_150, 4, 408, 5).tick(1_200);
    let check = read(&case(4, &[LATER]), &script.0);
    let broken = check.verdict().expect_err("node 4 leads eight");
    assert!(broken.contains("node 4 has 8 leaders"), "{broken}");
    assert!(broken.contains(&format!("{:?}", Instant::from_nanos(1_100))));
}

/// Records of every kind that the check reads, in any order, on five nodes and four ranges. About
/// half of them change nothing, and a fault that lasts ends some time.
#[test]
fn the_check_agrees_with_the_second_reading_on_any_records() {
    let mut sim = Sim::new(SimConfig::new(1));
    let on = sim.add_node();
    let env = sim.env(on);
    let draw = |most: u64| env.rng().next_u64() % most;
    let after = [LATER, After::Added(4), After::Added(5), After::Removed(5)];
    // How many traces had no window, one, and more, and how many were broken.
    let (mut had, mut broken) = ([0; 3], 0);
    for _ in 0..4_000 {
        let mut script = cluster(&[[4, 0]; 3]);
        for range in 1..=3 {
            script.leads(2, range, range, 1);
        }
        let (mut now, mut ends) = (800, Vec::new());
        for _ in 0..40 {
            now += [0, 1, 20, 50, 100][draw(5) as usize];
            let (server, range) = (1 + draw(5), 1 + draw(4));
            let (node, to) = (id(server), id(1 + server % 5));
            let (max_len, frames, groups) = (1, 1, Vec::new());
            let from = node;
            let (event, end) = match draw(50) {
                0 => (TraceEvent::NodeAdded { node: 4 }, None),
                1 => (TraceEvent::NodeAdded { node: 5 }, None),
                2 => (TraceEvent::NodeRemoved { node: 5 }, None),
                3 => (TraceEvent::NodeRemoved { node: 4 }, None),
                4 => (created(range), None),
                5 => (deleted(range), None),
                6 => {
                    let restated = TraceEvent::RangesRestated {
                        ranges: (1..=4).collect(),
                        run: 1,
                        departed: Vec::new(),
                    };
                    (restated, None)
                }
                7 => {
                    let reason = String::new();
                    (TraceEvent::RaftRefused { server, reason }, None)
                }
                8 => (TraceEvent::RaftReseeded { server, range }, None),
                9 => (role(server, range, "follower"), None),
                10 => {
                    let taken = TraceEvent::RaftLeader {
                        server,
                        range,
                        term: 1 + draw(4),
                        last_index: 1,
                    };
                    (taken, None)
                }
                11 => (
                    TraceEvent::NodeCrashed { node },
                    Some(TraceEvent::NodeRestarted { node }),
                ),
                12 => (
                    TraceEvent::NodePaused { node },
                    Some(TraceEvent::NodeResumed { node }),
                ),
                13 => (
                    TraceEvent::PartitionStarted {
                        groups: groups.clone(),
                    },
                    Some(TraceEvent::PartitionHealed { groups }),
                ),
                14 => (
                    TraceEvent::LinkBlocked { from, to },
                    Some(TraceEvent::LinkUnblocked { from, to }),
                ),
                15 => (
                    TraceEvent::LinkLimited { from, to, max_len },
                    Some(TraceEvent::LinkUnlimited { from, to }),
                ),
                16 => (
                    TraceEvent::FramesHeld { from, to, frames },
                    Some(TraceEvent::FramesReleased { from, to, frames }),
                ),
                17..=30 if !ends.is_empty() => {
                    (ends.swap_remove(draw(ends.len() as u64) as usize), None)
                }
                31..=34 => {
                    let (term, last_index) = (1, 1);
                    let word = TraceEvent::RaftVotesAgain {
                        server,
                        range,
                        term,
                        last_index,
                        restored: false,
                    };
                    (word, None)
                }
                _ => (role(server, range, "leader"), None),
            };
            ends.extend(end);
            script.at(now, server, event);
        }
        let check = read(&case(3, &after), &script.0);
        had[check.windows().len().min(2)] += 1;
        broken += usize::from(check.verdict().is_err());
    }
    println!(
        "windows: none {}, one {}, more {}; {broken} broken",
        had[0], had[1], had[2]
    );
    assert!(had.iter().all(|had| *had > 100) && broken > 100 && broken < 3_900);
}

/// What the policy left at rest after a change: each node's leaders, and for how many ticks it
/// went on once the crashed node was back.
struct Rest {
    leaders: Vec<usize>,
    ticks: u64,
}

/// `nodes` nodes and `user` ranges, spread out from what splits leave. One node more and node 5
/// fewer, node 4 down for a while after each, and then `bound` ticks and twenty.
fn scenario(nodes: u64, user: u64, settings: Settings, seed: u64, bound: u64) -> (Run, [Rest; 2]) {
    let mut run = Run::new(as_splits_leave_it(nodes, user), settings, FAULTY, seed);
    while run.go_on() {}
    let rests = [true, false].map(|adds| {
        if adds {
            run.add();
        } else {
            run.remove(5);
        }
        for _ in 0..50 {
            run.go_on();
        }
        run.crash(4, 40);
        let (from, mut busy) = (run.tick + 40, run.tick + 40);
        while run.tick < from + bound + 20 {
            if run.go_on() {
                busy = run.tick;
            }
        }
        let on = loads(&run.view).into_iter();
        let stays = |id: ServerId| !run.view.nodes[&id].draining;
        let leaders = on.filter(|(id, _)| stays(*id)).map(|(_, (_, leads))| leads);
        Rest {
            leaders: leaders.collect(),
            ticks: busy - from,
        }
    });
    (run, rests)
}

/// The case of [`scenario`].
fn asked(nodes: u64, bound: u64) -> Case {
    Case {
        bootstrap: BOOTSTRAP,
        bound: Duration::from_nanos(bound * TICK),
        after: vec![After::Added(nodes + 1), After::Removed(5)],
    }
}

fn folded(case: &Case, run: &Run) -> Balance {
    let mut check = Balance::new(1..=case.bootstrap, case.bound, case.after.clone());
    check.extend(&run.trace);
    check
}

/// The policy's own rest is within the band at the sizes that `sim/balance.rs` is to have, on
/// five nodes with one added and one removed. The policy lets two nodes be one apart, and further
/// if they have no range in common that would even them out. So it is asked over many seeds.
#[test]
fn the_policy_at_rest_is_balanced_at_the_small_sizes() {
    for user in [58, 118] {
        let (mut slowest, mut apart) = (0, [[0; 4]; 2]);
        let mut led = [[usize::MAX, 0]; 2];
        for seed in 0..SEEDS {
            let (run, rests) = scenario(5, user, Settings::default(), seed, SMALL);
            for (which, rest) in rests.iter().enumerate() {
                let least = *rest.leaders.iter().min().expect("a node");
                let most = *rest.leaders.iter().max().expect("a node");
                led[which] = [led[which][0].min(least), led[which][1].max(most)];
                apart[which][(most - least).min(3)] += 1;
                slowest = slowest.max(rest.ticks);
            }
            if seed == 0 {
                let [added, removed] = rests.map(|rest| rest.leaders);
                println!("{user} ranges, seed 0: leaders {added:?}, then {removed:?}");
            }
            let check = folded(&asked(5, SMALL), &run);
            assert_eq!(check.verdict(), Ok(()), "{user} ranges, seed {seed}");
            let after = check.windows().iter().map(|window| window.after);
            assert!(after.eq(asked(5, SMALL).after), "{:?}", check.windows());
        }
        println!(
            "{user} ranges, {SEEDS} seeds: at rest {slowest} ticks after the last fault at most; \
             rests by how far apart the leaders are, 0, 1, 2, more: {apart:?}; fewest and most \
             leaders of a node: {led:?}"
        );
        assert!(slowest < SMALL, "the bound is no bound");
    }
}

/// The bound of the small sizes, in ticks: more than the longest that the policy took.
const SMALL: u64 = 400;
/// How many seeds the small sizes run.
const SEEDS: u64 = 100;

/// The check reads the model's trace as the second reading does, after every record.
#[test]
fn the_check_agrees_with_the_second_reading_on_the_models_trace() {
    let (run, _) = scenario(5, 58, Settings::default(), 1, SMALL);
    let check = read(&asked(5, SMALL), &run.trace);
    println!("{} records, {:?}", run.trace.len(), check.windows());
    assert_eq!(check.windows().len(), 2);
}

/// The policy with the cap on moves alone: one node may take part in all of them.
fn the_cap_alone() -> Settings {
    let settings = Settings::default();
    Settings {
        per_node: settings.moves,
        ..settings
    }
}

/// The bound of a thousand ranges with two moves for each node, in ticks. An added node is the only
/// one that gets replicas, so it gets them two at a time and not four, and rest takes 1,393 to 1,655
/// ticks on twenty seeds where the cap alone takes 646 to 753. The bound is a fifth more than the
/// longest.
///
/// That is the model's price and not a cluster's: the model has no queue on a node, so a move lasts
/// as long whatever else its nodes do. On the server a node does one job of a move after the other.
/// There one empty node beside three gets its share in 17 s with two moves at once and in 25 s with
/// four, and two empty nodes get theirs in 18 s and 15 s (the middle of a hundred seeds).
// D-265
const TWO_AT_ONCE: u64 = 2_000;

/// SPEC §4's second exit criterion on the model: ten nodes and a thousand ranges.
#[test]
fn the_policy_at_rest_is_balanced_with_a_thousand_ranges() {
    for (settings, bound) in [(the_cap_alone(), 1_000), (Settings::default(), TWO_AT_ONCE)] {
        for seed in 0..2 {
            let (run, rests) = scenario(10, 1000, settings, seed, bound);
            let check = folded(&asked(10, bound), &run);
            println!(
                "{} for a node, seed {seed}: at rest after {}, {}",
                settings.per_node, rests[0].ticks, rests[1].ticks
            );
            assert!(rests.iter().all(|rest| rest.ticks < bound));
            assert_eq!(check.verdict(), Ok(()), "seed {seed}");
            assert_eq!(check.windows().len(), 2);
        }
    }
}

/// SHARD.md §10's `RebalancerIgnoresLeaders` on the model: replicas are even, and leaders stay
/// where the splits put them.
#[test]
fn a_policy_that_ignores_leaders_is_caught() {
    let ignores = Settings {
        leaders: false,
        ..the_cap_alone()
    };
    for (nodes, user, bound) in [(5, 58, SMALL), (5, 118, SMALL), (10, 1000, 1_000)] {
        for seed in 0..2 {
            let (run, _) = scenario(nodes, user, ignores, seed, bound);
            let check = folded(&asked(nodes, bound), &run);
            let broken = check.verdict().expect_err("leaders stay where they are");
            assert!(broken.contains("leaders, outside"), "{broken}");
            assert_eq!(check.windows().len(), 1, "after the add");
        }
    }
}

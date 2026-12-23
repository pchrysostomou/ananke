//! Trial only, never merged: which servers win an election that their own configuration leaves
//! out, and what they had and knew (a second reader's questions about D-213).
#![allow(clippy::pedantic)]

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variant;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, seeds, sweep};

/// What the trace says of one replica.
#[derive(Clone, Debug, Default)]
struct Replica {
    /// Its configuration in force: the entry's index, whether it is joint, whether it names
    /// the server.
    config: Option<(u64, bool, bool)>,
    /// Whether some configuration of its own ever named it.
    was_voter: bool,
    /// Where its log ends.
    last: u64,
    /// What it knows to be committed, since its last start.
    known: u64,
    /// Since the configuration in force came to its log: whether it led when it did, whether it
    /// started again, whether it has won an election.
    led_then: bool,
    started: bool,
    won: bool,
    /// Whether it leads.
    leads: bool,
}

/// One election won by a server that its own configuration leaves out.
#[derive(Clone, Debug)]
struct Win {
    seed: u64,
    range: u64,
    server: u64,
    joint: bool,
    was_voter: bool,
    led_then: bool,
    started: bool,
    /// Whether it knew the entry of its configuration to be committed.
    knew: bool,
    /// How many entries after that one were committed when it won, and how many it had.
    after: u64,
    had: u64,
    /// Whether it had won before with the same configuration.
    again: bool,
}

#[derive(Default)]
struct Read {
    wins: Vec<Win>,
    elections: u64,
    /// Voters that a plain configuration left out and that did not lead then: how many, how many
    /// were told of its commit before they led or started again, how many had an entry past it.
    left: u64,
    told: u64,
    past: u64,
}

fn read(seed: u64, records: &[TraceRecord]) -> Read {
    let mut out = Read::default();
    let mut replicas: BTreeMap<(u64, u64), Replica> = BTreeMap::new();
    let mut committed: BTreeMap<u64, u64> = BTreeMap::new();
    let mut counted: BTreeMap<(u64, u64, u64), (bool, bool)> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                voters,
                floor_index,
                ..
            } => {
                let Some(node) = record.node else { continue };
                let server = u64::from(node.get());
                let replica = replicas.entry((*range, server)).or_default();
                replica.was_voter |= voters.contains(&server);
                replica.last = replica.last.max(*floor_index);
                replica.known = replica.known.max(*floor_index);
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint,
                ..
            } => {
                let replica = replicas.entry((*range, *server)).or_default();
                let named = old.contains(server) || (*joint && new.contains(server));
                if replica.config.is_none_or(|(at, ..)| at != *index) {
                    replica.led_then = replica.leads;
                    replica.started = false;
                    replica.won = false;
                }
                if !*joint && !named && replica.was_voter && !replica.leads {
                    counted
                        .entry((*range, *server, *index))
                        .or_insert((false, false));
                }
                replica.config = Some((*index, *joint, named));
                replica.was_voter |= named;
            }
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } => {
                let replica = replicas.entry((*range, *server)).or_default();
                replica.last = *index;
                if let Some((at, false, false)) = replica.config
                    && *index > at
                    && !replica.leads
                    && !replica.won
                    && !replica.started
                    && let Some((_, past)) = counted.get_mut(&(*range, *server, at))
                {
                    *past = true;
                }
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                let replica = replicas.entry((*range, *server)).or_default();
                replica.last = from_index.saturating_sub(1);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                let replica = replicas.entry((*range, *server)).or_default();
                replica.last = replica.last.max(*last_index);
                replica.known = replica.known.max(*last_index);
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                last_index,
                ..
            } => {
                let replica = replicas.entry((*range, *server)).or_default();
                replica.last = *last_index;
                replica.known = *applied;
                replica.started = true;
                replica.leads = false;
            }
            TraceEvent::NodeCrashed { node } => {
                let server = u64::from(node.get());
                for ((_, of), replica) in &mut replicas {
                    if *of == server {
                        replica.known = 0;
                        replica.started = true;
                        replica.leads = false;
                    }
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let all = committed.entry(*range).or_default();
                *all = (*all).max(*index);
                let replica = replicas.entry((*range, *server)).or_default();
                replica.known = replica.known.max(*index);
                if let Some((at, false, false)) = replica.config
                    && *index >= at
                    && !replica.leads
                    && !replica.won
                    && !replica.started
                {
                    if let Some((told, _)) = counted.get_mut(&(*range, *server, at)) {
                        *told = true;
                    }
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } => {
                replicas.entry((*range, *server)).or_default().leads = *role == "leader";
            }
            TraceEvent::RaftLeader {
                server,
                range,
                last_index,
                ..
            } => {
                out.elections += 1;
                let all = committed.get(range).copied().unwrap_or(0);
                let replica = replicas.entry((*range, *server)).or_default();
                if let Some((at, joint, false)) = replica.config {
                    out.wins.push(Win {
                        seed,
                        range: *range,
                        server: *server,
                        joint,
                        was_voter: replica.was_voter,
                        led_then: replica.led_then,
                        started: replica.started,
                        knew: replica.known >= at,
                        after: all.saturating_sub(at),
                        had: last_index.saturating_sub(at),
                        again: replica.won,
                    });
                    replica.won = true;
                }
                replica.leads = true;
            }
            _ => {}
        }
    }
    out.left = counted.len() as u64;
    out.told = counted.values().filter(|(told, _)| *told).count() as u64;
    out.past = counted.values().filter(|(_, past)| *past).count() as u64;
    out
}

fn tell(name: &str, runs: &[Read]) {
    let wins: Vec<&Win> = runs.iter().flat_map(|run| &run.wins).collect();
    println!(
        "VERIFY {name}: {} runs, {} elections, {} won by a server that its own configuration \
         leaves out",
        runs.len(),
        runs.iter().map(|run| run.elections).sum::<u64>(),
        wins.len(),
    );
    let count = |what: &str, of: &dyn Fn(&Win) -> bool| {
        let these: Vec<&&Win> = wins.iter().filter(|win| of(win)).collect();
        let first: Vec<String> = these
            .iter()
            .take(6)
            .map(|win| {
                format!(
                    "seed {} range {} server {} ({} after, {} had)",
                    win.seed, win.range, win.server, win.after, win.had
                )
            })
            .collect();
        println!(
            "VERIFY {name}: {what}: {}; {}",
            these.len(),
            first.join(", ")
        );
    };
    count("under a joint configuration", &|win| win.joint);
    count("under a plain one", &|win| !win.joint);
    count("plain, no configuration ever named it", &|win| {
        !win.joint && !win.was_voter
    });
    count(
        "plain, never named, though it was told that the configuration is committed",
        &|win| !win.joint && !win.was_voter && win.knew,
    );
    count("plain, a voter before", &|win| !win.joint && win.was_voter);
    count(
        "plain, a voter before, nothing after the configuration had committed",
        &|win| !win.joint && win.was_voter && win.after == 0,
    );
    count(
        "plain, a voter before, and an entry after the configuration HAD committed",
        &|win| !win.joint && win.was_voter && win.after > 0,
    );
    count(
        "the same, of a server that did not lead at the change, has not started again and wins \
         the first time",
        &|win| {
            !win.joint
                && win.was_voter
                && win.after > 0
                && !win.led_then
                && !win.started
                && !win.again
        },
    );
    count("the same, started again", &|win| {
        !win.joint && win.was_voter && win.after > 0 && win.started
    });
    count("the same, led at the change", &|win| {
        !win.joint && win.was_voter && win.after > 0 && win.led_then
    });
    count("plain, for the second time or later", &|win| {
        !win.joint && win.was_voter && win.again
    });
    println!(
        "VERIFY {name}: a plain configuration left out {} voters that did not lead; {} were told \
         that it has committed, {} had an entry after it, before they won or started again",
        runs.iter().map(|run| run.left).sum::<u64>(),
        runs.iter().map(|run| run.told).sum::<u64>(),
        runs.iter().map(|run| run.past).sum::<u64>(),
    );
}

fn of(name: &str, cluster: Cluster) {
    let runs = sweep(seeds(), |seed| {
        let report = membership::run_on(cluster, seed, Variant::Correct);
        read(seed, &report.records)
    });
    tell(name, &runs);
}

#[test]
fn verify_left_on_one_group() {
    of("one group", Cluster::OneGroup);
}

#[test]
fn verify_left_on_the_node() {
    of("the node", Cluster::Node);
}

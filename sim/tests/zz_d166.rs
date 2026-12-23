//! Temporary, never committed: what proved each collection of the node's sweeps, and what
//! ruling 312's check 14 would say of them, read off the trace as it is today.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::apply::Outcome;
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_raft::types::ServerId;
use ananke_shard::client::{CollectionRead, RangedResponse};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::meta_client;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, sweep};

fn collector(node: u64) -> u64 {
    meta_client(ServerId(node)) ^ (1 << 61)
}

/// The collector's node, where `client` is one's.
fn asker(client: u64) -> Option<u64> {
    (1..=8).find(|&node| collector(node) == client)
}

#[derive(Clone, Debug, Default)]
struct Config {
    index: u64,
    voters: BTreeSet<u64>,
}

#[derive(Clone, Debug)]
struct Own {
    generation: u64,
    voters: Vec<u64>,
    /// "created" or "applied" or "stated".
    how: &'static str,
    /// Whether an earlier value of this replica named its node.
    was_voter: bool,
    /// Whether its node led the range when it took this value.
    led: bool,
}

/// An answer that left its asker out: when, its sequence number, its generation.
type Answered = (usize, u64, u64);

const KINDS: [&str; 5] = [
    "later generation",
    "equal: learner never a voter",
    "equal: applied its removal leading",
    "equal: applied its removal following",
    "equal: other",
];

#[derive(Default)]
struct Seen {
    kinds: [u64; 5],
    /// Refused with nobody named, by what the refuser's configuration and change say of the
    /// asker: named, in its change, neither.
    refused: [u64; 3],
    faults: Vec<String>,
    lines: Vec<String>,
    /// Ranges collected and created again on the same node later.
    again: u64,
}

fn story(records: &[TraceRecord], node: u64, range: u64, until: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for record in &records[..until] {
        let on = record.node.map(|n| u64::from(n.get()));
        let line = match &record.event {
            TraceEvent::RaftChangeAccepted {
                range: r,
                voters,
                term,
                applied,
            } if *r == range => Some(format!(
                "node {on:?} accepts a change to {voters:?} in term {term}, applied {applied}"
            )),
            TraceEvent::RaftConfig {
                server,
                range: r,
                index,
                old,
                new,
                joint,
                ..
            } if *r == range => Some(format!(
                "server {server} config at {index}: {old:?} -> {new:?} joint {joint}"
            )),
            TraceEvent::RaftTerm {
                server,
                range: r,
                term,
                role,
                ..
            } if *r == range && *role == "leader" => {
                Some(format!("server {server} leads term {term}"))
            }
            TraceEvent::RangeCreated {
                range: r,
                generation,
                voters,
                cause,
                ..
            } if *r == range && on == Some(node) => Some(format!(
                "node {node} created it by {} at generation {generation} {voters:?}",
                cause.as_str()
            )),
            TraceEvent::RangeDescriptor {
                range: r,
                generation,
                voters,
                ..
            } if *r == range => Some(format!(
                "node {on:?} descriptor at generation {generation} {voters:?}"
            )),
            TraceEvent::RangeDescriptorRead {
                server,
                range: r,
                generation,
                voters,
                lease,
                ..
            } if *r == range => Some(format!(
                "server {server} answers generation {generation:?} {voters:?} lease {lease}"
            )),
            TraceEvent::RangeRemoved {
                range: r,
                generation,
                ..
            } if *r == range => Some(format!("node {on:?} removed it at {generation}")),
            TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } => {
                Some(format!("node {on:?}: {:?}", record.event))
            }
            _ => None,
        };
        if let Some(line) = line {
            lines.push(format!("{:?} {line}", record.at));
        }
    }
    lines
}

fn read(name: &str, seed: u64, records: &[TraceRecord], talk: bool) -> Seen {
    let mut seen = Seen::default();
    let mut config: BTreeMap<(u64, u64), Config> = BTreeMap::new();
    let mut open: BTreeMap<(u64, u64), Vec<u64>> = BTreeMap::new();
    let mut leads: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut own: BTreeMap<(u64, u64), Own> = BTreeMap::new();
    let mut run: BTreeMap<u64, (usize, u64)> = BTreeMap::new();
    let mut created: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    let mut answers: BTreeMap<(u64, u64), Vec<Answered>> = BTreeMap::new();
    let mut stated: BTreeMap<(u64, u64), Vec<u64>> = BTreeMap::new();
    let mut gone: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut first_read: BTreeMap<u64, u64> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        let node = record.node.map(|n| u64::from(n.get()));
        match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                ..
            } => {
                config.insert(
                    (*server, *range),
                    Config {
                        index: *index,
                        voters: old.iter().chain(new).copied().collect(),
                    },
                );
                open.remove(&(*server, *range));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } => {
                open.remove(&(*server, *range));
                if *role == "leader" {
                    leads.insert((*server, *range));
                } else {
                    leads.remove(&(*server, *range));
                }
            }
            TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                open.insert((node.unwrap(), *range), voters.clone());
            }
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            } => {
                let key = (node.unwrap(), *range);
                config.insert(
                    key,
                    Config {
                        index: 0,
                        voters: voters.iter().copied().collect(),
                    },
                );
                open.remove(&key);
                created.insert(key, at);
                if gone.remove(&key) {
                    seen.again += 1;
                }
                own.insert(
                    key,
                    Own {
                        generation: *generation,
                        voters: voters.clone(),
                        how: "created",
                        was_voter: voters.contains(&key.0),
                        led: false,
                    },
                );
            }
            TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                let key = (node.unwrap(), *range);
                stated
                    .entry((*range, *generation))
                    .or_insert_with(|| voters.clone());
                let before = own.get(&key).cloned();
                own.insert(
                    key,
                    Own {
                        generation: *generation,
                        voters: voters.clone(),
                        how: "applied",
                        was_voter: voters.contains(&key.0)
                            || before.as_ref().is_some_and(|own| own.was_voter),
                        led: match &before {
                            Some(own) if own.generation == *generation => own.led,
                            _ => leads.contains(&key),
                        },
                    },
                );
            }
            TraceEvent::RangesRestated { run: stated, .. } => {
                run.insert(node.unwrap(), (at, *stated));
                first_read.remove(&node.unwrap());
            }
            TraceEvent::MessageSent { payload, .. } => {
                if let Ok(asked) = CollectionRead::decode(payload.clone()) {
                    let node = node.unwrap();
                    let (_, run) = run[&node];
                    if asked.asker.0 != node {
                        seen.faults.push(format!("{name} seed {seed}: {node} asks for another"));
                    }
                    let first = *first_read.entry(node).or_insert(asked.request.seq);
                    if first != run.wrapping_add(1) {
                        seen.faults.push(format!(
                            "{name} seed {seed}: node {node}'s first read is {first}, its run {run}"
                        ));
                    }
                    continue;
                }
                let Ok(answered) = RangedResponse::decode(payload.clone()) else {
                    continue;
                };
                let Some(asked) = asker(answered.response.client) else {
                    continue;
                };
                let (Some(server), range) = (node, answered.range.get()) else {
                    continue;
                };
                if answered.range.is_system() {
                    continue;
                }
                let names = config
                    .get(&(server, range))
                    .is_some_and(|config| config.voters.contains(&asked));
                let changing = open
                    .get(&(server, range))
                    .is_some_and(|voters| voters.contains(&asked));
                match answered.response.reply {
                    Reply::Outcome(Outcome::Value(Some(bytes))) => {
                        let held = RangeDescriptor::decode(bytes).expect("a descriptor");
                        // Ruling 312, check 14 (a), as far as today's trace says it.
                        if names || changing {
                            seen.faults.push(format!(
                                "{name} seed {seed}: at {:?} server {server} answered {asked} for \
                                 range {range} at generation {} under {:?}, change {:?}",
                                record.at,
                                held.generation,
                                config.get(&(server, range)),
                                open.get(&(server, range)),
                            ));
                        }
                        if !held.voters.contains(&ServerId(asked)) {
                            answers.entry((asked, range)).or_default().push((
                                at,
                                answered.response.seq,
                                held.generation,
                            ));
                        }
                    }
                    Reply::NotLeader { leader: None } if leads.contains(&(server, range)) => {
                        let why = if names {
                            0
                        } else if changing {
                            1
                        } else {
                            2
                        };
                        seen.refused[why] += 1;
                    }
                    _ => {}
                }
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause: RangeRemovedCause::Collected,
                ..
            } => {
                let key = (node.unwrap(), *range);
                let later = stated
                    .range((*range, *generation + 1)..=(*range, u64::MAX))
                    .any(|(_, voters)| !voters.contains(&key.0));
                let held = own.get(&key).cloned();
                let equal = held.as_ref().is_some_and(|own| {
                    own.generation == *generation && !own.voters.contains(&key.0)
                });
                let kind = match &held {
                    _ if later => 0,
                    Some(own) if equal && !own.was_voter => 1,
                    Some(own) if equal && own.led => 2,
                    Some(_) if equal => 3,
                    _ => 4,
                };
                seen.kinds[kind] += 1;
                if !later && !equal {
                    seen.faults.push(format!(
                        "{name} seed {seed}: node {} removed range {range} at generation \
                         {generation} without descriptor evidence, holding {held:?}",
                        key.0
                    ));
                }
                // Ruling 312, check 14 (b)(ii).
                let (since, run) = run[&key.0];
                let since = since.max(created.get(&key).copied().unwrap_or(0));
                let answered = answers.get(&key).is_some_and(|answers| {
                    answers.iter().any(|&(when, seq, of)| {
                        when > since
                            && of >= *generation
                            && (1..=1 << 32).contains(&seq.wrapping_sub(run))
                    })
                });
                if !answered {
                    seen.faults.push(format!(
                        "{name} seed {seed}: node {} removed range {range} at generation \
                         {generation} without its leader's answer",
                        key.0
                    ));
                }
                let how = held.as_ref().map(|own| own.how);
                seen.lines.push(format!(
                    "{name} seed {seed}: at {:?} node {} collected range {range} at generation \
                     {generation}: {} ({how:?})",
                    record.at, key.0, KINDS[kind]
                ));
                if talk && kind != 0 {
                    let mut told = story(records, key.0, *range, at + 1);
                    let skip = told.len().saturating_sub(60);
                    seen.lines.extend(told.drain(skip..).map(|line| format!("    {line}")));
                }
                gone.insert(key);
                own.remove(&key);
                config.remove(&key);
                open.remove(&key);
            }
            _ => {}
        }
    }
    seen
}

fn tier(name: &str, run: impl Fn(u64) -> (Vec<TraceRecord>, Result<(), String>) + Sync + Send) {
    let count = std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20);
    let seen = sweep(count, |seed| {
        let (records, verdict) = run(seed);
        (read(name, seed, &records, false), verdict)
    });
    let mut kinds = [0; 5];
    let mut refused = [0; 3];
    let mut again = 0;
    for (one, _) in &seen {
        for (total, n) in kinds.iter_mut().zip(one.kinds) {
            *total += n;
        }
        for (total, n) in refused.iter_mut().zip(one.refused) {
            *total += n;
        }
        again += one.again;
    }
    println!("{name}, {count} seeds:");
    for (kind, n) in KINDS.iter().zip(kinds) {
        println!("  {n} collections, {kind}");
    }
    println!("  refused with nobody named: {} named, {} in the change, {} neither", refused[0], refused[1], refused[2]);
    println!("  {again} collected ranges created again on their node");
    let failed: Vec<&String> = seen.iter().filter_map(|(_, v)| v.as_ref().err()).collect();
    println!("  failed {} seeds: {failed:#?}", failed.len());
    let faults: Vec<&String> = seen.iter().flat_map(|(one, _)| &one.faults).collect();
    assert!(faults.is_empty(), "{} faults: {:#?}", faults.len(), &faults[..faults.len().min(12)]);
    assert!(failed.is_empty(), "a checked run failed");
}

#[test]
fn zz_membership() {
    tier("membership", |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        let verdict = report.check();
        (report.records, verdict)
    });
}

#[test]
fn zz_node() {
    tier("node", |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variants::correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let verdict = report.check();
        (report.records, verdict)
    });
}

#[test]
fn zz_seed_1() {
    let report = membership::run_on(Cluster::Node, 1, Variants::correct());
    let seen = read("membership", 1, &report.records, true);
    for line in &seen.lines {
        println!("{line}");
    }
    println!("{:?} {:?} again {}", seen.kinds, seen.refused, seen.again);
    println!("{:?}", report.check());
    assert!(seen.faults.is_empty(), "{:#?}", seen.faults);
}

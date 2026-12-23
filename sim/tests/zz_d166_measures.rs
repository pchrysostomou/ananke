//! A probe, never committed: what the collections of the sweeps rested on, whose replicas they
//! retired and how long after the change, what the leaders refused, and what the trace's end
//! left uncollected.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, RangeRemovedCause, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::core::Variants;
use ananke_raft::message::Message;
use ananke_shard::client::{CollectionRead, RangedResponse, is_ranged};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, ranges, seeds, shard, sweep};

#[derive(Clone, Debug)]
struct Replica {
    generation: u64,
    voters: Vec<u64>,
    /// Whether any descriptor of this replica ever named its node.
    named: bool,
    cause: RangeCause,
}

#[derive(Clone, Debug)]
struct Dropped {
    at: Instant,
    led: bool,
    /// What the node's collector did about it since: its lookups, its reads of the range, and what
    /// leaders answered and refused.
    lookups: u64,
    reads: u64,
    answers: u64,
    refusals: u64,
    /// When a frame of the range that a leader sends last reached it.
    heard: Option<Instant>,
    /// The last answer: its number, whether it is a proof for the replica as it was, and whether
    /// it arrived, and when.
    answer: Option<(u64, &'static str, Option<Instant>, u64)>,
}

#[derive(Default, Debug)]
struct Measured {
    counts: BTreeMap<String, u64>,
    latencies: BTreeMap<String, Vec<u128>>,
}

impl Measured {
    fn count(&mut self, what: impl Into<String>) {
        *self.counts.entry(what.into()).or_default() += 1;
    }
}

fn measure(records: &[TraceRecord]) -> Measured {
    let mut out = Measured::default();
    let mut held: BTreeMap<(u64, u64), Replica> = BTreeMap::new();
    let mut answers: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut leaders: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    // Each range's plain configurations by index, and the voters of the last committed one.
    let mut plain: BTreeMap<u64, BTreeMap<u64, Vec<u64>>> = BTreeMap::new();
    let mut committed: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
    let mut dropped: BTreeMap<(u64, u64), Dropped> = BTreeMap::new();
    let mut frames: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
    let mut answered: BTreeMap<u64, (u64, u64, u64)> = BTreeMap::new();
    for record in records {
        let node = record.node.map(|n| u64::from(n.get())).unwrap_or(0);
        match &record.event {
            TraceEvent::RaftLeader { server, range, term, .. } => {
                let latest = leaders.entry(*range).or_default();
                *latest = (*latest).max((*term, *server));
            }
            TraceEvent::RaftConfig { range, index, old, joint: false, .. } => {
                plain.entry(*range).or_default().insert(*index, old.clone());
                if *index == 0 {
                    committed.entry(*range).or_insert((0, old.clone()));
                }
            }
            TraceEvent::RaftCommit { server, range, index, .. } => {
                let Some(of) = plain.get(range) else { continue };
                let last = committed.entry(*range).or_insert((0, Vec::new()));
                if *index <= last.0 {
                    continue;
                }
                let fresh: Vec<(u64, Vec<u64>)> = of
                    .range(last.0 + 1..=*index)
                    .map(|(index, voters)| (*index, voters.clone()))
                    .collect();
                for (index, voters) in fresh {
                    for gone in last.1.iter().filter(|n| !voters.contains(n)) {
                        let led = leaders.get(range).is_some_and(|(_, leader)| leader == gone)
                            && server == gone;
                        dropped.insert((*range, *gone), Dropped {
                            at: record.at, led, lookups: 0, reads: 0, answers: 0, refusals: 0, heard: None, answer: None,
                        });
                    }
                    for back in &voters {
                        dropped.remove(&(*range, *back));
                    }
                    *last = (index, voters);
                }
            }
            TraceEvent::RangeCreated { range, generation, voters, cause, .. } => {
                held.insert((*range, node), Replica {
                    generation: *generation,
                    voters: voters.clone(),
                    named: voters.contains(&node),
                    cause: *cause,
                });
            }
            TraceEvent::RangeDescriptor { range, generation, voters, .. } => {
                let replica = held.entry((*range, node)).or_insert(Replica {
                    generation: *generation,
                    voters: voters.clone(),
                    named: false,
                    cause: RangeCause::Bootstrap,
                });
                replica.generation = *generation;
                replica.voters.clone_from(voters);
                replica.named |= voters.contains(&node);
            }
            TraceEvent::MessageSent { id, to, payload, .. } => {
                if let Ok(read) = CollectionRead::decode(payload.clone()) {
                    let at = match &read.request.command {
                        Command::Lookup { key } => ranges::range_of_key(key),
                        _ => read.range.get(),
                    };
                    if let Some(gone) = dropped.get_mut(&(at, node)) {
                        if at == read.range.get() { gone.reads += 1 } else { gone.lookups += 1 }
                    }
                } else if let Ok(answer) = RangedResponse::decode(payload.clone()) {
                    if let Some(asker) = (1..=5_u64).find(|server| raft::server_addr(*server) == *to) {
                        let range = answer.range.get();
                        if let Some(gone) = dropped.get(&(range, asker))
                            && gone.answer.as_ref().is_some_and(|(seq, .., by)| *seq == answer.response.seq && *by == node)
                        {
                            answered.insert(id.get(), (range, asker, answer.response.seq));
                        }
                    }
                } else if !is_ranged(payload) {
                    let by: Vec<u64> = raft::messages_of(payload)
                        .into_iter()
                        .filter(|(_, message)| matches!(message, Message::AppendEntries { .. } | Message::InstallSnapshot { .. } | Message::TimeoutNow { .. }))
                        .map(|(range, _)| range)
                        .collect();
                    if !by.is_empty()
                        && let Some(server) = (1..=5_u64).find(|server| raft::server_addr(*server) == *to)
                    {
                        frames.insert(id.get(), (server, by));
                    }
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some((range, asker, seq)) = answered.remove(&id.get())
                    && let Some(gone) = dropped.get_mut(&(range, asker))
                    && let Some((of, _, arrived, _)) = gone.answer.as_mut()
                    && *of == seq
                {
                    *arrived = Some(record.at);
                }
                if let Some((server, by)) = frames.remove(&id.get()) {
                    for range in by {
                        if let Some(gone) = dropped.get_mut(&(range, server)) {
                            gone.heard = Some(record.at);
                        }
                    }
                }
            }
            TraceEvent::RangeCollectionAnswered { range, asker, generation, .. } => {
                if let Some(gone) = dropped.get_mut(&(*range, *asker)) {
                    gone.answers += 1;
                    let TraceEvent::RangeCollectionAnswered { server, seq, voters, .. } = &record.event else { unreachable!() };
                    let own = held.get(&(*range, *asker));
                    let generation = generation.unwrap_or(0);
                    let proof = match own {
                        None => "no replica held",
                        Some(_) if voters.contains(asker) => "it names the node",
                        Some(own) if generation < own.generation => "it is earlier than the replica's",
                        Some(_) => "it is a proof",
                    };
                    gone.answer = Some((*seq, proof, None, *server));
                }
                out.count("answers");
                answers.insert((*range, *asker), generation.unwrap_or(0));
            }
            TraceEvent::RangeCollectionRefused { cause, range, asker, .. } => {
                if let Some(gone) = dropped.get_mut(&(*range, *asker)) {
                    gone.refusals += 1;
                }
                out.count(format!("refused {}", cause.as_str()));
            }
            TraceEvent::RangeRemoved { range, cause, .. } => {
                let replica = held.remove(&(*range, node));
                if *cause != RangeRemovedCause::Collected {
                    out.count(format!("removed {cause:?}"));
                    continue;
                }
                let Some(replica) = replica else {
                    out.count("collected, replica never stated");
                    continue;
                };
                let answer = answers.get(&(*range, node)).copied().unwrap_or(0);
                let proof = if answer > replica.generation {
                    "strict"
                } else if answer == replica.generation {
                    "equal"
                } else {
                    "NONE"
                };
                let gone = dropped.get(&(*range, node));
                let role = if !replica.named {
                    "learner never named"
                } else if replica.voters.contains(&node) {
                    "still named by its own descriptor"
                } else if gone.is_some_and(|gone| gone.led) {
                    "leader that applied its removal"
                } else {
                    "follower that applied its removal"
                };
                out.count(format!("collected {proof}: {role}"));
                out.count(format!("collected {proof}"));
                out.count("collected");
                if replica.cause == RangeCause::Split {
                    out.count("collected a split-born replica");
                }
                if let Some(gone) = gone {
                    out.latencies
                        .entry(role.to_owned())
                        .or_default()
                        .push(record.at.duration_since(gone.at).as_millis());
                } else {
                    out.count(format!("collected with no committed drop seen: {role}"));
                }
            }
            _ => {}
        }
    }
    let end = records.last().map(|record| record.at).unwrap();
    for ((range, node), gone) in &dropped {
        let Some(replica) = held.get(&(*range, *node)) else { continue };
        let age = end.duration_since(gone.at);
        let role = if gone.led {
            "leader"
        } else if replica.voters.contains(node) {
            "follower that names itself"
        } else {
            "follower that applied it"
        };
        let when = if age < Duration::from_millis(2300) { "under 2.3 s" } else { "over 2.3 s" };
        out.count(format!("left at the end, {when} after the drop: {role}"));
        if age >= Duration::from_millis(2300) {
            let silent = gone.heard.map_or(age, |heard| end.duration_since(heard));
            let did = if silent < Duration::from_millis(2050) {
                "a leader's frame reached it within the last ten timeouts"
            } else if gone.lookups + gone.reads == 0 {
                "it asked nobody"
            } else if gone.reads == 0 {
                "its lookup got no answer"
            } else if gone.answers + gone.refusals == 0 {
                "its read got no answer"
            } else if gone.answers == 0 {
                "refused"
            } else {
                "a leader answered it"
            };
            out.count(format!("left at the end, over 2.3 s after the drop, because: {did}"));
            if did == "a leader answered it"
                && let Some((_, proof, arrived, _)) = &gone.answer
            {
                let arrived = match arrived {
                    None => "it never arrived".to_owned(),
                    Some(at) => format!(
                        "it arrived over 2.3 s after the drop, {}",
                        if end.duration_since(*at) < Duration::from_millis(100) { "under 0.1 s before the end" } else { "over 0.1 s before the end" }
                    ),
                };
                out.count(format!("left at the end, answered: {proof}, and {arrived}"));
            }
        }
        if age >= Duration::from_millis(2300) {
            out.latencies.entry(format!("left: {role}")).or_default().push(age.as_millis());
        }
    }
    let learners = held
        .iter()
        .filter(|((_, node), replica)| {
            !replica.named && !replica.voters.contains(node) && replica.cause == RangeCause::Snapshot
        })
        .count();
    for _ in 0..learners {
        out.count("left at the end: learner never named");
    }
    out
}

fn report(name: &str, run: impl Fn(u64) -> (Vec<TraceRecord>, bool) + Sync + Send) {
    let all = sweep(seeds(), |seed| {
        let (records, passed) = run(seed);
        (measure(&records), passed)
    });
    let mut counts: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut latencies: BTreeMap<String, Vec<u128>> = BTreeMap::new();
    let mut late: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for (seed, (one, _)) in all.iter().enumerate() {
        for (what, n) in &one.counts {
            let sum = counts.entry(what.clone()).or_default();
            sum.0 += n;
            sum.1 += 1;
            if what.contains("over 2.3 s") || what.contains("answered:") || what.contains("NONE") || what.contains("never stated") {
                late.entry(what.clone()).or_default().push(seed as u64);
            }
        }
        for (role, some) in &one.latencies {
            latencies.entry(role.clone()).or_default().extend(some);
        }
    }
    println!("MEASURE {name}: {} seeds, {} pass their checks", all.len(), all.iter().filter(|(_, passed)| *passed).count());
    for (what, (n, runs)) in counts {
        println!("MEASURE   {n} in {runs} runs: {what}");
    }
    for (role, mut took) in latencies {
        took.sort_unstable();
        let at = |share: usize| took[(took.len() - 1) * share / 100];
        println!(
            "MEASURE   ms after the drop, {role}: {} of them, least {}, 5 % {}, median {}, 95 % {}, 99 % {}, most {}",
            took.len(), took[0], at(5), at(50), at(95), at(99), took[took.len() - 1]
        );
    }
    for (seed, (one, _)) in all.iter().enumerate().take(20) {
        let of = |what: &str| one.counts.iter().filter(|(k, _)| k.starts_with(what)).map(|(_, n)| n).sum::<u64>();
        println!(
            "MEASURE   seed {seed}: {} collected ({} equal, {} strict; leaders {}, followers fed past {}, learners never named {}, still named by their own {}), refused {}, left over 2.3 s after the drop {}",
            one.counts.get("collected").copied().unwrap_or(0),
            one.counts.get("collected equal").copied().unwrap_or(0),
            one.counts.get("collected strict").copied().unwrap_or(0),
            of("collected equal: leader") + of("collected strict: leader"),
            of("collected equal: follower") + of("collected strict: follower"),
            of("collected equal: learner") + of("collected strict: learner"),
            of("collected equal: still") + of("collected strict: still"),
            of("refused"),
            of("left at the end, over 2.3 s after the drop: "),
        );
    }
    for (what, seeds) in late {
        println!("MEASURE   seeds of {what}: {:?}", seeds.iter().take(40).collect::<Vec<_>>());
    }
}

#[test]
fn mm_membership() {
    report("the membership scenario on the node", |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::default());
        let passed = report.check().is_ok();
        (report.records, passed)
    });
}

#[test]
#[ignore = "measured already"]
fn mm_node() {
    report("the raft sweep on the node", |seed| {
        let report = raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), RangeVariants::correct());
        let passed = report.check().is_ok();
        (report.records, passed)
    });
}

#[test]
#[ignore = "measured already"]
fn mm_shard() {
    report("the sharded sweep", |seed| {
        let report = shard::run_of(seed, Variants::default(), NodeVariants::correct(), RangeVariants::correct());
        let passed = report.checked.check().is_ok();
        (report.checked.records, passed)
    });
}

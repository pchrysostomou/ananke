//! Temporary, never committed: how long after the last heal the slowest range needs for its first
//! write, with the rule and on the server from before it, and the story of one range of one seed.
use std::collections::BTreeSet;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::message::{Frame, Message};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{raft, sweep};
use bytes::Bytes;

/// Microseconds from `from` to `at`, negative before it.
fn since(at: Instant, from: Instant) -> i64 {
    match at.checked_duration_since(from) {
        Some(after) => i64::try_from(after.as_micros()).expect("a short run"),
        None => -i64::try_from(from.duration_since(at).as_micros()).expect("a short run"),
    }
}

/// The two servers, by name.
fn servers() -> [(&'static str, Variants, NodeVariants); 2] {
    [
        ("now", Variants::correct(), NodeVariants::correct()),
        (
            "was",
            Variants::from(Variant::AnswersEveryCopy),
            NodeVariants::of(&[NodeVariant::AnswersEveryCopy]),
        ),
    ]
}

/// One run of the one-group sweep or of the node's.
fn run(family: &str, seed: u64, v: Variants, n: NodeVariants) -> raft::Report {
    match family {
        "raft" => raft::run(seed, v),
        "node" => raft::run_on_the_node(seed, v, n, RangeVariants::correct()),
        other => panic!("no family {other}"),
    }
}

/// `TAIL family seed uniform server slowest-us range pending verdict`, for both servers.
#[test]
fn tails() {
    let asked = std::env::var("MOVES").expect("MOVES says what to run");
    for part in asked.split(',') {
        let (family, seeds) = part.split_once(':').expect("FAMILY:FROM..TO");
        let (from, to) = seeds.split_once("..").expect("FROM..TO");
        let from: u64 = from.parse().expect("a number");
        let to: u64 = to.parse().expect("a number");
        let lines = sweep(to - from, |i| {
            let seed = from + i;
            servers()
                .map(|(name, v, n)| {
                    let report = run(family, seed, v, n);
                    let live = report.ranges_with_a_majority_up();
                    let mut slowest = (0, 0);
                    let mut pending = 0;
                    for (range, took) in report.writes_after_heal_by_starting_range() {
                        if !live.contains(&range) {
                            continue;
                        }
                        match took {
                            Some(took) => slowest = slowest.max((took.as_micros(), range)),
                            None => pending += 1,
                        }
                    }
                    format!(
                        "TAIL {family} {seed} {} {name} {} {} {pending} {}",
                        report.uniform(),
                        slowest.0,
                        slowest.1,
                        report.check().err().unwrap_or_else(|| "ok".into())
                    )
                })
                .join("\n")
        });
        println!("\n{}", lines.join("\n"));
    }
}

/// The Raft messages of a frame between two nodes, each with its range.
fn messages(payload: &Bytes) -> Vec<(u64, Frame)> {
    ananke_shard::frame::decode(payload)
        .map(|d| {
            d.messages
                .into_iter()
                .map(|m| (m.range.0, m.frame))
                .collect()
        })
        .unwrap_or_default()
}

/// The story of one range of one seed of the node's sweep around the last heal, on both servers.
#[test]
fn story() {
    let seed: u64 = std::env::var("SEED").expect("SEED").parse().expect("a number");
    let range: u64 = std::env::var("RANGE").expect("RANGE").parse().expect("a number");
    for (name, v, n) in servers() {
        let report = run("node", seed, v, n);
        let heal = report.last_heal;
        println!(
            "\nSTORY {name} seed {seed} heal {heal:?} recoveries {:?} verdict {:?}",
            report.writes_after_heal_by_starting_range(),
            report.check()
        );
        let (one, two) = (format!("range: {range},"), format!("range: {range} "));
        let mut ours = BTreeSet::new();
        for record in &report.records {
            let after = since(record.at, heal);
            if !(-1_500_000..=2_300_000).contains(&after) {
                continue;
            }
            let ms = after as f64 / 1e3;
            match &record.event {
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } => {
                    for (of, frame) in messages(payload) {
                        if of != range {
                            continue;
                        }
                        if matches!(
                            frame.message,
                            Message::InstallSnapshot { .. }
                                | Message::InstallSnapshotResponse { .. }
                        ) {
                            ours.insert(format!("{id:?}"));
                        }
                        match frame.message {
                            Message::InstallSnapshot {
                                last_index,
                                take,
                                file,
                                offset,
                                number,
                                ..
                            } => println!(
                                "STORY {name} {ms:.2} CHUNK {id:?} {from}>{to} at {last_index} take {take} {} {offset} number {number}",
                                String::from_utf8_lossy(&file)
                            ),
                            Message::InstallSnapshotResponse {
                                last_index,
                                take,
                                status,
                                answers,
                                ..
                            } => println!(
                                "STORY {name} {ms:.2} ANSWER {id:?} {from}>{to} at {last_index} take {take} {status:?} answers {answers}"
                            ),
                            _ => {}
                        }
                    }
                }
                TraceEvent::MessageDelivered { id, dup, .. } => {
                    if ours.contains(&format!("{id:?}")) {
                        println!("STORY {name} {ms:.2} GOT {id:?} dup {dup}");
                    }
                }
                TraceEvent::MessageDropped { id, reason, .. } => {
                    if ours.contains(&format!("{id:?}")) {
                        println!("STORY {name} {ms:.2} LOST {id:?} {reason:?}");
                    }
                }
                TraceEvent::NodeCrashed { .. }
                | TraceEvent::NodeRestarted { .. }
                | TraceEvent::PartitionStarted { .. }
                | TraceEvent::PartitionHealed { .. }
                | TraceEvent::LinkBlocked { .. }
                | TraceEvent::LinkUnblocked { .. } => {
                    println!("STORY {name} {ms:.2} {:.200}", format!("{:?}", record.event));
                }
                other => {
                    let text = format!("{other:?}");
                    let kept = [
                        "RaftTerm",
                        "RaftVote",
                        "RaftLeader",
                        "RaftQuorumLost",
                        "RaftSnapshot",
                        "RaftAdopted",
                        "RaftProgressReset",
                        "RaftMatchStarted",
                        "RaftCommit ",
                        "RaftReplicaRefused",
                        "RangeSplit",
                        "RangeReplicaCreated",
                    ];
                    if kept.iter().any(|k| text.starts_with(k))
                        && (text.contains(&one) || text.contains(&two))
                    {
                        println!("STORY {name} {ms:.2} {text:.260}");
                    }
                }
            }
        }
        for op in &report.history.ops {
            let called = since(op.call, heal);
            if called > -300_000 && (report.key_range)(op.op.key()) == range {
                println!(
                    "STORY {name} OP {:.2} {:?} {:.120}",
                    called as f64 / 1e3,
                    op.ret.map(|at| since(at, heal)),
                    format!("{:?}", op.op)
                );
            }
        }
    }
}

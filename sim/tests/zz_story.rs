//! Temporary, never committed: what became of the ranges that a run answered and did not install.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft;

fn id(at: std::net::SocketAddr) -> Option<u64> {
    (1..=9).find(|&id| raft::server_addr(id) == at)
}

/// The runs of equal lines, each with its count, first and last time.
#[derive(Default)]
struct Lines(Vec<(String, Instant, Instant, usize, String)>);

impl Lines {
    fn add(&mut self, at: Instant, kind: String, detail: String) {
        // A line of the same kind since the last other kind is the same run.
        if let Some(last) = self.0.last_mut().filter(|last| last.0 == kind) {
            last.2 = at;
            last.3 += 1;
            last.4 = detail;
        } else {
            self.0.push((kind, at, at, 1, detail));
        }
    }
}

fn story(what: &str, seed: u64, records: &[TraceRecord]) {
    let mut servers = BTreeMap::new();
    let mut since: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut asked: Vec<(u64, u64)> = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftTerm { server, .. } => {
                if let Some(node) = record.node {
                    servers.insert(node, *server);
                }
            }
            TraceEvent::RaftSnapshotSlotPassed {
                server,
                range,
                by_range,
                ..
            } => asked.extend([(*server, *range), (*server, *by_range)]),
            TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                since.remove(&(*server, *range));
            }
            TraceEvent::MessageSent {
                from, to, payload, ..
            } => {
                for m in ananke_shard::frame::decode(payload)
                    .map(|d| d.messages)
                    .unwrap_or_default()
                {
                    let Message::InstallSnapshotResponse { status, .. } = m.frame.message else {
                        continue;
                    };
                    if let (Some(here), Some(_)) = (id(*from), id(*to))
                        && status != SnapshotStatus::Installed
                    {
                        since.entry((here, m.range.0)).or_insert(record.at);
                    }
                }
            }
            _ => {}
        }
    }
    println!("STORY {what} {seed}: open at the end {since:?}; the run's end {:?}", records.last().map(|r| r.at));
    asked.extend(since.keys().copied());
    asked.sort_unstable();
    asked.dedup();
    for (here, range) in asked {
        let mut lines = Lines::default();
        for record in records {
            let server = record.node.and_then(|node| servers.get(&node)).copied();
            let text = format!("{:?}", record.event);
            let name = text.split([' ', '{']).next().unwrap_or("").to_owned();
            match &record.event {
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } => {
                    let (Some(a), Some(b)) = (id(*from), id(*to)) else {
                        continue;
                    };
                    if a != here && b != here {
                        continue;
                    }
                    for m in ananke_shard::frame::decode(payload)
                        .map(|d| d.messages)
                        .unwrap_or_default()
                    {
                        if m.range.0 != range {
                            continue;
                        }
                        match &m.frame.message {
                            Message::InstallSnapshot {
                                last_index,
                                take,
                                file,
                                offset,
                                done,
                                term,
                                ..
                            } if b == here => lines.add(
                                record.at,
                                format!("chunk from {a} term {term:?} snapshot {last_index:?} take {take}"),
                                format!("{file:?}@{offset} done {done}"),
                            ),
                            Message::InstallSnapshotResponse { status, .. } if a == here => lines.add(
                                record.at,
                                format!("answer {status:?} to {b}"),
                                String::new(),
                            ),
                            _ => {}
                        }
                    }
                }
                TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } => {
                    lines.add(record.at, text, String::new());
                }
                TraceEvent::RaftAppend { .. }
                | TraceEvent::RaftApply { .. }
                | TraceEvent::RaftCommit { .. } => {
                    if server == Some(here) && text.contains(&format!(" range: {range},")) {
                        lines.add(record.at, "log".to_owned(), text.chars().take(150).collect());
                    }
                }
                TraceEvent::RaftLeader { .. } => {
                    if text.contains(&format!(" range: {range},")) {
                        lines.add(record.at, text, String::new());
                    }
                }
                _ => {
                    let of_the_range = text.contains(&format!(" range: {range},"))
                        || text.contains(&format!("range: {range} "));
                    if (name.contains("Snapshot") || name.starts_with("Range") || name.starts_with("RaftRe") || name == "RaftFenced" || name == "RaftServerFailed" || name == "RaftConfig")
                        && of_the_range
                        && (server == Some(here) || name.contains("GaveUp") || name.contains("StartOver"))
                        && !name.contains("Outstanding") && !name.contains("Confirmable") && name != "RaftRead"
                    {
                        lines.add(record.at, name, text.chars().take(260).collect());
                    }
                }
            }
        }
        println!("STORY {what} {seed}: node {here} range {range}, {} lines", lines.0.len());
        for (kind, first, last, count, detail) in &lines.0 {
            println!("STORY   {first:?} .. {last:?} x{count} {kind} {detail}");
        }
    }
}

#[test]
fn the_story() {
    let seeds = std::env::var("STORY_SEEDS").expect("STORY_SEEDS");
    for seed in seeds.split(',').map(|seed| seed.parse::<u64>().expect("a seed")) {
        for (what, n) in [
            ("rule", NodeVariants::correct()),
            ("kept", NodeVariants::of(&[NodeVariant::StuckSlotIsKept])),
        ] {
            let run = raft::run_on_the_node(seed, Variants::correct(), n, RangeVariants::correct());
            story(what, seed, &run.records);
        }
    }
}

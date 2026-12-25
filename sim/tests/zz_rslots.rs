//! Never committed: the reviewer's measurements.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::ranges::rslots::{Shape, recover};
use ananke_sim::raft::{self, messages_of, server_addr};
use ananke_sim::sweep;

fn asked(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// `rule` and `small` are the node of this tree, `kept` the node before.
fn arms() -> Vec<(String, NodeVariants)> {
    let kept = NodeVariants::of(&[NodeVariant::StuckSlotIsKept]);
    let names = asked("RSLOTS_ARMS", "rule,kept");
    let arm = |name: &str| (name.to_owned(), if name == "kept" { kept } else { NodeVariants::correct() });
    names.split(',').map(arm).collect()
}

fn shapes() -> Vec<(&'static str, Shape)> {
    let many = Shape {
        cap: 2,
        chunk: 1024,
        keys: 40,
        value: 1500,
        sst: 1024,
        disk: (100, 2000),
        flap: None,
        watched: 30_000,
    };
    if asked("RSLOTS_SHAPES", "") == "long" {
        let long = Shape { chunk: 2048, keys: 30, sst: 64 << 20, watched: 40_000, ..many };
        return vec![
            ("long installs, 45 kB", long),
            ("long installs, 90 kB", Shape { keys: 60, ..long }),
            ("long installs, 90 kB, three slots", Shape { keys: 60, cap: 3, ..long }),
        ];
    }
    vec![
        ("many tables", many),
        ("many tables, slower disk", Shape { disk: (200, 4000), ..many }),
        ("one table", Shape { sst: 64 << 20, ..many }),
        ("many tables, one slot", Shape { cap: 1, ..many }),
        ("flap 400/300", Shape { sst: 64 << 20, flap: Some((400, 300)), watched: 15_000, ..many }),
        ("flap 200/300", Shape { sst: 64 << 20, flap: Some((200, 300)), watched: 15_000, ..many }),
    ]
}

#[test]
fn recovery() {
    let seeds: u64 = asked("RSLOTS_SEEDS", "100").parse().expect("a number");
    for (what, shape) in shapes() {
        for (arm, node) in arms() {
            let lines = sweep(seeds, |seed| {
                recover(seed + 1, node, &shape).unwrap_or_else(|why| format!("NOT BUILT {why}"))
            });
            for (seed, line) in lines.iter().enumerate() {
                println!("REC|{what}|{arm}|{}|{line}", seed + 1);
            }
        }
    }
}

fn id(at: std::net::SocketAddr) -> Option<u64> {
    (1..=9).find(|&id| server_addr(id) == at)
}

struct Loss {
    at: Instant,
    server: u64,
    range: u64,
    from: u64,
    by: String,
    /// The next chunk of the stream: when it left and of which place.
    next: Option<(u128, String)>,
    /// When it was told `More` or `Restart` again, how often to start over, and the install.
    again: Option<u128>,
    restarts: usize,
    installed: Option<u128>,
    /// What its leader sent last before the loss, and when.
    before: String,
}

fn losses(records: &[TraceRecord]) -> Vec<String> {
    let mut all: Vec<Loss> = Vec::new();
    let mut last: BTreeMap<(u64, u64, u64), (Instant, String)> = BTreeMap::new();
    for record in records {
        let since = |loss: &Loss| record.at.duration_since(loss.at).as_millis();
        match &record.event {
            TraceEvent::RaftSnapshotSlotPassed { server, range, from, by_range, by } => {
                let before = last.get(&(*from, *server, *range)).map_or_else(String::new, |(at, what)| {
                    format!("{what} {} ms before", record.at.duration_since(*at).as_millis())
                });
                all.push(Loss {
                    at: record.at,
                    server: *server,
                    range: *range,
                    from: *from,
                    by: format!("r{by_range} of {by}"),
                    next: None,
                    again: None,
                    restarts: 0,
                    installed: None,
                    before,
                });
            }
            TraceEvent::RaftSnapshot { server, range, taken: false, .. } => {
                for loss in &mut all {
                    if (loss.server, loss.range) == (*server, *range) && loss.installed.is_none() {
                        loss.installed = Some(since(loss));
                    }
                }
            }
            TraceEvent::MessageSent { from, to, payload, .. } => {
                let (Some(from), Some(to)) = (id(*from), id(*to)) else { continue };
                for (range, message) in messages_of(payload) {
                    match message {
                        Message::InstallSnapshot { file, offset, last_index, .. } => {
                            let what = format!("{}@{offset} of {last_index}", String::from_utf8_lossy(&file));
                            for loss in &mut all {
                                if (loss.server, loss.range, loss.from) == (to, range, from) && loss.next.is_none() {
                                    loss.next = Some((since(loss), what.clone()));
                                }
                            }
                            last.insert((from, to, range), (record.at, what));
                        }
                        Message::InstallSnapshotResponse { status, .. } => {
                            for loss in &mut all {
                                if (loss.server, loss.range, loss.from) != (from, range, to) || loss.installed.is_some() {
                                    continue;
                                }
                                if matches!(status, SnapshotStatus::More | SnapshotStatus::Restart) && loss.again.is_none() {
                                    loss.again = Some(since(loss));
                                }
                                loss.restarts += usize::from(status == SnapshotStatus::Restart);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let line = |loss: &Loss| {
        format!(
            "at {:?} n{} r{} of {} to {}; {}; next {:?}; slot again {:?} ms, start-overs {}, installed {:?} ms",
            loss.at, loss.server, loss.range, loss.from, loss.by, loss.before, loss.next, loss.again, loss.restarts, loss.installed
        )
    };
    all.iter().map(line).collect()
}

/// Every slot that changed hands in the node sweep.
#[test]
fn wide() {
    let seeds = asked("RSLOTS_WIDE", "0..100");
    let (from, to) = seeds.split_once("..").expect("FROM..TO");
    let (from, to): (u64, u64) = (from.parse().expect("a number"), to.parse().expect("a number"));
    for (arm, node) in arms() {
        let lines = sweep(to - from, |i| {
            let run = raft::run_on_the_node(from + i, Variants::correct(), node, RangeVariants::correct());
            losses(&run.records)
        });
        let runs = lines.iter().filter(|line| !line.is_empty()).count();
        for (i, line) in lines.iter().enumerate() {
            for one in line {
                println!("LOSS|{arm}|{}|{one}", from + i as u64);
            }
        }
        println!("WIDE|{arm}|{from}..{to}|{} runs, {runs} with a loss, {} losses", lines.len(), lines.iter().map(Vec::len).sum::<usize>());
    }
}

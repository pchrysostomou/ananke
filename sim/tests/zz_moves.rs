//! Temporary, never committed: every seed on the server with the rule and on the one without
//! it, record by record, with the mark of the take cleared from every payload.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, quorum, raft, ranges, reseed, shard, sweep};

/// One run of a family.
fn run(family: &str, seed: u64, v: Variants, n: NodeVariants) -> Vec<TraceRecord> {
    let r = RangeVariants::correct();
    match family {
        "raft" => raft::run(seed, v).records,
        "membership-group" => membership::run_on(Cluster::OneGroup, seed, v).records,
        "membership-node" => membership::run_on_node(Cluster::Node, seed, v, n, r).records,
        "node" => raft::run_on_the_node(seed, v, n, r).records,
        "shard" => shard::run_of(seed, v, n, r).records().to_vec(),
        "reseed" => reseed::run(seed, v, n).records,
        "reseed-again" => reseed::run_restarted_again(seed, v, n).records,
        "after-split" => reseed::run_after_split_under(seed, n).records,
        "split-after-reseed" => reseed::run_split_after_reseed(seed, n).records,
        "replayed-range" => reseed::run_split_of_a_replayed_range(seed, n).records,
        "unconfirmable-reads" => reseed::run_unconfirmable_reads(seed, v).records,
        "quorum-blocked" => quorum::run(seed, v, quorum::Half::Blocked).records,
        "quorum-open" => quorum::run(seed, v, quorum::Half::Open).records,
        "quorum-early" => quorum::run(seed, v, quorum::Half::Early).records,
        "quorum-node" => quorum::node_run(seed, v, n).records,
        "install" => install::run(seed, v, n).records,
        "ranges" => ranges::run(seed, v, n).records().to_vec(),
        other => panic!("no family {other}"),
    }
}

/// Whether a family runs on the node, whose frames carry several messages.
#[allow(dead_code)]
fn on_the_node(family: &str) -> bool {
    !(family == "raft"
        || family == "membership-group"
        || family == "unconfirmable-reads"
        || (family.starts_with("quorum-") && family != "quorum-node"))
}

/// The hash of the whole trace as it stands.
fn raw(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut text = String::new();
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        hasher.write(text.as_bytes());
    }
    format!(
        "RAW {family} {seed} {:016x} {}",
        hasher.finish(),
        records.len()
    )
}

/// `MOVES` is a list of families with seeds: `raft:0..1000,node:0..500`.
fn each(judge: impl Fn(&str, u64) -> String + Sync + Send) {
    let asked = std::env::var("MOVES").expect("MOVES says what to run");
    for part in asked.split(',') {
        let (family, seeds) = part.split_once(':').expect("FAMILY:FROM..TO");
        let (from, to) = seeds.split_once("..").expect("FROM..TO");
        let from: u64 = from.parse().expect("a number");
        let to: u64 = to.parse().expect("a number");
        let lines = sweep(to - from, |i| judge(family, from + i));
        println!("\n{}", lines.join("\n"));
    }
}

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_raft::message::{Frame, Message, SnapshotStatus};
use ananke_shard::variant::NodeVariant;
use bytes::Bytes;
use std::collections::BTreeMap;

/// The Raft messages of a payload, each with its range; none for any other payload.
fn messages(payload: &Bytes, node: bool) -> Vec<(u64, Frame)> {
    if node {
        ananke_shard::frame::decode(payload)
            .map(|d| {
                d.messages
                    .into_iter()
                    .map(|m| (m.range.0, m.frame))
                    .collect()
            })
            .unwrap_or_default()
    } else {
        Frame::decode(payload.clone())
            .map(|frame| vec![(0, frame)])
            .unwrap_or_default()
    }
}

/// Clears what the numbers add to a message, on both sides of the comparison: the number, and the
/// incarnation of an answer that is not `Installed`, whose place the number has.
fn clear(frame: &mut Frame) {
    match &mut frame.message {
        Message::InstallSnapshot { number, .. } => *number = 0,
        Message::InstallSnapshotResponse {
            status,
            incarnation,
            answers,
            ..
        } => {
            *answers = 0;
            if *status != SnapshotStatus::Installed {
                *incarnation = 0;
            }
        }
        _ => {}
    }
}

fn same(a: &TraceRecord, b: &TraceRecord, node: bool) -> bool {
    if format!("{a:?}") == format!("{b:?}") {
        return true;
    }
    let (
        TraceEvent::MessageSent {
            id,
            from,
            to,
            payload,
        },
        TraceEvent::MessageSent {
            id: i,
            from: f,
            to: t,
            payload: p,
        },
    ) = (&a.event, &b.event)
    else {
        return false;
    };
    let cleared = |payload: &Bytes| {
        let mut all = messages(payload, node);
        all.iter_mut().for_each(|(_, frame)| clear(frame));
        all
    };
    let (x, y) = (cleared(payload), cleared(p));
    a.at == b.at
        && (id, from, to) == (i, f, t)
        && payload.len() == p.len()
        && !x.is_empty()
        && x == y
}

/// What a run's streams cost: (streams, places, chunk frames sent, the most frames for one place in a
/// stream, the longest time from a stream's first chunk to its `Installed` answer in microseconds,
/// streams with no such answer).
fn cost(records: &[TraceRecord], node: bool) -> (usize, usize, usize, usize, u128, usize) {
    type Key = (String, String, u64, u64, u64, u64, u32);
    let mut chunks: BTreeMap<Key, BTreeMap<(Bytes, u64), usize>> = BTreeMap::new();
    let mut first: BTreeMap<Key, Instant> = BTreeMap::new();
    let mut done: BTreeMap<(String, String, u64, u64, u64, u32), Vec<Instant>> = BTreeMap::new();
    for record in records {
        let TraceEvent::MessageSent {
            from, to, payload, ..
        } = &record.event
        else {
            continue;
        };
        for (range, frame) in messages(payload, node) {
            let (from, to) = (from.to_string(), to.to_string());
            match frame.message {
                Message::InstallSnapshot {
                    term,
                    last_index,
                    last_term,
                    take,
                    file,
                    offset,
                    ..
                } => {
                    let key = (from, to, range, term, last_index, last_term, take);
                    first.entry(key.clone()).or_insert(record.at);
                    *chunks
                        .entry(key)
                        .or_default()
                        .entry((file, offset))
                        .or_default() += 1;
                }
                Message::InstallSnapshotResponse {
                    last_index,
                    last_term,
                    take,
                    status: SnapshotStatus::Installed,
                    ..
                } => {
                    done.entry((to, from, range, last_index, last_term, take))
                        .or_default()
                        .push(record.at);
                }
                _ => {}
            }
        }
    }
    let (mut longest, mut open) = (0, 0);
    for ((from, to, range, _, index, term, take), at) in &first {
        let end = done
            .get(&(from.clone(), to.clone(), *range, *index, *term, *take))
            .and_then(|all| all.iter().find(|end| *end >= at));
        match end {
            Some(end) => longest = longest.max(end.duration_since(*at).as_micros()),
            None => open += 1,
        }
    }
    (
        chunks.len(),
        chunks.values().map(BTreeMap::len).sum(),
        chunks.values().flat_map(BTreeMap::values).sum(),
        chunks
            .values()
            .flat_map(BTreeMap::values)
            .copied()
            .max()
            .unwrap_or(0),
        longest,
        open,
    )
}

/// How long a refused server needs until it is back: (refusals, replicas that took their leader's
/// word that the loss is settled, the longest time from the server's last refusal to that word in
/// microseconds, the sum of them).
fn back(records: &[TraceRecord]) -> (usize, usize, u128, u128) {
    let mut refused: BTreeMap<u64, Instant> = BTreeMap::new();
    let (mut refusals, mut settled, mut longest, mut sum) = (0, 0, 0, 0);
    for record in records {
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                refusals += 1;
                refused.insert(*server, record.at);
            }
            TraceEvent::RaftReseedSettled { server, .. } => {
                if let Some(at) = refused.get(server) {
                    let took = record.at.duration_since(*at).as_micros();
                    settled += 1;
                    sum += took;
                    longest = longest.max(took);
                }
            }
            _ => {}
        }
    }
    (refusals, settled, longest, sum)
}

fn before() -> (Variants, NodeVariants) {
    (
        Variants::from(Variant::AnswersEveryCopy),
        NodeVariants::of(&[NodeVariant::AnswersEveryCopy]),
    )
}

fn judge(family: &str, seed: u64) -> String {
    let node = on_the_node(family);
    let now = run(family, seed, Variants::correct(), NodeVariants::correct());
    let (v, n) = before();
    let was = run(family, seed, v, n);
    let first = now
        .iter()
        .zip(&was)
        .position(|(a, b)| !same(a, b, node))
        .or((now.len() != was.len()).then_some(now.len().min(was.len())));
    let how = if first.is_none() { "same" } else { "moved" };
    let resumed = now
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::RaftSnapshotResumed { .. }))
        .count();
    let was_resumed = was
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::RaftSnapshotResumed { .. }))
        .count();
    format!(
        "{}\nMOVES {family} {seed} {how} now {:?} was {:?} resumed {resumed} {was_resumed} records {} {} back {:?} {:?}",
        raw(family, seed, &was),
        cost(&now, node),
        cost(&was, node),
        now.len(),
        was.len(),
        back(&now),
        back(&was)
    )
}

#[test]
fn moves() {
    each(judge);
}

/// The time that the same runs take with the rule and without it, one after the other on one machine.
#[test]
fn times() {
    let asked = std::env::var("MOVES").expect("MOVES says what to run");
    for part in asked.split(',') {
        let (family, seeds) = part.split_once(':').expect("FAMILY:FROM..TO");
        let to: u64 = seeds
            .split_once("..")
            .expect("FROM..TO")
            .1
            .parse()
            .expect("a number");
        for round in 0..2 {
            for (name, (v, n)) in [
                ("now", (Variants::correct(), NodeVariants::correct())),
                ("was", before()),
            ] {
                let began = std::time::Instant::now();
                let records: usize = sweep(to, |seed| run(family, seed, v, n).len())
                    .into_iter()
                    .sum();
                println!(
                    "\nTIMES {family} {to} round {round} {name} {:.1} s, {records} records",
                    began.elapsed().as_secs_f64()
                );
            }
        }
    }
}

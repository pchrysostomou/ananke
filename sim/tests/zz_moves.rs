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

// PAIR
use ananke_env::TraceEvent;
use ananke_raft::core::Variant;
use ananke_raft::message::{Frame, Message};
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

/// Clears the mark from a message of a stream, and gives (term, index, the entry's term,
/// the mark, whether it is a chunk).
fn clear(frame: &mut Frame) -> Option<(u64, u64, u64, u32, bool)> {
    match &mut frame.message {
        Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            ..
        } => Some((*term, *last_index, *last_term, std::mem::take(take), true)),
        Message::InstallSnapshotResponse {
            term,
            last_index,
            last_term,
            take,
            ..
        } => Some((*term, *last_index, *last_term, std::mem::take(take), false)),
        _ => None,
    }
}

/// Whether two records say the same but for the marks, and whether a mark differs.
fn same(a: &TraceRecord, b: &TraceRecord, node: bool) -> (bool, bool) {
    if a == b {
        return (true, false);
    }
    let (
        TraceEvent::MessageSent {
            id,
            from,
            to,
            payload,
        },
        TraceEvent::MessageSent {
            id: id_b,
            from: from_b,
            to: to_b,
            payload: payload_b,
        },
    ) = (&a.event, &b.event)
    else {
        return (false, false);
    };
    if (a.at, a.decided, a.node, *id, *from, *to, payload.len())
        != (
            b.at,
            b.decided,
            b.node,
            *id_b,
            *from_b,
            *to_b,
            payload_b.len(),
        )
    {
        return (false, false);
    }
    let cleared = |payload: &Bytes| {
        let mut all = messages(payload, node);
        let mut any = false;
        for (_, frame) in &mut all {
            any |= clear(frame).is_some();
        }
        (any, all)
    };
    let (any, left) = cleared(payload);
    let (_, right) = cleared(payload_b);
    (any && left == right, true)
}

/// How many streams a trace has (one for each sender, receiver, range, term, index and
/// entry's term), and the records of the chunks whose take is another one than that of the
/// chunk before them on their stream.
fn changes(records: &[TraceRecord], node: bool) -> (usize, Vec<usize>) {
    let mut last: BTreeMap<String, u32> = BTreeMap::new();
    let mut changed = Vec::new();
    for (i, record) in records.iter().enumerate() {
        let TraceEvent::MessageSent {
            from, to, payload, ..
        } = &record.event
        else {
            continue;
        };
        for (range, mut frame) in messages(payload, node) {
            if let Some((term, index, last_term, take, true)) = clear(&mut frame) {
                let key = format!("{from} {to} {range} {term} {index} {last_term}");
                if last.insert(key, take).is_some_and(|before| before != take) {
                    changed.push(i);
                }
            }
        }
    }
    (last.len(), changed)
}

fn short(record: Option<&TraceRecord>) -> String {
    let text = format!("{record:?}").replace('\n', " ");
    text.chars().take(260).collect()
}

fn judge(family: &str, seed: u64) -> String {
    let node = on_the_node(family);
    let with = run(family, seed, Variants::default(), NodeVariants::correct());
    let without = if node {
        let n = NodeVariants::correct().with(NodeVariant::StreamOfNoTake);
        run(family, seed, Variants::default(), n)
    } else {
        let v = Variants::from(Variant::StreamOfNoTake);
        run(family, seed, v, NodeVariants::correct())
    };
    let mut marks = 0u64;
    let mut at = None;
    for (i, (a, b)) in with.iter().zip(&without).enumerate() {
        let (equal, marked) = same(a, b, node);
        if !equal {
            at = Some(i);
            break;
        }
        marks += u64::from(marked);
    }
    if at.is_none() && with.len() != without.len() {
        at = Some(with.len().min(without.len()));
    }
    let (streams, changed) = changes(&with, node);
    let first = changed.first().map(|&i| (i, with[i].at));
    let said = match at {
        None => format!(
            "MOVES {family} {seed} same {} marks {marks} streams {streams} changes {} first {first:?}",
            with.len(),
            changed.len()
        ),
        Some(i) => format!(
            "MOVES {family} {seed} moved {}/{} at {i} marks {marks} streams {streams} changes {} first {first:?} || {} || {}",
            with.len(),
            without.len(),
            changed.len(),
            short(with.get(i)),
            short(without.get(i))
        ),
    };
    format!("{said}\n{}", raw(family, seed, &without))
}
// END PAIR

#[test]
fn moves() {
    each(judge);
}

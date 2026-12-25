//! Temporary, never committed: every seed on the server with the rule and on the one without
//! it, the base's half: the hash of each trace.
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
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
use ananke_raft::message::{Frame, Message, SnapshotStatus};
use bytes::Bytes;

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

/// What became of the receive slots of a run: how many went to another stream, how many of those
/// that lost one were answered again (at all, and within the time in which a leader goes on with a
/// chunk that nobody answers), the longest time from a range's first answer on a node to its
/// install there, and how many ranges wait at the end and for how long.
fn slots(records: &[TraceRecord], node: bool) -> String {
    let id = |at: std::net::SocketAddr| (1..=9).find(|&id| raft::server_addr(id) == at);
    let mut lost: Vec<(Instant, u64, u64, u64, bool, bool)> = Vec::new();
    let mut since: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let (mut longest, mut waited) = (0, 0);
    for record in records {
        match &record.event {
            TraceEvent::RaftSnapshotSlotPassed {
                server,
                range,
                from,
                ..
            } => lost.push((record.at, *server, *range, *from, false, false)),
            TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                if let Some(at) = since.remove(&(*server, *range)) {
                    longest = longest.max(record.at.duration_since(at).as_millis());
                }
            }
            TraceEvent::MessageSent {
                from, to, payload, ..
            } => {
                for (range, frame) in messages(payload, node) {
                    let Message::InstallSnapshotResponse { status, .. } = frame.message else {
                        continue;
                    };
                    let (Some(here), Some(there)) = (id(*from), id(*to)) else {
                        continue;
                    };
                    for one in &mut lost {
                        if (one.1, one.2, one.3) == (here, range, there) {
                            one.4 = true;
                            one.5 |= record.at.duration_since(one.0).as_millis() <= 250;
                        }
                    }
                    waited += usize::from(status == SnapshotStatus::Waiting);
                    if status != SnapshotStatus::Installed {
                        since.entry((here, range)).or_insert(record.at);
                    }
                }
            }
            _ => {}
        }
    }
    let end = records.last().map_or(0, |last| {
        let open = since.values().map(|at| last.at.duration_since(*at));
        open.map(|open| open.as_millis()).max().unwrap_or(0)
    });
    format!(
        "passed {} again {} soon {} longest {longest} open {} for {end} waits {waited}",
        lost.len(),
        lost.iter().filter(|one| one.4).count(),
        lost.iter().filter(|one| one.5).count(),
        since.len(),
    )
}

#[test]
fn moves() {
    each(|family, seed| {
        let of = |n| run(family, seed, Variants::correct(), n);
        let kept = of(NodeVariants::of(&[NodeVariant::StuckSlotIsKept]));
        let now = of(NodeVariants::correct());
        let was = raw(family, seed, &kept);
        let is = raw(family, seed, &now);
        let moved = was != is;
        let node = on_the_node(family);
        format!(
            "{was}\nSLOTS {family} {seed} moved {moved} now ({}) was ({})",
            slots(&now, node),
            slots(&kept, node)
        )
    });
}

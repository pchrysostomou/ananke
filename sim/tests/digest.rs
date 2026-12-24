//! Temporary, never committed: a digest of every seed's whole trace, one line a seed.
//!
//! `DIGEST family seed whole records before asked answered removed outdated created raw`: a hash
//! of the text of every record, how many there are, the same hash of the records that stand before
//! the first question of a collector to a range's leader, and how often a run holds such a
//! question, its answer, a collection, a stream refused as outdated, and an install that made a
//! replica. What D-211 only adds to an event's text is left out of these hashes: the marks that a
//! start states, what a removal keeps, and the numbers in a mark's file name. The last field is the
//! hash of the text as it is, which is what the common harness prints.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::apply::Command;
use ananke_raft::core::Variants;
use ananke_shard::client::{CollectionRead, is_ranged};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep};

/// The range set of the runs that take one.
fn set() -> RangeVariants {
    RangeVariants::correct()
}

/// `text` without the first stretch from `from` to `to`, `to` left in.
fn without(text: &mut String, from: &str, to: impl Fn(&str) -> usize) {
    if let Some(start) = text.find(from) {
        let end = start + to(&text[start..]);
        text.replace_range(start..end, "");
    }
}

fn normal(text: &mut String) {
    // `RangesRestated { ranges: [..], run: .., departed: [(2, 3)] }`
    without(text, ", departed: [", |rest| {
        rest.find(']').expect("a list ends") + 1
    });
    // `RangeRemoved { .., cause: Collected, kept: Some(RemovalKept { .. }) } }`
    if text.contains("RangeRemoved {") {
        without(text, ", kept: ", |rest| {
            rest.rfind(" } }").expect("a record ends")
        });
    }
    // "/n1/store-dynamic-r2-g3-t1-v2"
    let mut from = 0;
    while let Some(at) = text[from..].find("-dynamic-r") {
        let number = from + at + "-dynamic-r".len();
        let end = text[number..]
            .find(|c: char| !c.is_ascii_digit())
            .map_or(text.len(), |n| number + n);
        if text[end..].starts_with("-g") {
            let quote = text[end..].find('"').map_or(text.len(), |n| end + n);
            text.replace_range(end..quote, "");
        }
        from = end;
    }
}

fn asks(event: &TraceEvent) -> bool {
    matches!(event, TraceEvent::MessageSent { payload, .. } if is_ranged(payload)
        && CollectionRead::decode(payload.clone())
            .is_ok_and(|read| read.request.command == Command::DescribeRange))
}

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut whole = DefaultHasher::new();
    let mut raw = DefaultHasher::new();
    let mut before = None;
    let mut text = String::new();
    let mut counts = [0u64; 5];
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        raw.write(text.as_bytes());
        normal(&mut text);
        let seen = [
            asks(&record.event),
            text.contains("event: RangeCollectionAnswered {"),
            text.contains("event: RangeRemoved {"),
            text.contains("event: RaftSnapshotOverlapped {") && text.contains("Outdated")
                || text.contains("event: RaftSnapshotStartOver {") && text.contains("Outdated"),
            text.contains("event: RangeCreated {") && text.contains("cause: Snapshot"),
        ];
        if seen[0] && before.is_none() {
            before = Some(whole.finish());
        }
        for (count, seen) in counts.iter_mut().zip(seen) {
            *count += u64::from(seen);
        }
        whole.write(text.as_bytes());
    }
    let whole = whole.finish();
    let before = before.unwrap_or(whole);
    let [asked, answered, removed, outdated, created] = counts;
    format!(
        "DIGEST {family} {seed} {whole:016x} {} {before:016x} {asked} {answered} {removed} {outdated} {created} {:016x}",
        records.len(),
        raw.finish()
    )
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let lines = sweep(count, |seed| line(family, seed, &run(seed)));
    println!("{}", lines.join("\n"));
}

#[test]
fn digest_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn digest_node() {
    print("node", 1000, |seed| {
        raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), set()).records
    });
}

#[test]
fn digest_membership() {
    print("membership", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn digest_one_group() {
    print("raft", 1000, |seed| {
        raft::run(seed, Variants::default()).records
    });
    print("membership-1", 1000, |seed| {
        membership::run(seed, Variants::default()).records
    });
    print("quorum-1", 200, |seed| {
        quorum::run(seed, Variants::default(), quorum::Half::Open).records
    });
    print("quorum-1-blocked", 200, |seed| {
        quorum::run(seed, Variants::default(), quorum::Half::Blocked).records
    });
}

#[test]
fn digest_others() {
    let node = NodeVariants::correct;
    print("ranges", 1000, |seed| {
        ranges::run(seed, Variants::default(), node())
            .records()
            .to_vec()
    });
    print("split", 1000, |seed| split::run(seed, set()).records);
    print("overlap", 300, |seed| {
        split::run_overlap(seed, set()).records
    });
    print("cut", 300, |seed| {
        split::run_cut_from_the_start(seed).records
    });
    print("late", 300, |seed| {
        split::run_late_copy(seed, set()).records
    });
    print("reseed", 1000, |seed| {
        reseed::run(seed, Variants::default(), node()).records
    });
    print("after-split", 300, |seed| {
        reseed::run_after_split(seed).records
    });
    print("install", 1000, |seed| {
        install::run(seed, Variants::default(), node()).records
    });
    print("quorum", 300, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
    print("move", 300, |seed| {
        r#move::crash_stayer(seed, set()).records
    });
}

#[test]
fn digest_collection() {
    for shape in Shape::ALL {
        print(shape.name(), 100, |seed| {
            collection::run(seed, shape, set()).records
        });
    }
}

#[test]
fn dump_held() {
    for seed in [0, 1] {
        let shape = Shape::ALL.iter().copied().find(|shape| shape.name() == "collection-held-success").expect("the shape");
        for record in &collection::run(seed, shape, set()).records {
            if matches!(record.event, TraceEvent::TaskSpawned { .. } | TraceEvent::TaskPolled { .. } | TraceEvent::TaskCompleted { .. } | TraceEvent::TimeAdvanced { .. }) {
                continue;
            }
            let text = match &record.event {
                TraceEvent::MessageSent { id, from, to, payload } => {
                    let mut out = String::new();
                    ananke_shard::frame::studio(payload).write_to(&mut out).expect("text");
                    format!("SENT {id:?} {from}->{to} {out}")
                }
                other => format!("{other:?}"),
            };
            println!("DUMP {seed} {:?} {:?} {text}", record.at, record.node.map(|n| n.get()));
        }
    }
}

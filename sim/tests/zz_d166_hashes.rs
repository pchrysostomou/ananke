//! Temporary, never committed: each run's trace hash as it is, and with the two events of a
//! collection's read put back as they were before D-166's check 14: an answer under the
//! operator's name without the asker and the read's number, and no refusal.
//!
//! One line a run: scenario, seed, the hash, the hash put back, the records, the answers, the
//! refusals, the collections.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{install, membership, quorum, ranges, reseed, shard, split, sweep};

fn fnv(bytes: &[u8], mut hash: u64) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

const START: u64 = 0xcbf2_9ce4_8422_2325;

fn put_back(text: &str) -> Option<String> {
    if text.contains("RangeCollectionRefused {") {
        return None;
    }
    let Some((head, fields)) = text.split_once("RangeCollectionAnswered {") else {
        return Some(text.to_owned());
    };
    let (first, rest) = fields.split_once(" asker: ").expect("an asker");
    let (_, rest) = rest.split_once(" index: ").expect("an index");
    Some(format!("{head}RangeDescriptorRead {{{first} index: {rest}"))
}

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let (mut full, mut back) = (START, START);
    let (mut answered, mut refused, mut removed) = (0, 0, 0);
    for record in records {
        let text = format!("{record:?}");
        full = fnv(text.as_bytes(), full);
        answered += u64::from(text.contains("RangeCollectionAnswered {"));
        refused += u64::from(text.contains("RangeCollectionRefused {"));
        removed += u64::from(text.contains("RangeRemoved {"));
        if let Some(text) = put_back(&text) {
            back = fnv(text.as_bytes(), back);
        }
    }
    format!(
        "HASH {name} {seed} {full:016x} {back:016x} {} {answered} {refused} {removed}",
        records.len()
    )
}

fn tier(name: &str, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let count = std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20);
    for line in sweep(count, |seed| line(name, seed, &run(seed))) {
        println!("{line}");
    }
}

#[test]
fn zz_one_group() {
    tier("one-group", |seed| raft::run(seed, Variants::default()).records);
}

#[test]
fn zz_node() {
    tier("node", |seed| {
        raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

#[test]
fn zz_membership_one_group() {
    tier("membership-one-group", |seed| {
        membership::run_on(Cluster::OneGroup, seed, Variants::default()).records
    });
}

#[test]
fn zz_membership_node() {
    tier("membership-node", |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn zz_ranges() {
    tier("ranges", |seed| {
        ranges::run(seed, Variants::default(), NodeVariants::correct())
            .checked
            .records
    });
}

#[test]
fn zz_install() {
    tier("install", |seed| {
        install::run(seed, Variants::default(), NodeVariants::correct()).records
    });
}

#[test]
fn zz_joiner_reseed() {
    tier("joiner-reseed", |seed| install::run_joiner_reseed(seed).records);
}

#[test]
fn zz_reseed() {
    tier("reseed", |seed| {
        reseed::run(seed, Variants::default(), NodeVariants::correct()).records
    });
}

#[test]
fn zz_shard() {
    tier("shard", |seed| shard::run(seed).checked.records);
}

#[test]
fn zz_split() {
    tier("split", |seed| split::run(seed, RangeVariants::correct()).records);
}

#[test]
fn zz_split_overlap() {
    tier("split-overlap", |seed| {
        split::run_overlap(seed, RangeVariants::correct()).records
    });
}

#[test]
fn zz_quorum() {
    tier("quorum", |seed| {
        quorum::run(seed, Variants::default(), quorum::Half::Open).records
    });
}

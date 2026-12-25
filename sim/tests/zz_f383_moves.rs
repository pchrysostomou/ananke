//! f383, never committed: the storage sweeps' runs hashed, so that two trees can be compared.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_sim::engine::{self, Schedule};
use ananke_sim::sweep;
use ananke_storage::engine::Variant;

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn hash(name: &str, schedule: fn() -> Schedule, variant: Variant) {
    let runs = sweep(1000, |seed| {
        let report = engine::run_with(seed, schedule(), variant);
        let mut dropped: BTreeMap<&'static str, u64> = BTreeMap::new();
        for record in &report.records {
            if let TraceEvent::SstDropped { reason, .. } = &record.event {
                *dropped.entry(*reason).or_default() += 1;
            }
        }
        (fnv(report.jsonl.as_bytes()), report.check().is_ok(), dropped)
    });
    let mut dropped: BTreeMap<&'static str, u64> = BTreeMap::new();
    for (_, _, d) in &runs {
        for (reason, n) in d {
            *dropped.entry(*reason).or_default() += n;
        }
    }
    let ok = runs.iter().filter(|r| r.1).count();
    for (at, part) in runs.chunks(100).enumerate() {
        let all: Vec<u8> = part.iter().flat_map(|r| r.0.to_le_bytes()).collect();
        println!("HASH {name} {variant:?} {}00.. {:016x}", at, fnv(&all));
    }
    println!("SUM {name} {variant:?} seeds {} pass {ok} dropped {dropped:?}", runs.len());
}

#[test]
fn a_default_and_broken() {
    hash("default", Schedule::default, Variant::Correct);
    hash("default", Schedule::default, Variant::NoWalBeforeMemtable);
    hash("default", Schedule::default, Variant::ReleaseBeforeManifest);
    hash("default", Schedule::default, Variant::DeleteBeforeManifest);
}

#[test]
fn b_deep() {
    hash("deep", Schedule::deep, Variant::Correct);
}

#[test]
fn c_spans() {
    hash("install", Schedule::install, Variant::Correct);
    hash("install", Schedule::install, Variant::SpanCheckpointUnsynced);
    hash("range_delete", Schedule::range_delete, Variant::Correct);
    hash("seek", Schedule::seek, Variant::Correct);
}

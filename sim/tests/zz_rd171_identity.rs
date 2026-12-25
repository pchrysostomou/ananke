//! MARK-rd171, never committed: every record of the correct node's runs, hashed per seed, so that
//! two trees can be compared line by line. FNV-1a 64 over each record's `Debug`, times included.
//! A line also says how many cores were held for a collection and how many replicas went.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::r#move::collecting::{Leaves, crash_collecting};
use ananke_sim::raft::Cluster;
use ananke_sim::{collection, membership, seeds, shard, sweep};
use std::fmt::Write as _;

struct Fnv(u64);

impl std::fmt::Write for Fnv {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        for &byte in s.as_bytes() {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        Ok(())
    }
}

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> (String, [u64; 2]) {
    let mut hash = Fnv(0xcbf2_9ce4_8422_2325);
    let mut seen = [0; 2];
    for record in records {
        write!(hash, "{record:?}").unwrap();
        match record.event {
            TraceEvent::RangeCollectionHeld { .. } => seen[0] += 1,
            TraceEvent::RangeRemoved { .. } => seen[1] += 1,
            _ => {}
        }
    }
    let [held, removed] = seen;
    let text = format!("RD171 {name} {seed} {} {:016x} {held} {removed}", records.len(), hash.0);
    (text, seen)
}

fn print(name: &str, count: u64, run: impl Fn(u64) -> (String, [u64; 2]) + Sync + Send) {
    let lines = sweep(count, run);
    let sum = |at: usize| lines.iter().map(|(_, seen)| seen[at]).sum::<u64>();
    let on = |at: usize| lines.iter().filter(|(_, seen)| seen[at] > 0).count();
    for (text, _) in &lines {
        println!("{text}");
    }
    println!(
        "RD171-SUM {name}: {count} seeds, {} cores held on {} seeds, {} replicas removed on {} seeds",
        sum(0), on(0), sum(1), on(1)
    );
}

#[test]
fn a_the_sharded_sweep() {
    print("sharded", seeds(), |seed| {
        let report = shard::run(seed);
        line("sharded", seed, report.records())
    });
}

#[test]
fn b_the_membership_sweep_on_the_node() {
    print("membership", seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::default());
        line("membership", seed, &report.records)
    });
}

#[test]
fn c_the_crash_at_a_collection() {
    for leaves in Leaves::ALL {
        let name = format!("collecting-{leaves:?}");
        print(&name, seeds(), |seed| {
            line(&name, seed, &crash_collecting(seed, leaves, RangeVariants::correct()).records)
        });
    }
}

#[test]
fn d_the_shapes_of_collection() {
    for shape in collection::Shape::ALL {
        let name = shape.name();
        print(name, (seeds() / 5).max(1), |seed| {
            line(name, seed, &collection::run(seed, shape, RangeVariants::correct()).records)
        });
    }
}

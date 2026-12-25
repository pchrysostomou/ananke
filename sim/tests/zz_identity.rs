//! Not committed. One line per scenario and seed: how many records, and an FNV-1a hash over each
//! one's `Debug`, times included. Run on two trees, and compared line by line.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::Shape;
use ananke_sim::r#move::{self, collecting, replaying, superseded};
use ananke_sim::raft::Cluster;
use ananke_sim::{
    collection, install, lease, membership, raft, ranges, reseed, seeds, shard, split, sweep,
};

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for record in records {
        for byte in format!("{record:?}").bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{name} {seed} {} {hash:016x}", records.len())
}

/// Seventy-five seeds from `part` times as many on: four parts are the 300 seeds of one run.
fn identity(part: u64) {
    assert_eq!(seeds(), 75, "the parts are of 75 seeds");
    let lines = sweep(seeds(), |index| {
        let seed = part * 75 + index;
        let (raft_ok, node, range) =
            (Variants::default, NodeVariants::correct, RangeVariants::correct);
        let of = |name: &str, records: &[TraceRecord]| line(name, seed, records);
        let mut out = vec![
            of("raft", &raft::run(seed, raft_ok()).records),
            of("node", &raft::run_on_the_node(seed, raft_ok(), node(), range()).records),
            of("membership", &membership::run(seed, raft_ok()).records),
            of("membership-node", &membership::run_on(Cluster::Node, seed, raft_ok()).records),
            of("shard", shard::run(seed).records()),
            of("ranges", ranges::run(seed, raft_ok(), node()).records()),
            of("install", &install::run(seed, raft_ok(), node()).records),
            of("reseed", &reseed::run(seed, raft_ok(), node()).records),
            of("reseed-split", &reseed::run_after_split(seed).records),
            of("split", &split::run(seed, range()).records),
            of("split-overlap", &split::run_overlap(seed, range()).records),
            of("split-late-copy", &split::run_late_copy(seed, range()).records),
            of("split-crash", &split::crash::crash_splitting(seed, range()).records),
            of("lease", &lease::hand_over(Cluster::Node, seed, raft_ok()).checked.records),
            of("lease-restart", &lease::restart(Cluster::Node, seed, raft_ok()).checked.records),
            of("move-a", &r#move::crash_stayer(seed, range()).records),
            of("move-receiver", &r#move::restart_receiver(seed, range()).records),
            of("move-b", &superseded::cut_off_leader(seed, range()).records),
            of("move-replay", &replaying::replay_a_split(seed, range()).records),
        ];
        for leaves in [collecting::Leaves::CutOff, collecting::Leaves::Connected] {
            let run = collecting::crash_collecting(seed, leaves, range());
            out.push(of(&format!("move-c-{leaves:?}"), &run.records));
        }
        for shape in Shape::ALL {
            out.push(of(shape.name(), &collection::run(seed, shape, range()).records));
        }
        out
    });
    for line in lines.iter().flatten() {
        println!("@@ID {line}");
    }
}

#[test]
fn part_0() {
    identity(0);
}

#[test]
fn part_1() {
    identity(1);
}

#[test]
fn part_2() {
    identity(2);
}

#[test]
fn part_3() {
    identity(3);
}

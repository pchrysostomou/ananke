//! Temporary, never committed: `D family seed hash hash ..`, the hash of each run's whole trace, twenty seeds a line.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::{far_behind, install, lease, left_out, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep};

const SEEDS: u64 = 200;

fn set() -> RangeVariants {
    RangeVariants::correct()
}

fn node() -> NodeVariants {
    NodeVariants::correct()
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let hashes = sweep(count, |seed| {
        let mut whole = DefaultHasher::new();
        let mut text = String::new();
        for record in &run(seed) {
            text.clear();
            write!(text, "{record:?}").expect("a string takes it");
            whole.write(text.as_bytes());
        }
        whole.finish()
    });
    for (at, some) in hashes.chunks(20).enumerate() {
        let line: Vec<String> = some.iter().map(|hash| format!("{hash:016x}")).collect();
        println!("D {family} {} {}", at * 20, line.join(" "));
    }
}

fn correct() -> Variants {
    Variants::default()
}

#[test]
fn a_shard() {
    print("shard", SEEDS, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn b_node() {
    print("node", SEEDS, |seed| raft::run_on_the_node(seed, correct(), node(), set()).records);
}

#[test]
fn c_groups() {
    print("membership", SEEDS, |seed| membership::run_on(Cluster::Node, seed, correct()).records);
    print("raft", SEEDS, |seed| raft::run(seed, correct()).records);
    print("membership-1", SEEDS, |seed| membership::run(seed, correct()).records);
    print("quorum-1", SEEDS, |seed| quorum::run(seed, correct(), quorum::Half::Open).records);
    print("quorum-1-blocked", SEEDS, |seed| quorum::run(seed, correct(), quorum::Half::Blocked).records);
}

#[test]
fn d_ranges_and_splits() {
    print("ranges", SEEDS, |seed| ranges::run(seed, correct(), node()).records().to_vec());
    print("split", SEEDS, |seed| split::run(seed, set()).records);
    print("overlap", SEEDS, |seed| split::run_overlap(seed, set()).records);
    print("overlap-resplit", SEEDS, |seed| split::run_overlap_resplit(seed, node()).records);
    print("cut", SEEDS, |seed| split::run_cut_from_the_start(seed).records);
    print("late", SEEDS, |seed| split::run_late_copy(seed, set()).records);
}

#[test]
fn e_reseeds_and_installs() {
    print("reseed", SEEDS, |seed| reseed::run(seed, correct(), node()).records);
    print("restarted-again", SEEDS, |seed| reseed::run_restarted_again(seed, correct(), node()).records);
    print("after-split", SEEDS, |seed| reseed::run_after_split(seed).records);
    print("split-after-reseed", SEEDS, |seed| reseed::run_split_after_reseed(seed, node()).records);
    print("split-of-a-replayed", SEEDS, |seed| reseed::run_split_of_a_replayed_range(seed, node()).records);
    print("unconfirmable", SEEDS, |seed| reseed::run_unconfirmable_reads(seed, correct()).records);
    print("unconfirmable-stalled", SEEDS, |seed| reseed::run_unconfirmable_reads_stalled(seed).records);
    print("far-behind-loss", SEEDS, |seed| far_behind::run(seed, far_behind::Order::LossFirst).records);
    print("far-behind-away", SEEDS, |seed| far_behind::run(seed, far_behind::Order::AwayFirst).records);
    print("install", SEEDS, |seed| install::run(seed, correct(), node()).records);
    print("joiner-reseed", SEEDS, |seed| install::run_joiner_reseed(seed).records);
    print("quorum", SEEDS, |seed| quorum::node_run(seed, correct(), node()).records);
    print("move", SEEDS, |seed| r#move::crash_stayer(seed, set()).records);
    print("move-receiver", SEEDS, |seed| r#move::restart_receiver(seed, set()).records);
}

#[test]
fn f_leases_and_left_out() {
    for (at, cluster) in [("1", Cluster::OneGroup), ("node", Cluster::Node)] {
        print(&format!("hand-over-{at}"), SEEDS, |seed| lease::hand_over(cluster, seed, correct()).checked.records);
        print(&format!("lease-restart-{at}"), SEEDS, |seed| lease::restart(cluster, seed, correct()).checked.records);
        print(&format!("lost-hand-over-{at}"), SEEDS, |seed| lease::lost_hand_over(cluster, seed, correct()).checked.records);
        print(&format!("late-voter-stood-{at}"), SEEDS, |seed| {
            lease::late_voter(cluster, seed, correct(), lease::Late::StoodStill).checked.records
        });
        print(&format!("late-voter-slow-{at}"), SEEDS, |seed| {
            lease::late_voter(cluster, seed, correct(), lease::Late::SlowWrite).checked.records
        });
        print(&format!("earlier-office-{at}"), SEEDS, |seed| lease::earlier_office(cluster, seed, correct()).checked.records);
        print(&format!("late-first-append-{at}"), SEEDS, |seed| {
            lease::late_first_append(cluster, seed, correct()).map_or_else(Vec::new, |report| report.checked.records)
        });
        print(&format!("unfinished-{at}"), SEEDS, |seed| left_out::unfinished(cluster, seed, correct()).records);
        print(&format!("handed-over-{at}"), SEEDS, |seed| left_out::handed_over(cluster, seed, correct()).records);
        for (how, removal) in [("applied", left_out::Removal::Applied), ("committed", left_out::Removal::Committed)] {
            print(&format!("started-again-{how}-{at}"), SEEDS, |seed| {
                left_out::started_again(cluster, seed, correct(), removal).records
            });
        }
    }
}

fn shapes(some: std::ops::Range<usize>) {
    for shape in &Shape::ALL[some] {
        print(shape.name(), SEEDS, |seed| collection::run(seed, *shape, set()).records);
    }
}

#[test]
fn h_held_success() {
    print("collection-held-success", SEEDS, |seed| collection::run(seed, Shape::HeldSuccess, set()).records);
}

#[test]
fn i_shapes_0() {
    shapes(0..15);
}

#[test]
fn j_shapes_1() {
    shapes(15..29);
}

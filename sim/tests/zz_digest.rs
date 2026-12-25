//! Temporary, never committed: every sweep's run under each set of the three rules of D-NNN.
//!
//! `D family seed hash hash ..`: the hash of each run's whole trace as found, twenty seeds a line.
//! `M family set seed index ms hits | as found | now`: a run that a set of rules moved, with the
//! first record that differs and the places where the rule acted. `S`: the sums.
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{EXTRA, HITS, Variants, WAITS};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::{
    cores, far_behind, install, lease, left_out, membership, r#move, quorum, raft, ranges, reseed,
    returning, shard, split, sweep,
};

const READ: u64 = 1 << 34;
const JOINT: u64 = 1 << 35;
const ROUND: u64 = 1 << 36;
/// The first set is the server as found. On the base's tree it is the only one.
const SETS: &[(&str, u64)] = &[
    ("as-found", READ | JOINT | ROUND),
    ("r1", JOINT | ROUND),
    ("r2", READ | ROUND),
    ("r3", READ | JOINT),
    ("all", 0),
];

fn set() -> RangeVariants {
    RangeVariants::correct()
}

fn node() -> NodeVariants {
    NodeVariants::correct()
}

#[derive(Default)]
struct Sums {
    runs: u64,
    moved: u64,
    /// Runs in which the rule acted, and those of them that did not move.
    acted: u64,
    acted_unmoved: u64,
    /// Runs that moved with the first record that differs, and no act of the rule in the run.
    moved_unacted: u64,
    waits: Vec<u64>,
    never: u64,
    /// From the acceptance of a change to its joint entry on the same leader, in microseconds.
    joint: Vec<u64>,
    /// From the acceptance to the configuration after it.
    done: Vec<u64>,
    changes: u64,
    kinds: BTreeMap<String, u64>,
}

fn percentiles(values: &mut Vec<u64>) -> String {
    values.sort_unstable();
    let at = |share: usize| values.get((values.len().max(1) - 1) * share / 1000).copied().unwrap_or(0);
    let sum: u64 = values.iter().sum();
    format!(
        "n {} mean {} p50 {} p90 {} p99 {} p999 {} max {}",
        values.len(),
        sum / values.len().max(1) as u64,
        at(500),
        at(900),
        at(990),
        at(999),
        at(1000)
    )
}

fn changes(records: &[TraceRecord], sums: &mut Sums) {
    for (i, record) in records.iter().enumerate() {
        let TraceEvent::RaftChangeAccepted { range, .. } = &record.event else { continue };
        sums.changes += 1;
        let Some(leader) = record.node else { continue };
        let mut joint = false;
        for later in &records[i + 1..] {
            if later.node != Some(leader) {
                continue;
            }
            match &later.event {
                TraceEvent::RaftConfig { range: of, joint: now, .. } if of == range => {
                    let took = later.at.duration_since(record.at).as_micros() as u64;
                    if *now && !joint {
                        joint = true;
                        sums.joint.push(took);
                    } else if !*now && joint {
                        sums.done.push(took);
                        break;
                    }
                }
                TraceEvent::RaftChangeAccepted { range: of, .. } if of == range => break,
                _ => {}
            }
        }
    }
}

fn kind(record: Option<&TraceRecord>) -> String {
    let text = record.map_or_else(|| "End".to_owned(), |r| format!("{:?}", r.event));
    text.split([' ', '{', '(']).next().unwrap_or("").to_owned()
}

fn cut(record: Option<&TraceRecord>) -> String {
    let mut text = format!("{record:?}");
    let mut end = text.len().min(420);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}

fn under<T>(bits: u64, run: impl FnOnce() -> T) -> (T, Vec<(u64, u64, u64)>, Vec<(u8, u64, u64)>) {
    EXTRA.set(bits);
    WAITS.take();
    HITS.take();
    let made = run();
    EXTRA.set(0);
    (made, WAITS.take(), HITS.take())
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all: Vec<Mutex<Sums>> = SETS.iter().map(|_| Mutex::new(Sums::default())).collect();
    let lines = sweep(count, |seed| {
        let mut found: Vec<TraceRecord> = Vec::new();
        let mut hash = 0;
        let mut moved = Vec::new();
        for (at, (name, bits)) in SETS.iter().enumerate() {
            let (records, waits, hits) = under(*bits, || run(seed));
            let mut sums = all[at].lock().unwrap();
            sums.runs += 1;
            changes(&records, &mut sums);
            for (_, _, waited) in waits {
                if waited == u64::MAX {
                    sums.never += 1;
                } else {
                    sums.waits.push(waited);
                }
            }
            if at == 0 {
                drop(sums);
                let mut whole = DefaultHasher::new();
                let mut text = String::new();
                for record in &records {
                    text.clear();
                    write!(text, "{record:?}").expect("a string takes it");
                    whole.write(text.as_bytes());
                }
                hash = whole.finish();
                found = records;
                continue;
            }
            sums.acted += u64::from(!hits.is_empty());
            let first = (0..records.len().max(found.len())).find(|i| records.get(*i) != found.get(*i));
            let Some(first) = first else {
                sums.acted_unmoved += u64::from(!hits.is_empty());
                continue;
            };
            sums.moved += 1;
            sums.moved_unacted += u64::from(hits.is_empty());
            let (old, new) = (found.get(first), records.get(first));
            *sums.kinds.entry(format!("{}>{}", kind(old), kind(new))).or_default() += 1;
            let nth = sums.moved;
            drop(sums);
            let when = new.or(old).map_or(0, |r| r.at.duration_since(ananke_env::Instant::ZERO).as_micros());
            let mut line = format!("M {family} {name} {seed} {first} {when}us {:?}", &hits[..hits.len().min(3)]);
            if nth <= 12 {
                write!(line, " | {} | {}", cut(old), cut(new)).expect("a string takes it");
            }
            moved.push(line);
        }
        (hash, moved)
    });
    for (i, some) in lines.chunks(20).enumerate() {
        let hashes: Vec<String> = some.iter().map(|(hash, _)| format!("{hash:016x}")).collect();
        println!("D {family} {} {}", i * 20, hashes.join(" "));
    }
    for (_, moved) in &lines {
        for line in moved {
            println!("{line}");
        }
    }
    for ((name, _), sums) in SETS.iter().zip(all) {
        let mut sums = sums.into_inner().unwrap();
        println!(
            "S {family} {name} runs {} moved {} acted {} acted_unmoved {} moved_unacted {} kinds {:?}",
            sums.runs, sums.moved, sums.acted, sums.acted_unmoved, sums.moved_unacted, sums.kinds
        );
        println!("S {family} {name} confirmed-read-waits-ticks {} marked {}", percentiles(&mut sums.waits), sums.never);
        println!("S {family} {name} change-to-joint-us {} of {}", percentiles(&mut sums.joint), sums.changes);
        println!("S {family} {name} change-to-new-us {}", percentiles(&mut sums.done));
    }
}

/// The same for what has no trace but a text.
fn texts(family: &str, count: u64, run: impl Fn(u64) -> String + Sync + Send) {
    let all: Vec<Mutex<Sums>> = SETS.iter().map(|_| Mutex::new(Sums::default())).collect();
    let lines = sweep(count, |seed| {
        let mut found = String::new();
        let mut hash = 0;
        let mut moved = Vec::new();
        for (at, (name, bits)) in SETS.iter().enumerate() {
            let (text, waits, hits) = under(*bits, || run(seed));
            let mut sums = all[at].lock().unwrap();
            sums.runs += 1;
            for (_, _, waited) in waits {
                if waited == u64::MAX {
                    sums.never += 1;
                } else {
                    sums.waits.push(waited);
                }
            }
            if at == 0 {
                let mut whole = DefaultHasher::new();
                whole.write(text.as_bytes());
                hash = whole.finish();
                found = text;
                continue;
            }
            sums.acted += u64::from(!hits.is_empty());
            if text == found {
                sums.acted_unmoved += u64::from(!hits.is_empty());
                continue;
            }
            sums.moved += 1;
            sums.moved_unacted += u64::from(hits.is_empty());
            if sums.moved <= 12 {
                let differs = found.lines().zip(text.lines()).find(|(a, b)| a != b);
                let line = format!("M {family} {name} {seed} {:?} | {differs:?}", &hits[..hits.len().min(3)]);
                moved.push(line.chars().take(700).collect());
            } else {
                moved.push(format!("M {family} {name} {seed}"));
            }
        }
        (hash, moved)
    });
    for (i, some) in lines.chunks(20).enumerate() {
        let hashes: Vec<String> = some.iter().map(|(hash, _): &(u64, Vec<String>)| format!("{hash:016x}")).collect();
        println!("D {family} {} {}", i * 20, hashes.join(" "));
    }
    for (_, moved) in &lines {
        for line in moved {
            println!("{line}");
        }
    }
    for ((name, _), sums) in SETS.iter().zip(all) {
        let mut sums = sums.into_inner().unwrap();
        println!(
            "S {family} {name} runs {} moved {} acted {} acted_unmoved {} moved_unacted {}",
            sums.runs, sums.moved, sums.acted, sums.acted_unmoved, sums.moved_unacted
        );
        println!("S {family} {name} confirmed-read-waits-ticks {} marked {}", percentiles(&mut sums.waits), sums.never);
    }
}

const SEEDS: u64 = 1000;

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
fn e1_reseeds() {
    print("reseed", SEEDS, |seed| reseed::run(seed, correct(), node()).records);
    print("restarted-again", SEEDS, |seed| reseed::run_restarted_again(seed, correct(), node()).records);
    print("after-split", SEEDS, |seed| reseed::run_after_split(seed).records);
    print("split-after-reseed", SEEDS, |seed| reseed::run_split_after_reseed(seed, node()).records);
}

#[test]
fn e2_more() {
    print("split-of-a-replayed", SEEDS, |seed| reseed::run_split_of_a_replayed_range(seed, node()).records);
    print("unconfirmable", SEEDS, |seed| reseed::run_unconfirmable_reads(seed, correct()).records);
    print("unconfirmable-stalled", SEEDS, |seed| reseed::run_unconfirmable_reads_stalled(seed).records);
    print("far-behind-loss", SEEDS, |seed| far_behind::run(seed, far_behind::Order::LossFirst).records);
    print("far-behind-away", SEEDS, |seed| far_behind::run(seed, far_behind::Order::AwayFirst).records);
}

#[test]
fn e3_installs() {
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

#[test]
fn g_cores() {
    texts("left-out-worlds", SEEDS, |seed| format!("{:#?}", left_out::worlds(seed, correct())));
    texts("walks", SEEDS, |seed| {
        let walks: Vec<_> = (seed * 10..(seed + 1) * 10).map(|walk| returning::walk(walk, returning::Rules::CORRECT)).collect();
        format!("{walks:#?}")
    });
    texts("walks-still", SEEDS, |seed| {
        let walks: Vec<_> = (seed * 10..(seed + 1) * 10)
            .map(|walk| returning::walk_with_leaders_that_stand_still(walk, returning::Rules::CORRECT))
            .collect();
        format!("{walks:#?}")
    });
    for world in cores::schedules::WORLDS {
        texts(&format!("cores-{}", world.name.replace(' ', "-")), SEEDS, |seed| {
            let mut text = String::new();
            for number in seed * 300..seed * 300 + 20 {
                let told = cores::schedules::replay(world, correct(), number);
                text.push_str(told.rsplit_once('\n').map_or("", |(told, _verdict)| told));
                text.push('\n');
            }
            text
        });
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

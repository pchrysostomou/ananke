//! Review only, never merged: main's fold of check 8 beside the branch's on the same traces,
//! on the correct sweeps and with node 1's right halves dropped at its restarts.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::core::Variant;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants, rev_main};
use ananke_sim::{raft, ranges, seeds, shard};

/// The right halves of a split that a voter of it was given and then did not restate, read
/// off the records alone and apart from the folds: (node, range, record).
fn lost(records: &[TraceRecord]) -> Vec<(u64, u64, usize)> {
    let mut voters: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut has: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut lost = Vec::new();
    for (i, record) in records.iter().enumerate() {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else { continue };
        let has = has.entry(node).or_default();
        match &record.event {
            TraceEvent::RangeCreated { range, cause, voters: of, .. } => {
                has.insert(*range);
                if *cause == RangeCause::Split {
                    voters.entry(*range).or_default().extend(of.iter().copied());
                }
            }
            TraceEvent::RangeDescriptor { range, .. } => {
                has.insert(*range);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                has.remove(range);
            }
            TraceEvent::RaftRefused { .. } => has.clear(),
            TraceEvent::RangesRestated { ranges, .. } => {
                for range in has.iter().filter(|range| !ranges.contains(range)) {
                    lost.push((node, *range, i));
                }
                *has = ranges.iter().copied().collect();
            }
            _ => {}
        }
    }
    lost.retain(|(node, range, _)| voters.get(range).is_some_and(|of| of.contains(node)));
    lost
}

#[derive(Default)]
struct Row {
    seed: u64,
    records: usize,
    crashes: usize,
    lost: Vec<(u64, u64, usize)>,
    /// Where each fold's right half's clause first fires, and its words.
    new: Option<(usize, String)>,
    main: Option<(usize, String)>,
    waits: usize,
    ended: BTreeMap<String, usize>,
    excused: usize,
    excused_without: usize,
    cut: usize,
    differs: Vec<String>,
}

fn both(seed: u64, records: &[TraceRecord]) -> Row {
    let mut new = invariants::OneOwnerPerKey::default();
    let mut main = rev_main::OneOwnerPerKey::default();
    let mut row = Row { seed, records: records.len(), lost: lost(records), ..Row::default() };
    for (i, record) in records.iter().enumerate() {
        row.crashes += usize::from(matches!(record.event, TraceEvent::NodeCrashed { .. }));
        new.push(record);
        main.push(record);
        if row.new.is_none() {
            row.new = new.right_half_verdict().err().map(|why| (i, why));
        }
        if row.main.is_none() {
            row.main = main.right_half_verdict().err().map(|why| (i, why));
        }
    }
    for wait in new.installed_voters() {
        let how = wait.ended.map_or("Open".to_owned(), |(_, how)| format!("{how:?}"));
        *row.ended.entry(how).or_default() += 1;
    }
    row.waits = new.installed_voters().len();
    row.excused = new.excused().len();
    row.excused_without = new.excused().iter().filter(|excused| !excused.held).count();
    row.cut = new.crash_cut_installs();
    for (what, a, b) in [
        ("waits", format!("{:?}", new.installed_voters()), format!("{:?}", main.installed_voters())),
        ("excused", format!("{:?}", new.excused()), format!("{:?}", main.excused())),
        ("installs cut", new.crash_cut_installs().to_string(), main.crash_cut_installs().to_string()),
        ("overlap", format!("{:?}", new.overlap_verdict()), format!("{:?}", main.overlap_verdict())),
        ("install clause", format!("{:?}", new.install_verdict()), format!("{:?}", main.install_verdict())),
        (
            "created twice",
            format!("{:?}", new.created_twice_verdict()),
            format!("{:?}", main.created_twice_verdict()),
        ),
    ] {
        if a != b {
            row.differs.push(format!("seed {seed}, {what}: the new {a}, main {b}"));
        }
    }
    row
}

fn told(name: &str, all: &[Row]) {
    let sum = |f: &dyn Fn(&Row) -> usize| all.iter().map(f).sum::<usize>();
    let mut ended: BTreeMap<&str, usize> = BTreeMap::new();
    for (how, n) in all.iter().flat_map(|row| &row.ended) {
        *ended.entry(how).or_default() += n;
    }
    println!(
        "rev3 {name}: {} seeds, {} records, {} crashes; {} waits {ended:?}; {} excused, {} of \
         them without the right half; {} installs cut",
        all.len(),
        sum(&|r| r.records),
        sum(&|r| r.crashes),
        sum(&|r| r.waits),
        sum(&|r| r.excused),
        sum(&|r| r.excused_without),
        sum(&|r| r.cut),
    );
    let of = |f: &dyn Fn(&Row) -> bool| all.iter().filter(|r| f(r)).count();
    println!(
        "rev3 {name}: a right half lost on {} seeds; the new fires on {}, main on {}; the new \
         alone on {}, main alone on {}; at the same record with the same words on {}; the new \
         later than main on {}; lost and the new silent on {}, lost and main silent on {}; the \
         new fires with no loss shown on {}, main on {}",
        of(&|r| !r.lost.is_empty()),
        of(&|r| r.new.is_some()),
        of(&|r| r.main.is_some()),
        of(&|r| r.new.is_some() && r.main.is_none()),
        of(&|r| r.new.is_none() && r.main.is_some()),
        of(&|r| r.new.is_some() && r.new == r.main),
        of(&|r| matches!((&r.new, &r.main), (Some((a, _)), Some((b, _))) if a > b)),
        of(&|r| !r.lost.is_empty() && r.new.is_none()),
        of(&|r| !r.lost.is_empty() && r.main.is_none()),
        of(&|r| r.lost.is_empty() && r.new.is_some()),
        of(&|r| r.lost.is_empty() && r.main.is_some()),
    );
    let parts: Vec<&Row> = all.iter().filter(|r| r.new != r.main).collect();
    for row in parts.iter().take(6) {
        println!("rev3 {name}: seed {}: the new {:?}, main {:?}, lost {:?}", row.seed, row.new, row.main, row.lost);
    }
    let silent = all.iter().filter(|r| !r.lost.is_empty() && r.new.is_none());
    for row in silent.take(6) {
        println!("rev3 {name}: seed {}: lost {:?} and the new silent", row.seed, row.lost);
    }
    let differs: Vec<&String> = all.iter().flat_map(|r| &r.differs).collect();
    println!("rev3 {name}: {} other differences from main's fold", differs.len());
    for words in differs.iter().take(6) {
        println!("rev3 {name}: {}", words.chars().take(900).collect::<String>());
    }
}

/// On the correct system: nothing lost, no clause fires, and every wait and excuse is main's.
fn correct(name: &str, all: Vec<Row>) {
    told(name, &all);
    for row in &all {
        assert!(row.lost.is_empty() && row.new.is_none() && row.main.is_none(), "seed {}", row.seed);
        assert!(row.differs.is_empty(), "seed {}: {:?}", row.seed, row.differs);
    }
}

/// With the right halves dropped: the new fold fires wherever main's does and wherever one of
/// a known split is lost, and no later than main's.
fn dropping(name: &str, all: Vec<Row>) {
    told(name, &all);
    assert!(all.iter().any(|row| row.new.is_some()), "nothing caught");
    for row in &all {
        if let Some((at, why)) = &row.main {
            let new = row.new.as_ref().map(|(at, _)| *at);
            assert!(new.is_some_and(|new| new <= *at), "seed {}: main at {at}: {why}", row.seed);
        }
        assert!(row.lost.is_empty() || row.new.is_some(), "seed {}: {:?}", row.seed, row.lost);
    }
}

fn node(seed: u64, taken: &[RangeVariant]) -> Vec<TraceRecord> {
    let taken = RangeVariants::of(taken);
    raft::run_on_the_node(seed, Variant::Correct, NodeVariants::correct(), taken).records
}

const DROPS: [RangeVariant; 1] = [RangeVariant::RestartDropsRightHalves];

#[test]
fn rev3_sharded_sweep() {
    correct("sharded", ananke_sim::sweep(seeds(), |seed| both(seed, shard::run(seed).records())));
}

#[test]
fn rev3_node_sweep() {
    correct("node", ananke_sim::sweep(seeds(), |seed| both(seed, &node(seed, &[]))));
}

#[test]
fn rev3_ranges_sweep() {
    let all = ananke_sim::sweep(seeds(), |seed| {
        let run = ranges::run(seed, Variant::Correct, NodeVariants::correct());
        both(seed, &run.checked.records)
    });
    correct("ranges", all);
}

#[test]
fn rev3_node_sweep_dropping_right_halves() {
    dropping("node, dropping", ananke_sim::sweep(seeds(), |seed| both(seed, &node(seed, &DROPS))));
}

#[test]
fn rev3_sharded_sweep_dropping_right_halves() {
    let all = ananke_sim::sweep(seeds(), |seed| {
        let taken = RangeVariants::of(&DROPS);
        let run = shard::run_to_the_end(seed, Variant::Correct, NodeVariants::correct(), taken);
        both(seed, run.records())
    });
    dropping("sharded, dropping", all);
}

//! Comparison only, never merged: main's fold of check 8 beside the new one on sweeps' traces.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use ananke_env::sim::TraceRecord;
use ananke_env::Instant;
use ananke_raft::core::Variant;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants, rev_main};
use ananke_sim::{ranges, raft, seeds, shard};

#[derive(Default)]
struct Row {
    records: usize,
    fires: bool,
    waits: usize,
    excused: usize,
    cut: usize,
    differs: Vec<String>,
}

fn compare(seed: u64, records: &[TraceRecord]) -> Row {
    let mut new = invariants::OneOwnerPerKey::default();
    let mut main = rev_main::OneOwnerPerKey::default();
    let mut differs = Vec::new();
    for (i, record) in records.iter().enumerate() {
        new.push(record);
        main.push(record);
        let (a, b) = (new.verdict(), main.verdict());
        if a != b && differs.is_empty() {
            differs.push(format!("seed {seed}, record {i}: the new says {a:?}, main {b:?}"));
        }
    }
    for (what, a, b) in [
        ("waits", format!("{:?}", new.installed_voters()), format!("{:?}", main.installed_voters())),
        ("excused", format!("{:?}", new.excused()), format!("{:?}", main.excused())),
        (
            "installs a crash cut",
            new.crash_cut_installs().to_string(),
            main.crash_cut_installs().to_string(),
        ),
    ] {
        if a != b {
            differs.push(format!("seed {seed}, {what}: the new {a}, main {b}"));
        }
    }
    Row {
        records: records.len(),
        fires: new.right_half_verdict().is_err(),
        waits: new.installed_voters().len(),
        excused: new.excused().len(),
        cut: new.crash_cut_installs(),
        differs,
    }
}

fn compared(name: &str, all: Vec<Row>) {
    let sum = |f: &dyn Fn(&Row) -> usize| all.iter().map(f).sum::<usize>();
    println!(
        "named {name}: {} seeds, {} records; the right half's clause fires on {}; {} installed \
         voters, {} starts excused, {} installs a crash cut",
        all.len(),
        sum(&|r| r.records),
        sum(&|r| usize::from(r.fires)),
        sum(&|r| r.waits),
        sum(&|r| r.excused),
        sum(&|r| r.cut),
    );
    let differs: Vec<&String> = all.iter().flat_map(|r| &r.differs).collect();
    println!("named {name}: {} differences from main's fold {differs:#?}", differs.len());
    assert!(differs.is_empty(), "{name}: {} differences", differs.len());
}

/// The seeds the review names, on which the reviewed head opened a wait that main does not.
const NAMED: [u64; 17] = [
    176, 195, 320, 430, 749, 774, 2367, 3000, 3355, 3462, 3496, 3942, 4661, 8366, 9232, 9469, 9580,
];

#[test]
fn named_seeds_of_the_sharded_sweep() {
    let all = ananke_sim::sweep(NAMED.len() as u64, |n| {
        let seed = NAMED[n as usize];
        let run = shard::run(seed);
        let row = compare(seed, run.records());
        let ended = run.records().last().map_or(Instant::from_nanos(0), |record| record.at);
        let mut new = invariants::OneOwnerPerKey::default();
        for record in run.records() {
            new.push(record);
        }
        let late = raft::right_half_late(new.installed_voters(), ended, raft::RIGHT_HALF_ARRIVAL);
        println!("named seed {seed}: {} waits, late {late:?}", row.waits);
        row
    });
    compared("seeds", all);
}

#[test]
fn compare_the_sharded_sweep() {
    let all = ananke_sim::sweep(seeds(), |seed| compare(seed, shard::run(seed).records()));
    compared("sharded sweep", all);
}

fn node(seed: u64, taken: &[RangeVariant]) -> Vec<TraceRecord> {
    let taken = RangeVariants::of(taken);
    raft::run_on_the_node(seed, Variant::Correct, NodeVariants::correct(), taken).records
}

#[test]
fn compare_the_node_sweep() {
    let all = ananke_sim::sweep(seeds(), |seed| compare(seed, &node(seed, &[])));
    compared("node sweep", all);
}

#[test]
fn compare_the_ranges_sweep() {
    let all = ananke_sim::sweep(seeds(), |seed| {
        let run = ranges::run(seed, Variant::Correct, NodeVariants::correct());
        compare(seed, &run.checked.records)
    });
    compared("ranges sweep", all);
}

/// Who the majority rule counts as able on the three right halves the two pins hold.
#[test]
fn who_the_rule_counts_on_the_pinned_right_halves() {
    let of = |name: &str, report: &shard::Report, wanted: &[u64]| {
        let live = report.checked.ranges_with_a_majority_up();
        let impaired = report.checked.impaired_voters();
        let halves = report.right_halves();
        for range in wanted {
            println!(
                "pins {name}, range {range}: live {}, impaired {:?}, dead ends {:?}, {:?}",
                live.contains(range), impaired[range], report.checked.dead_ends(), halves[range]
            );
        }
    };
    let report = shard::run_with(
        2272,
        shard::Schedule::plain(2272),
        ananke_raft::core::Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    of("seed 2272", &report, &[36, 37]);
    of("seed 1137", &shard::run(1137), &[51]);
}

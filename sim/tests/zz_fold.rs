// Comparison only, never merged: main's check 8 beside the branch's on the sweeps' traces.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variant;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants, rev_main};
use ananke_sim::{raft, seeds, shard};

#[derive(Default)]
struct Row {
    records: usize,
    fires: bool,
    waits: usize,
    excused: (usize, usize),
    cut: usize,
    starts: usize,
    short: Vec<String>,
    differs: Vec<String>,
}

fn compare(seed: u64, records: &[TraceRecord]) -> Row {
    let mut new = invariants::OneOwnerPerKey::default();
    let mut old = rev_main::OneOwnerPerKey::default();
    let mut differs = Vec::new();
    for (i, record) in records.iter().enumerate() {
        new.push(record);
        old.push(record);
        let (a, b) = (new.verdict(), old.verdict());
        if a != b && differs.is_empty() {
            differs.push(format!("seed {seed}, record {i}: the new says {a:?}, main {b:?}"));
        }
    }
    for (what, a, b) in [
        (
            "waits",
            format!("{:?}", new.installed_voters()),
            format!("{:?}", old.installed_voters()),
        ),
        (
            "excused",
            format!("{:?}", new.excused()),
            format!("{:?}", old.excused()),
        ),
        (
            "installs a crash cut",
            new.crash_cut_installs().to_string(),
            old.crash_cut_installs().to_string(),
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
        excused: (new.excused().len(), old.excused().len()),
        cut: new.crash_cut_installs(),
        starts: new.cmp_starts.0,
        short: new
            .cmp_starts
            .1
            .iter()
            .map(|(node, lost)| format!("seed {seed}: node {node} without {lost:?}"))
            .collect(),
        differs,
    }
}

fn swept(name: &str, of: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let count = seeds();
    let all = ananke_sim::sweep(count, |seed| compare(seed, &of(seed)));
    let sum = |f: &dyn Fn(&Row) -> usize| all.iter().map(f).sum::<usize>();
    println!(
        "cmp {name}: {count} seeds, {} records; the right half's clause fires on {} seeds; {} \
         installed voters, {} starts excused and {} by main, {} installs a crash cut",
        sum(&|r| r.records),
        sum(&|r| usize::from(r.fires)),
        sum(&|r| r.waits),
        sum(&|r| r.excused.0),
        sum(&|r| r.excused.1),
        sum(&|r| r.cut),
    );
    let short: Vec<&String> = all.iter().flat_map(|r| &r.short).collect();
    println!(
        "cmp {name}: {} starts, {} that did not state a replica their node had: {:?}",
        sum(&|r| r.starts),
        short.len(),
        short.iter().take(20).collect::<Vec<_>>()
    );
    let differs: Vec<&String> = all.iter().flat_map(|r| &r.differs).collect();
    println!("cmp {name}: {} differences {differs:#?}", differs.len());
    assert!(differs.is_empty(), "{name}: {} differences", differs.len());
}

fn node(seed: u64, taken: &[RangeVariant]) -> Vec<TraceRecord> {
    raft::run_on_the_node(
        seed,
        Variant::Correct,
        NodeVariants::correct(),
        RangeVariants::of(taken),
    )
    .records
}

#[test]
fn cmp_the_node_sweep() {
    swept("node", |seed| node(seed, &[]));
}

#[test]
fn cmp_the_node_sweep_whose_restart_drops_right_halves() {
    swept("node, right halves dropped", |seed| {
        node(seed, &[RangeVariant::RestartDropsRightHalves])
    });
}

#[test]
fn cmp_the_sharded_sweep() {
    swept("shard", |seed| shard::run(seed).records().to_vec());
}

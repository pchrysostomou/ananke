//! Temporary, never committed: what check 24 says of an install that leaves keys of the span it
//! was to replace, by what its read-back covers.
use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::invariants::{Fold, folded};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, shard, split, sweep};

fn tell(family: &'static str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| {
        let records = run(seed);
        let (mut older, mut newer, mut parts) = (0, 0, 0);
        for record in &records {
            if let TraceEvent::RaftSnapshotLeft { older: o, newer: n, .. } = &record.event {
                parts += 1;
                older += o.len();
                newer += n.len();
            }
        }
        println!("LEFT {family} {seed} {parts} {older} {newer}");
        let checker = folded(&records);
        (
            checker.verdict_of(Fold::InstalledState).err(),
            checker.verdict().err(),
        )
    });
    let of: Vec<(usize, &String)> = all
        .iter()
        .enumerate()
        .filter_map(|(seed, (state, _))| state.as_ref().map(|why| (seed, why)))
        .collect();
    let others: Vec<(usize, &String)> = all
        .iter()
        .enumerate()
        .filter_map(|(seed, (_, other))| other.as_ref().map(|why| (seed, why)))
        .collect();
    println!(
        "C24 {family}: of {count} seeds check 24 names {}, first {:?}; every other check names {}, first {:?}",
        of.len(),
        of.first(),
        others.len(),
        others.first()
    );
}

#[test]
fn c24_node() {
    tell("node", 500, |seed| {
        raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), RangeVariants::correct())
            .records
    });
}

#[test]
fn c24_split() {
    tell("split", 500, |seed| split::run(seed, RangeVariants::correct()).records);
}

#[test]
fn c24_shard() {
    tell("shard", 500, |seed| shard::run(seed).records().to_vec());
}

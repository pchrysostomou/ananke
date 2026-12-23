//! Trial only, never merged: how D-180's runs' transfers end with the rules of #349 and #353.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_shard::variant::NodeVariants;
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::{seeds, sweep};

include!("support/left_fold.rs");

fn runs_of(
    name: &str,
    run: impl Fn(u64) -> Result<Vec<TraceRecord>, String> + Sync + Send,
) -> Vec<Told> {
    let runs = sweep(seeds(), |seed| run(seed).map(|records| told(&records)));
    let failed: Vec<&String> = runs.iter().filter_map(|run| run.as_ref().err()).collect();
    println!("told {name}: {} runs were not built", failed.len());
    for why in failed.iter().take(5) {
        println!("told {name}: {why}");
    }
    let told: Vec<Told> = runs.into_iter().flatten().collect();
    tell(name, &told);
    told
}

#[test]
fn left_transfers() {
    let mut all = runs_of("a cut", |seed| {
        placeholder::cut(seed, Arm::Correct).map(|run| run.records)
    });
    all.extend(runs_of("a lost voter", |seed| {
        placeholder::lost_voter(seed, NodeVariants::correct()).map(|run| run.records)
    }));
    all.extend(runs_of("three streams", |seed| {
        placeholder::three_streams(seed, NodeVariants::correct()).map(|run| run.records)
    }));
    tell("the three of D-180", &all);
}

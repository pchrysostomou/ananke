// Review only, never merged: main's majority rule beside the branch's over the correct
// sweeps, each log's end against what its leaders state, and the timer check on the one
// scenario that changes voters.

use std::collections::BTreeSet;

use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft;
use ananke_sim::{ranges, seeds, shard};

#[derive(Default, Debug)]
struct Tally {
    ranges: usize,
    old_live: usize,
    new_live: usize,
    impaired: usize,
    not_live: usize,
    leaders: usize,
    differs: Vec<String>,
}

fn compare(seed: u64, report: &raft::Report) -> Tally {
    let (old_live, old_impaired) = report.rev_old();
    let new_live = report.ranges_with_a_majority_up();
    let new_impaired = report.impaired_voters();
    let mut tally = Tally {
        ranges: new_impaired.len(),
        old_live: old_live.len(),
        new_live: new_live.len(),
        impaired: new_impaired.values().map(BTreeSet::len).sum(),
        not_live: new_impaired.len() - new_live.len(),
        ..Tally::default()
    };
    if old_live != new_live || old_impaired != new_impaired {
        tally.differs.push(format!(
            "seed {seed}: live {old_live:?} against {new_live:?}, impaired {old_impaired:?} \
             against {new_impaired:?}"
        ));
    }
    tally
}

fn swept(name: &str, of: impl Fn(u64) -> raft::Report + Sync + Send) {
    let count = seeds();
    let all = ananke_sim::sweep(count, |seed| compare(seed, &of(seed)));
    let sum = |f: &dyn Fn(&Tally) -> usize| all.iter().map(f).sum::<usize>();
    println!(
        "rev {name}: {count} seeds, {} ranges, {} impaired voters, {} ranges not live, \
         live by the old rule {} and by the new {}",
        sum(&|t| t.ranges),
        sum(&|t| t.impaired),
        sum(&|t| t.not_live),
        sum(&|t| t.old_live),
        sum(&|t| t.new_live),
    );
    let differs: Vec<&String> = all.iter().flat_map(|t| &t.differs).collect();
    assert!(differs.is_empty(), "{name}: {differs:#?}");
}

#[test]
fn rev_old_and_new_rule_agree_on_the_raft_sweep() {
    swept("raft", |seed| raft::run(seed, Variant::Correct));
}

#[test]
fn rev_old_and_new_rule_agree_on_the_ranges_sweep() {
    swept("ranges", |seed| {
        ranges::run(seed, Variant::Correct, NodeVariants::correct()).checked
    });
}

#[test]
fn rev_old_and_new_rule_agree_on_the_node_sweep() {
    swept("node", |seed| {
        raft::run_on_the_node(
            seed,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
    });
}

#[test]
fn rev_old_and_new_rule_agree_on_the_sharded_sweep() {
    swept("shard", |seed| shard::run(seed).checked);
}


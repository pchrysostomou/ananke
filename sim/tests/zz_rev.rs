// Review only, never merged: main's majority rule beside the branch's over the correct
// sweeps, each log's end against what its leaders state, and the timer check on the one
// scenario that changes voters.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster, TimerResets};
use ananke_sim::{membership, ranges, seeds, shard};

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

/// The one scenario that changes voters: five servers, {1, 2, 3} to all five and back.
#[test]
fn rev_the_timer_check_on_the_membership_scenario() {
    for cluster in [Cluster::OneGroup, Cluster::Node] {
        let count = seeds();
        let all = ananke_sim::sweep(count, |seed| {
            let run = membership::run_on(cluster, seed, Variant::Correct);
            let ended = run.records.last().expect("records").at;
            let mut report = raft::Report::over_a_run(raft::Run {
                seed,
                variants: run.variants,
                policy: run.policy,
                header: run.run,
                records: run.records,
                last_heal: run.last_heal,
                ended,
                isolations: Vec::new(),
                history: run.history,
                clients: run.clients,
                ranges: cluster.ranges(),
                key_range: cluster.key_range(),
                stopped: run.stopped,
            });
            report.schedule.drifts = run.schedule.drifts;
            report.schedule.skews = run.schedule.skews;
            let uniform = report.uniform();
            let gaps = if uniform {
                report.timer_gaps(TimerResets::ALL)
            } else {
                Vec::new()
            };
            let skips = report.timer_skips();
            // Every leader states where its log ended when it was elected.
            let ranges: BTreeSet<u64> = report.ranges();
            let leaders: Vec<(usize, u64, u64, u64)> = report
                .records
                .iter()
                .enumerate()
                .filter_map(|(i, record)| match &record.event {
                    TraceEvent::RaftLeader {
                        server,
                        range,
                        last_index,
                        ..
                    } => Some((i, *server, *range, *last_index)),
                    _ => None,
                })
                .collect();
            let all_records = std::mem::take(&mut report.records);
            let mut wrong = Vec::new();
            for &(i, server, range, last_index) in &leaders {
                report.records = all_records[..=i].to_vec();
                let end = report
                    .rev_log_ends(&ranges)
                    .get(&(range, server))
                    .map_or(0, |end| end.1);
                if end != last_index {
                    wrong.push(format!(
                        "seed {seed}: server {server} of range {range} led from {last_index}, \
                         the fold says {end}"
                    ));
                }
            }
            report.records = all_records;
            let mut live = BTreeMap::new();
            live.insert("new", report.ranges_with_a_majority_up());
            live.insert("old", report.rev_old().0);
            (
                uniform,
                gaps.len(),
                format!("{:?}", gaps.first()),
                skips.non_voters.len(),
                skips.removed.len(),
                leaders.len(),
                wrong,
                live,
                ranges.len(),
            )
        });
        println!(
            "rev membership {cluster:?}: {count} seeds, {} uniform, {} timer gaps on {} seeds, \
             {} replicas skipped as non-voters and {} as removed, {} leaders, {} wrong log ends, \
             live ranges new {} old {} of {}",
            all.iter().filter(|s| s.0).count(),
            all.iter().map(|s| s.1).sum::<usize>(),
            all.iter().filter(|s| s.1 > 0).count(),
            all.iter().map(|s| s.3).sum::<usize>(),
            all.iter().map(|s| s.4).sum::<usize>(),
            all.iter().map(|s| s.5).sum::<usize>(),
            all.iter().map(|s| s.6.len()).sum::<usize>(),
            all.iter().map(|s| s.7["new"].len()).sum::<usize>(),
            all.iter().map(|s| s.7["old"].len()).sum::<usize>(),
            all.iter().map(|s| s.8).sum::<usize>(),
        );
        for (seed, s) in all.iter().enumerate().filter(|(_, s)| s.1 > 0).take(5) {
            println!("rev membership {cluster:?}: seed {seed}: {}", s.2);
        }
        let wrong: Vec<&String> = all.iter().flat_map(|s| &s.6).collect();
        assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(10)]);
    }
}

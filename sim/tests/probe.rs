//! A verifier's probe: what D-216's checks have to judge in the sweeps that print nothing of it,
//! whether an install draws an incarnation, and which node the receiver's restart moves X off.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::invariants::{self, Judged};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::run_on_the_node;
use ananke_sim::split::{self, ClientCase, ClientNet};
use ananke_sim::{r#move, quorum, reseed, seeds, sweep};

fn judged(name: &str, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let mut sum = Judged::default();
    for one in sweep(seeds(), |seed| invariants::judged(&run(seed))) {
        sum += one;
    }
    println!("PROBE judged, {name}, {} seeds: {sum}", seeds());
}

#[test]
fn probe_what_the_silent_sweeps_judge() {
    let node = NodeVariants::correct();
    let correct = (RangeVariants::correct(), node);
    judged("the sharded quorum scenario", |seed| {
        quorum::node_run(seed, Variants::default(), node).records
    });
    judged("the re-seed after a split", |seed| {
        reseed::run_after_split(seed).records
    });
    judged("the split after a re-seed", |seed| {
        reseed::run_split_after_reseed(seed, node).records
    });
    judged("cut off from the first start", |seed| {
        split::run_cut_from_the_start(seed).records
    });
    judged("the late copy", |seed| {
        split::run_late_copy(seed, RangeVariants::correct()).records
    });
    judged("the client after a split, lossless", |seed| {
        split::run_unheld_client(seed, correct, ClientCase::AfterSplit, ClientNet::Lossless).records
    });
    judged("the client after a split, lossy", |seed| {
        split::run_unheld_client(seed, correct, ClientCase::AfterSplit, ClientNet::Lossy).records
    });
}

/// Of the installs outside a start: how many left the replica at the incarnation that it had
/// stated before, how many at another one, and how many had none stated since the node's last
/// refusal.
fn drawn(records: &[TraceRecord]) -> [usize; 3] {
    let mut stated: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut starting: BTreeSet<u64> = BTreeSet::new();
    let mut installed: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut counts = [0; 3];
    for record in records {
        match &record.event {
            TraceEvent::NodeCrashed { node } => {
                let node = u64::from(node.get());
                starting.insert(node);
                installed.retain(|(on, _)| *on != node);
            }
            TraceEvent::RangesRestated { .. } => {
                if let Some(node) = record.node {
                    starting.remove(&u64::from(node.get()));
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                let server = *server;
                stated.retain(|(on, _), _| *on != server);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } if !starting.contains(server) => {
                installed.insert((*server, *range));
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                incarnation,
                ..
            } => {
                let replica = (*server, *range);
                let before = stated.insert(replica, *incarnation);
                if installed.remove(&replica) {
                    counts[match before {
                        Some(before) if before == *incarnation => 0,
                        Some(_) => 1,
                        None => 2,
                    }] += 1;
                }
            }
            _ => {}
        }
    }
    counts
}

#[test]
fn probe_the_incarnation_of_an_install() {
    let sum = |name: &str, all: Vec<[usize; 3]>| {
        let [kept, drawn, first] = all.iter().fold([0; 3], |sum, one| {
            [sum[0] + one[0], sum[1] + one[1], sum[2] + one[2]]
        });
        println!(
            "PROBE incarnation, {name}, {} seeds: an install left {kept} replicas at the \
             incarnation they had stated before it, {drawn} at another one, and {first} had \
             stated none",
            seeds()
        );
    };
    let node = NodeVariants::correct();
    let range = RangeVariants::correct();
    let runs = sweep(seeds(), |seed| {
        drawn(&run_on_the_node(seed, Variants::default(), node, range).records)
    });
    sum("the node sweep", runs);
    let runs = sweep(seeds(), |seed| {
        drawn(&r#move::restart_receiver(seed, range).records)
    });
    sum("the receiver's restart", runs);
}

#[test]
fn probe_the_nodes_of_the_receivers_restart() {
    let sets: BTreeSet<(Vec<u64>, Vec<u64>)> = sweep(seeds(), |seed| {
        let run = r#move::restart_receiver(seed, RangeVariants::correct());
        let plain: Vec<Vec<u64>> = run
            .records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftConfig {
                    range: 2,
                    old,
                    joint: false,
                    ..
                } => Some(old.clone()),
                _ => None,
            })
            .collect();
        (
            plain.first().cloned().unwrap_or_default(),
            plain.last().cloned().unwrap_or_default(),
        )
    })
    .into_iter()
    .collect();
    println!(
        "PROBE the receiver's restart, {} seeds: range 2's first and last voters: {sets:?}",
        seeds()
    );
}

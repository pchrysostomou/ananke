//! Trial only, never merged: the membership scenario on the seeds after the sweep's thousand,
//! which hold seed 1973, and how many elections there a server won that its own configuration
//! left out (#349).

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variant;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, seeds, sweep};

/// Elections won by a server outside its own configuration in force, and the pre-votes that
/// such servers asked for.
fn outside(records: &[TraceRecord]) -> (usize, usize) {
    let mut voters: BTreeMap<(u64, u64), BTreeSet<u64>> = BTreeMap::new();
    let (mut won, mut asked) = (0, 0);
    for record in records {
        match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                ..
            } => {
                voters.insert((*range, *server), old.iter().chain(new).copied().collect());
            }
            TraceEvent::RaftLeader { server, range, .. } => {
                let of = voters.get(&(*range, *server));
                won += usize::from(of.is_some_and(|set| !set.contains(server)));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role == "pre-candidate" => {
                let of = voters.get(&(*range, *server));
                asked += usize::from(of.is_some_and(|set| !set.contains(server)));
            }
            _ => {}
        }
    }
    (won, asked)
}

fn more(name: &str, cluster: Cluster, first: u64) {
    let runs = sweep(seeds(), |nth| {
        let seed = first + nth;
        let report = membership::run_on(cluster, seed, Variant::Correct);
        (seed, report.check().err(), outside(&report.records))
    });
    let failed: Vec<_> = runs.iter().filter(|run| run.1.is_some()).collect();
    println!(
        "more {name}, seeds {first} to {}: {} fail; elections won by a server outside its \
         configuration {} in {} runs, candidacies such servers began {}",
        first + seeds(),
        failed.len(),
        runs.iter().map(|run| run.2.0).sum::<usize>(),
        runs.iter().filter(|run| run.2.0 > 0).count(),
        runs.iter().map(|run| run.2.1).sum::<usize>(),
    );
    for (seed, why, _) in failed.iter().take(5) {
        println!("more {name}: seed {seed}: {why:?}");
    }
    if let Some((_, why, of)) = runs.iter().find(|run| run.0 == 1973) {
        println!("more {name}: seed 1973: check {why:?}, outside {of:?}");
    }
    assert!(failed.is_empty());
}

#[test]
fn left_more_on_the_node() {
    more("membership, the node", Cluster::Node, 1_000);
}

#[test]
fn left_more_one_group() {
    more("membership, one group", Cluster::OneGroup, 1_000);
}

/// The stretch of 7.5 s without a leader that the leader-only form of #353 showed on seed 655
/// of the one-group scenario, event by event: whether two voters that are up and connected
/// can fail to elect for so long, and why.
#[test]
fn left_show() {
    let (from, to) = (7_400, 14_100);
    let report = raft::run(655, Variant::Correct);
    let mut dropped: BTreeMap<(u64, String), usize> = BTreeMap::new();
    let mut shown = 0;
    for record in &report.records {
        let at = record
            .at
            .duration_since(ananke_env::Instant::ZERO)
            .as_millis();
        if at < from || at > to {
            continue;
        }
        match &record.event {
            TraceEvent::RaftTerm { .. }
            | TraceEvent::RaftVote { .. }
            | TraceEvent::RaftLeader { .. }
            | TraceEvent::RaftQuorumLost { .. }
            | TraceEvent::RaftServerFailed { .. }
            | TraceEvent::RaftRecovered { .. }
            | TraceEvent::RaftSnapshot { .. }
            | TraceEvent::RaftTruncate { .. }
            | TraceEvent::NodeCrashed { .. }
            | TraceEvent::NodeRestarted { .. }
            | TraceEvent::PartitionStarted { .. }
            | TraceEvent::PartitionHealed { .. }
            | TraceEvent::LinkBlocked { .. }
            | TraceEvent::LinkUnblocked { .. }
            | TraceEvent::LinkLimited { .. }
            | TraceEvent::LinkUnlimited { .. } => {
                shown += 1;
                if shown < 420 {
                    let line: String = format!("{:?}", record.event).chars().take(200).collect();
                    println!("more show {at} ms node {:?}: {line}", record.node);
                }
            }
            other => {
                let name: String = format!("{other:?}")
                    .chars()
                    .take_while(|c| *c != ' ')
                    .collect();
                *dropped.entry(((at / 500) as u64 * 500, name)).or_default() += 1;
            }
        }
    }
    for ((at, name), count) in dropped {
        if name.starts_with("Message") || name.starts_with("Raft") {
            println!("more show from {at} ms: {name} x {count}");
        }
    }
}

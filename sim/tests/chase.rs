//! Never committed: the membership sweep with no server that stands still. How long a joining
//! server is fed one snapshot after another under one leader, each below what the leader has
//! compacted by the time that it is installed.
use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, seeds, sweep};

#[test]
fn chase() {
    let runs = sweep(seeds() * 5, |seed| {
        let run = membership::run_on(Cluster::OneGroup, seed, Variants::correct());
        let mut worst = (0.0_f64, 0_usize, 0_u64);
        for joiner in [4_u64, 5] {
            let mut chain: Vec<(u64, f64)> = Vec::new();
            let mut appended = 0;
            for record in &run.records {
                let at = record.at.as_nanos() as f64 / 1e6;
                match record.event {
                    TraceEvent::RaftSnapshot { server, last_index, taken: false, .. } if server == joiner => {
                        if chain.last().is_some_and(|last| last.0 == last_index) {
                            continue;
                        }
                        if appended >= 12 {
                            chain.clear();
                        }
                        appended = 0;
                        chain.push((last_index, at));
                        let long = at - chain[0].1;
                        if chain.len() > 1 && long > worst.0 {
                            worst = (long, chain.len(), joiner);
                        }
                    }
                    TraceEvent::RaftAppend { server, .. } if server == joiner => appended += 1,
                    TraceEvent::RaftLeader { .. } | TraceEvent::NodeCrashed { .. } | TraceEvent::PartitionStarted { .. } => {
                        chain.clear();
                        appended = 0;
                    }
                    _ => {}
                }
            }
        }
        (seed, worst, run.check().err())
    });
    let mut all: Vec<_> = runs.iter().map(|run| (run.1, run.0)).collect();
    all.sort_by(|a, b| b.0.0.total_cmp(&a.0.0));
    let over = |ms: f64| all.iter().filter(|x| x.0.0 >= ms).count();
    println!();
    println!("CHASE|{} runs, {} fail|with a chain of installs: {}, of 0.5 s: {}, 1 s: {}, 1.5 s: {}, 2 s: {}|longest ((ms, installs, server), seed): {:.0?}",
        runs.len(), runs.iter().filter(|run| run.2.is_some()).count(), over(0.1), over(500.0), over(1000.0), over(1500.0), over(2000.0), &all[..5]);
}

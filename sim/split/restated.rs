//! A split that is durable on its leader before any replica has traced it.

use super::*;
use crate::ranges::fixture::{Cluster, config, start};

const LEADER: u64 = 3;

fn committed(seed: u64) -> (Cluster, u64) {
    let mut sim = SimConfig::new(seed);
    sim.fs.latency_min = Duration::from_millis(2);
    sim.fs.latency_max = sim.fs.latency_min;
    let mut cluster = Cluster::with_sim(sim, (1..=BOOTSTRAP).map(config));
    if crate::raft::leader_of_range(&cluster.sim, PARENT) != LEADER {
        assert_eq!(
            cluster.call(PARENT, Command::Transfer { to: LEADER }),
            Reply::Outcome(Outcome::Done)
        );
        cluster.sim.run_for(Duration::from_secs(1));
    }
    assert_eq!(crate::raft::leader_of_range(&cluster.sim, PARENT), LEADER);
    cluster.write_first_range(&Bytes::from_static(LEFT_KEY.as_bytes()), 1);
    let mut cursor = cluster.sim.trace_len();
    let (seq, _) = cluster.send_at(
        PARENT,
        FIRST_GENERATION,
        Command::Split {
            key: Bytes::from_static(SPLIT_KEY.as_bytes()),
            right: 0,
        },
        server_addr(LEADER),
    );
    let mut proposed = None;
    let deadline = cluster.sim.now() + Duration::from_secs(2);
    let split = 'commit: loop {
        assert!(
            cluster.sim.now() < deadline,
            "seed {seed}: node 3 never committed the split"
        );
        cluster.sim.run_for(Duration::from_micros(100));
        let fresh = cluster.sim.trace_from(cursor);
        cursor += fresh.len();
        for r in fresh {
            match r.event {
                TraceEvent::RaftProposed {
                    server: LEADER,
                    range: PARENT,
                    client: 80,
                    seq: found,
                    index,
                    ..
                } if found == seq => proposed = Some(index),
                TraceEvent::RaftCommit {
                    server: LEADER,
                    range: PARENT,
                    index,
                    ..
                } if Some(index) == proposed => break 'commit index,
                _ => {}
            }
        }
    };
    // These voters hold the entry. They resume after the leader's restart inventory.
    for (node, _) in &cluster.nodes[..2] {
        cluster.sim.crash(*node);
    }
    (cluster, split)
}

/// Crash node 3 during the sync of its split batch. A reference run on the
/// same seed identifies the physical write, which the crash model may retain.
///
/// # Panics
///
/// The cluster did not place, commit or apply the reference split.
#[must_use]
pub fn restart_before_first_split_trace(seed: u64) -> (u64, Vec<TraceRecord>) {
    let (mut reference, split) = committed(seed);
    let victim = reference.nodes[2].0;
    reference.sim.run_for(Duration::from_millis(100));
    let trace = reference.sim.trace();
    let creation = trace
        .iter()
        .position(|r| {
            r.node == Some(victim)
                && matches!(r.event,
                    TraceEvent::RangeSplit {range: PARENT, index, ..} if index == split
                )
        })
        .expect("the leader applied the reference split");
    let sync = trace[..creation]
        .iter()
        .rev()
        .find(|r| r.node == Some(victim) && matches!(r.event, TraceEvent::WalSynced { .. }))
        .expect("the split batch was synced");

    let (mut cluster, again) = committed(seed);
    assert_eq!(again, split);
    let before_sync = sync
        .at
        .checked_sub(Duration::from_micros(1))
        .expect("after bootstrap");
    assert!(cluster.sim.now() < before_sync);
    cluster.sim.run_until(before_sync);
    let (victim, config) = cluster.nodes[2].clone();
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    start(&cluster.sim, victim, config);
    cluster.sim.run_for(Duration::from_millis(250));
    for (node, config) in &cluster.nodes[..2] {
        cluster.sim.restart(*node);
        start(&cluster.sim, *node, config.clone());
    }
    cluster.sim.run_for(Duration::from_secs(3));
    (split, cluster.sim.trace())
}

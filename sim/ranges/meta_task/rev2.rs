//! Private to a review's trial, never merged: the one-way cut of D-210's cost, on a cluster.

use super::*;

/// How long the link from the leader to the asker is cut.
const CUT: Duration = Duration::from_secs(4);

/// The link from the meta range's leader to a node that votes in it is cut, and the link back is
/// not. The node splits the range that it leads, and its update is applied at the leader and never
/// acknowledged. Prints how many of the periods of the cut brought a copy to the leader, for every
/// placement of the two.
#[test]
fn rev2_an_update_of_a_voter_in_a_one_way_cut() {
    for (asker, leader) in [(3, 2), (1, 3), (2, 1), (1, 2), (2, 3), (3, 1)] {
        let mut cluster = cluster(NODES, &[], |_| {});
        hand(&mut cluster, META_RANGE, leader);
        hand(&mut cluster, FIRST_RANGE, asker);
        cluster.sim.run_for(PERIOD * 5);
        let (at_leader, node) = (machine(&cluster, leader), machine(&cluster, asker));
        cluster.sim.block(at_leader, node);
        let from = cluster.sim.trace_len();
        assert_eq!(split(&mut cluster, asker, "k1"), done());
        cluster.sim.run_for(CUT);
        let sent = asked(&cluster, asker, META_RANGE, from);
        let one: Vec<u64> = targets(
            &sent
                .iter()
                .copied()
                .filter(|ask| ask.seq == sent[0].seq)
                .collect::<Vec<_>>(),
        );
        let answers = answered(&cluster, asker, META_RANGE, from);
        let own_answers = answers.iter().filter(|answer| **answer == no_leader()).count();
        assert!(!answers.contains(&done()), "no acknowledgement in the cut");
        assert_eq!(raft::leader_of_range(&cluster.sim, META_RANGE), leader);
        let applies = landed(&cluster, FIRST_RANGE, FIRST_GENERATION + 1, from);
        println!(
            "REV2 cluster update: asker {asker}, leader {leader}: one update sent {} times, {} of \
             them to the leader, applied {} times and winning {}; {own_answers} answers name \
             nobody; {:?}",
            one.len(),
            one.iter().filter(|to| **to == leader).count(),
            applies.len(),
            applies.iter().filter(|won| **won).count(),
            &one[..16],
        );
    }
}

/// The same for a refill. The asker votes in range 0 and starts again inside the cut, with no
/// block of ids.
#[test]
fn rev2_a_refill_of_a_voter_in_a_one_way_cut() {
    for (asker, leader) in [(3, 2), (1, 3), (2, 1), (1, 2), (2, 3), (3, 1)] {
        let mut cluster = cluster(NODES, &[], |_| {});
        hand(&mut cluster, ROOT_RANGE, leader);
        crash(&mut cluster, asker);
        let (at_leader, node) = (machine(&cluster, leader), machine(&cluster, asker));
        cluster.sim.block(at_leader, node);
        cluster.sim.run_for(Duration::from_secs(1));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), leader);
        let from = cluster.sim.trace_len();
        come_back(&mut cluster, asker);
        cluster.sim.run_for(CUT);
        let sent = targets(&asked(&cluster, asker, ROOT_RANGE, from));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), leader);
        let blocks = granted(&cluster, asker, run_of(&cluster, asker)).len();
        println!(
            "REV2 cluster refill: asker {asker}, leader {leader}: sent {} times, {} of them to the \
             leader, {blocks} blocks granted; {:?}",
            sent.len(),
            sent.iter().filter(|to| **to == leader).count(),
            &sent[..sent.len().min(16)],
        );
    }
}

/// The same for a node that votes in neither system range: node 4.
#[test]
fn rev2_a_refill_of_a_node_that_is_no_voter_in_a_one_way_cut() {
    for leader in [1, 2, 3] {
        let mut cluster = cluster(4, &[], |config| config.raft.snapshot_threshold = 12);
        node_4_joins(&mut cluster, leader, if leader == 1 { 2 } else { 1 });
        crash(&mut cluster, 4);
        let (at_leader, node) = (machine(&cluster, leader), machine(&cluster, 4));
        cluster.sim.block(at_leader, node);
        let from = cluster.sim.trace_len();
        come_back(&mut cluster, 4);
        cluster.sim.run_for(CUT);
        let sent = targets(&asked(&cluster, 4, ROOT_RANGE, from));
        let blocks = granted(&cluster, 4, run_of(&cluster, 4)).len();
        println!(
            "REV2 cluster refill: asker 4, leader {leader}: sent {} times, {} of them to the \
             leader, {blocks} blocks granted; {:?}",
            sent.len(),
            sent.iter().filter(|to| **to == leader).count(),
            &sent[..sent.len().min(16)],
        );
    }
}

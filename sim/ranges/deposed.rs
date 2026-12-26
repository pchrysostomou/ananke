//! A leader names a new voter that is at a later term by then (SHARD.md §8, check 13; #354).
//!
//! The leader is cut off from the other two voters, and they have elected the next one. Both
//! leaders take the same server on. It answers the old leader, and hears the next one while its
//! answer is on the way. The old leader hears a true answer, and its joint entry is right. The
//! server's log belongs to the later term by then, so check 13 has to compare the one it had
//! before. No sweep of the correct node comes to that, because the answer and the next leader's
//! first append have to cross within one message's delay. So nothing here is drawn but the
//! elections and the order of the tasks. Every message takes [`DELAY`], the disk takes no time,
//! and the run asks each leader at the moment that makes the two cross.
//!
//! Nobody hands over here: a leader takes no change while it does (D-NNN), and once it is cut off
//! it leads for hardly longer than it refuses. The other two elect the next leader when their own
//! timers run out ([`two_leaders`]). The server is cut off from those two as well until both
//! leaders have been asked. It does not know that it is no voter any more, so it goes on asking
//! for votes, and their answers would tell it the later term too soon.
// D-216, D-NNN

use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{NodeId, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::invariants::{Checker, IncomingJudged};
use bytes::Bytes;

use super::fixture::{Cluster, add, config, start};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft::{self, server_addr};

/// How long every message takes.
const DELAY: Duration = Duration::from_millis(1);
/// The server that both leaders take on. It was a voter of the range before and is none now.
/// Its replica is still there, so a round to it takes no snapshot.
const TAKEN_ON: u64 = 4;
/// How many seeds the test runs, at every tier: what the run needs is built on each.
const SEEDS: u64 = 20;
/// How often a run cuts its leader off at most, until the next one is elected in time.
const TRIES: usize = 20;

/// The run, with the leader that is cut off and the next one.
fn run(seed: u64) -> (u64, u64, Vec<TraceRecord>) {
    let mut sim = SimConfig::new(seed);
    (sim.net.delay_min, sim.net.delay_max) = (DELAY, DELAY);
    // Every node knows every address, so that nobody asks range 0 for one.
    let servers: Vec<_> = (1..=TAKEN_ON)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let configs = (1..=TAKEN_ON).map(|id| {
        let mut config = config(id);
        config.servers.clone_from(&servers);
        config
    });
    let mut cluster = Cluster::with_sim(sim, configs, start);
    cluster.call(ROOT_RANGE, add(TAKEN_ON, server_addr(TAKEN_ON)));
    for voters in [vec![1, 2, 3, TAKEN_ON], vec![1, 2, 3]] {
        let asked = cluster.call(FIRST_RANGE, Command::Change { voters });
        assert_eq!(asked, Reply::Outcome(Outcome::Done), "seed {seed}");
        cluster.sim.run_for(Duration::from_millis(700));
    }
    // An entry that the server cannot have, now that it is no voter.
    cluster.write_first_range(&Bytes::from_static(b"k0"), 1);
    let (old, next) = two_leaders(&mut cluster);
    // The next leader has to have applied an entry of its own term before it takes a change.
    cluster.sim.run_for(DELAY * 5);

    // The old leader's first append finds the server's log short. The second one carries the
    // round's target and arrives four delays after the request. The answer needs a fifth. The
    // next leader's first append arrives two delays after its own request: between the two. By
    // then the server follows the old leader again, and asks nobody for a vote.
    let change = || Command::Change {
        voters: vec![old, next, TAKEN_ON],
    };
    cluster.send_at(FIRST_RANGE, change(), server_addr(old));
    cluster.sim.run_for(DELAY * 5 / 2);
    let (cut_off, others) = (cluster.node(old).0, other_voters(&cluster, old));
    cluster.sim.heal();
    cluster.sim.partition(&[cut_off], &others);
    cluster.send_at(FIRST_RANGE, change(), server_addr(next));
    cluster.sim.run_for(DELAY * 10);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(1));
    (old, next, cluster.sim.trace())
}

/// Cuts the leader off from the other two voters until one of them leads beside it: the leader
/// that is cut off, and the next one. The server that is no voter is cut off from the two as well.
///
/// A leader asks itself every shortest election timeout whether a majority has answered since it
/// asked last. So one that is cut off soon after it asked, and after the next answers, leads for
/// nearly two of them. The other two wait for one at least and two at most, as they draw. Where
/// both draw a long one, the leader would be gone too soon. Then the run joins the three again
/// and begins anew.
// D-NNN
fn two_leaders(cluster: &mut Cluster) -> (u64, u64) {
    let elected = |record: &TraceRecord| match record.event {
        TraceEvent::RaftLeader {
            server,
            range: FIRST_RANGE,
            ..
        } => Some((server, record.decided)),
        _ => None,
    };
    for _ in 0..TRIES {
        let last = cluster.sim.trace().iter().rev().find_map(elected);
        let (old, mut asked) = last.expect("the range has a leader");
        // It asked at most one tick before this.
        while asked < cluster.sim.now() {
            asked += raft::ELECTION_MIN;
        }
        cluster.sim.run_until(asked + raft::TICK * 5 / 2);
        let from = cluster.sim.trace_len();
        let cut_off = [old, TAKEN_ON].map(|id| cluster.node(id).0);
        let others = other_voters(cluster, old);
        cluster.sim.partition(&cut_off, &others);
        // What is left after this is not enough for the two changes.
        let late = asked + raft::ELECTION_MIN * 2 - raft::TICK * 5 / 2;
        while cluster.sim.now() < late {
            cluster.sim.run_for(DELAY);
            let next = cluster.sim.trace_from(from).iter().find_map(elected);
            if let Some((next, _)) = next {
                return (old, next);
            }
        }
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_millis(700));
    }
    let seed = cluster.sim.seed();
    panic!("seed {seed}: in {TRIES} tries nobody led beside the leader that was cut off");
}

/// The nodes of the two voters beside `leader`.
fn other_voters(cluster: &Cluster, leader: u64) -> Vec<NodeId> {
    let others = (1..=NODES).filter(|id| *id != leader);
    others.map(|id| cluster.node(id).0).collect()
}

/// Check 13 compares the log that the new voter had before it went on, and it passes the run, as
/// every other check does. The voter's term when the old leader names it is the next leader's.
/// Three voters are compared in all: the server was one before, and the next leader takes it on
/// as well.
// D-216
#[test]
fn a_voter_that_went_on_is_judged_by_the_log_it_had_under_the_leader_that_names_it() {
    for seed in 0..SEEDS {
        let (old, next, records) = run(seed);
        let mut term = [0; 5];
        let mut named_at = Vec::new();
        for record in &records {
            match &record.event {
                TraceEvent::RaftTerm {
                    server,
                    range: FIRST_RANGE,
                    term: at,
                    ..
                } => term[usize::try_from(*server).expect("small")] = *at,
                TraceEvent::RaftConfig {
                    server,
                    range: FIRST_RANGE,
                    old: before,
                    new,
                    joint: true,
                    ..
                } if *server == old && new.contains(&TAKEN_ON) && !before.contains(&TAKEN_ON) => {
                    named_at.push((term[usize::try_from(old).expect("small")], term[4]));
                }
                _ => {}
            }
        }
        // The first is from before the cut, when the server became a voter for the first time.
        // The next leader's own joint entry comes behind the second.
        let [_, (led, by_then), ..] = named_at[..] else {
            panic!("seed {seed}: {old} named {TAKEN_ON} at {named_at:?}");
        };
        let of_the_next = term[usize::try_from(next).expect("small")];
        assert!(led < by_then && by_then <= of_the_next, "seed {seed}");

        let raft = Checker::for_membership(
            usize::try_from(NODES).expect("small"),
            config(1).raft.election_ticks.0,
        );
        let raft = crate::answers::judged(raft, &records);
        assert_eq!(raft.verdict(), Ok(()), "seed {seed}");
        let IncomingJudged {
            voters, gone_on, ..
        } = raft.incoming_judged();
        assert_eq!((voters, gone_on), (3, 1), "seed {seed}");
        ananke_shard::invariants::all_for_moves(&records).expect("the range layer's checks");
        raft::payload_is_well_formed(&records, &raft::Cluster::Node.hosted())
            .expect("every payload is the node's");
    }
}

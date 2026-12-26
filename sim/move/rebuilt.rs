//! A move of X onto a node whose engine a re-seed built (SHARD.md §7, step 2; RAFT.md §1).
//!
//! Node 4 has joined and holds nothing when it loses its engine. The start that finds the loss
//! refuses the node, and the node builds another engine. Then the operator moves X there from
//! node 3. X's log is compacted, so a snapshot fills node 4's replica. Until then a placeholder
//! answers for it, and the answer carries the re-seeded mark: the engine that is gone may have
//! held a replica of X that voted. So X's leader puts a fence behind the loss, and tells the new
//! replica once that is committed. Then it starts node 4's catch-up over, behind a no-op of its
//! own, and takes node 4 on when node 4 has that one.
//!
//! What the wait is for comes after the move. X's leader restarts, and whoever leads next knows
//! of no fence. Then the third voter crashes. X still commits a write, with node 4 alone.
// D-212: a re-seeded follower counts behind a fence.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::invariants::IncomingJudged;
use ananke_raft::store::mark_store_lost;
use ananke_shard::invariants::{self, Judged};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::{INCOMING, OUTGOING, checked, compact_first_range, id, ready_cluster};
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::FIRST_RANGE;
use crate::ranges::fixture::{Cluster, MoveResult, start, start_move};
use crate::{sweep, tally, verdict};

/// How many seeds the test runs. There are no faults but the driver's.
const SEEDS: u64 = 8;

/// `server` among the nodes, with its configuration.
fn node(cluster: &Cluster, server: u64) -> (NodeId, ServerConfig) {
    let found = cluster.nodes.iter().find(|(node, _)| id(*node) == server);
    found.expect("one of the four").clone()
}

/// `server` crashes, and starts again on an engine that says it lost its state.
pub(super) fn restart_without_its_store(cluster: &mut Cluster, server: u64) {
    let (seed, (at, config)) = (cluster.sim.seed(), node(cluster, server));
    cluster.sim.crash(at);
    cluster.sim.restart(at);
    let env = cluster.sim.env(at);
    env.clone().spawn("node", async move {
        mark_store_lost(&env, &config.engine.dir, "the run lost this store")
            .await
            .expect("the mark is written");
        if let Err(why) = ananke_shard::server::run(env, config).await {
            panic!("seed {seed}: node {server} stopped: {why}");
        }
    });
}

/// X moved from node 3 to node 4. If `lost` says so, node 4 lost its engine first.
fn moved(seed: u64, lost: bool) -> Cluster {
    let mut cluster = ready_cluster(seed, RangeVariants::correct());
    if lost {
        restart_without_its_store(&mut cluster, INCOMING);
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let initial = compact_first_range(&mut cluster);
    let attempt = start_move(&mut cluster, initial, OUTGOING, INCOMING);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );
    cluster
}

/// What X's leader did about node 4 from the change that it took on to the joint entry.
#[derive(Debug)]
struct CatchUp {
    /// The indices of the fences behind node 4's loss.
    fences: Vec<u64>,
    /// How long before the joint entry node 4 took the word that its loss is settled, for each
    /// time that it did.
    words: Vec<Duration>,
    /// The rounds: from where, to where, and whether node 4 had caught up.
    rounds: Vec<(u64, u64, bool)>,
    /// How long it took.
    took: Duration,
}

impl CatchUp {
    fn of(records: &[TraceRecord]) -> Self {
        let first = |is: fn(&TraceEvent) -> bool| {
            let found = records.iter().position(|record| is(&record.event));
            found.expect("X has a change and its joint entry")
        };
        let accepted = first(|event| {
            matches!(
                event,
                TraceEvent::RaftChangeAccepted {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let joint = first(|event| {
            matches!(
                event,
                TraceEvent::RaftConfig {
                    range: FIRST_RANGE,
                    joint: true,
                    ..
                }
            )
        });
        let ago = |record: &TraceRecord| records[joint].at.duration_since(record.at);
        let mut catch_up = Self {
            fences: Vec::new(),
            words: Vec::new(),
            rounds: Vec::new(),
            took: ago(&records[accepted]),
        };
        for record in &records[accepted..joint] {
            match record.event {
                TraceEvent::RaftFenced {
                    range: FIRST_RANGE,
                    index,
                    ..
                } => catch_up.fences.push(index),
                TraceEvent::RaftReseedSettled {
                    range: FIRST_RANGE, ..
                } => catch_up.words.push(ago(record)),
                TraceEvent::RaftLearnerRound {
                    range: FIRST_RANGE,
                    from_index,
                    to_index,
                    caught_up,
                    ..
                } => catch_up.rounds.push((from_index, to_index, caught_up)),
                _ => {}
            }
        }
        catch_up
    }
}

/// X's leader restarts, and the third voter crashes once there is a leader again. That leader
/// answers a write with node 4 alone.
fn serves_with_node_4_alone(seed: u64, cluster: &mut Cluster) -> Result<(), String> {
    let again = |cluster: &mut Cluster, (at, config): (NodeId, ServerConfig)| {
        cluster.sim.restart(at);
        start(&cluster.sim, at, config);
        cluster.sim.run_for(Duration::from_secs(2));
    };
    let leader = node(cluster, leader_of_range(&cluster.sim, FIRST_RANGE));
    cluster.sim.crash(leader.0);
    again(cluster, leader);
    let next = leader_of_range(&cluster.sim, FIRST_RANGE);
    let third = node(cluster, 3 - next);
    cluster.sim.crash(third.0);
    let put = Command::Put {
        key: Bytes::from_static(b"k0"),
        value: Bytes::from_static(b"with node 4 alone"),
    };
    let reply = cluster.call_at(FIRST_RANGE, put, server_addr(next));
    if reply != Reply::Outcome(Outcome::Done) {
        return Err(format!(
            "seed {seed}: leader {next} of X answered {reply:?}"
        ));
    }
    again(cluster, third);
    Ok(())
}

/// The leader that takes node 4 on has settled its loss and told it so, and no later leader has
/// to do it again. The control moves X to a node that lost nothing: there is no fence and no
/// word, and every round runs to the no-op of the change. There is a second one where the
/// snapshot made the first too slow.
#[test]
fn a_node_on_a_rebuilt_engine_is_told_before_it_is_taken_on() {
    // D-216: how often the checks that can have nothing to judge had something.
    let asked = Mutex::new((IncomingJudged::default(), Judged::default()));
    let checked = |seed: u64, records: &[TraceRecord]| -> Result<(), String> {
        let (incoming, judged) = (checked(seed, records)?, invariants::judged(records));
        let mut sums = tally(&asked);
        sums.0 += incoming;
        sums.1 += judged;
        Ok(())
    };
    let run = |seed: u64| -> Result<[Duration; 3], String> {
        let control = moved(seed, false).sim.trace();
        checked(seed, &control)?;
        let control = CatchUp::of(&control);
        let ran_to: BTreeSet<u64> = control.rounds.iter().map(|round| round.1).collect();
        if !control.fences.is_empty() || !control.words.is_empty() || ran_to.len() != 1 {
            return Err(format!("seed {seed}: nothing was lost, and {control:?}"));
        }
        let mut cluster = moved(seed, true);
        serves_with_node_4_alone(seed, &mut cluster)?;
        let records = cluster.sim.trace();
        checked(seed, &records)?;
        let catch_up = CatchUp::of(&records);
        let fenced = |record: &&TraceRecord| {
            matches!(
                record.event,
                TraceEvent::RaftFenced {
                    range: FIRST_RANGE,
                    ..
                }
            )
        };
        let once = records.iter().filter(fenced).count() == 1;
        let (fences, words) = (&catch_up.fences[..], &catch_up.words[..]);
        match (fences, words, &catch_up.rounds[..]) {
            (&[fence], &[word], &[(0, target, true)]) if once && target > fence => {
                Ok([control.took, catch_up.took, word])
            }
            _ => Err(format!(
                "seed {seed}: node 4 lost its engine, and {catch_up:?}"
            )),
        }
    };
    let runs = sweep(SEEDS, run);
    let ended = |run: &Result<_, String>| run.as_ref().map(|_| ()).map_err(Clone::clone);
    let ended: Vec<Result<(), String>> = runs.iter().map(ended).collect();
    verdict(&ended).expect("node 4 is told, and a later leader counts it");
    let (incoming, judged) = *tally(&asked);
    println!("X on a rebuilt engine and its control: {judged}");
    println!("X on a rebuilt engine and its control: {incoming}");
    let runs: Vec<[Duration; 3]> = runs.into_iter().flatten().collect();
    let what = [
        "after the change, node 4 on its first engine",
        "after the change, node 4 on a rebuilt engine",
        "after node 4 had the word",
    ];
    for (at, what) in what.into_iter().enumerate() {
        let mut took: Vec<Duration> = runs.iter().map(|took| took[at]).collect();
        took.sort_unstable();
        let share = |of_ten: usize| took[(took.len() - 1) * of_ten / 10];
        println!(
            "X's joint entry {what}: {:?} (half), {:?} (nine in ten), {:?} (the longest), {SEEDS} \
             seeds",
            share(5),
            share(9),
            share(10)
        );
    }
}

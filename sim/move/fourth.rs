//! The fourth review's schedules of whole servers (D-212): a move of X onto node 4, and one
//! thing that goes wrong so long after the operator asked for it. The operator asks again until
//! the move is done.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, NodeId, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::invariants::{no_vote_after_a_loss, settled_once};
use ananke_raft::store::mark_store_lost;
use ananke_shard::invariants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::{INCOMING, OUTGOING, compact_first_range, id, raft_checker, ready_cluster};
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::FIRST_RANGE;
use crate::ranges::fixture::{Cluster, start};
use crate::{seeds, sweep, traced};

/// What goes wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fault {
    CrashNew,
    LoseNew,
    CrashLeader,
    CrashLeaderLoseNew,
    LoseStayer,
}

/// The faults, each with whether node 4 lost its engine before the move too.
const CASES: [(Fault, bool); 9] = [
    (Fault::CrashNew, false),
    (Fault::CrashNew, true),
    (Fault::LoseNew, false),
    (Fault::LoseNew, true),
    (Fault::CrashLeader, false),
    (Fault::CrashLeader, true),
    (Fault::CrashLeaderLoseNew, false),
    (Fault::CrashLeaderLoseNew, true),
    (Fault::LoseStayer, false),
];
/// The moments, from the request on.
const MOMENTS: u64 = 61;
const STEP: Duration = Duration::from_millis(6);
/// How many times the operator asks, twice a second.
const ASKS: usize = 24;

fn node(cluster: &Cluster, server: u64) -> (NodeId, ServerConfig) {
    let found = cluster.nodes.iter().find(|(node, _)| id(*node) == server);
    found.expect("one of the four").clone()
}

fn goes_down(cluster: &mut Cluster, server: u64) {
    let (at, _) = node(cluster, server);
    cluster.sim.crash(at);
}

fn comes_back(cluster: &mut Cluster, server: u64) {
    let (at, config) = node(cluster, server);
    cluster.sim.restart(at);
    start(&cluster.sim, at, config);
}

/// The server comes back, and finds that it lost its engine of this generation.
fn comes_back_empty(cluster: &mut Cluster, server: u64, generation: u64) {
    let (at, config) = node(cluster, server);
    cluster.sim.restart(at);
    let (env, seed) = (cluster.sim.env(at), cluster.sim.seed());
    env.clone().spawn("node", async move {
        let dir = generation_dir(&config.engine.dir, generation);
        mark_store_lost(&env, &dir, "the run lost this store")
            .await
            .expect("the mark is written");
        if let Err(why) = ananke_shard::server::run(env, config).await {
            panic!("seed {seed}: node {server} stopped: {why}");
        }
    });
}

fn ask(cluster: &mut Cluster, command: Command) -> Arc<Mutex<Option<Reply>>> {
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    cluster.send_at(FIRST_RANGE, command, server_addr(leader)).1
}

/// What a run came to.
#[derive(Clone, Copy, Debug, Default)]
struct Ended {
    /// How many times the operator asked.
    asked: usize,
    fences: usize,
    words: usize,
    /// Joint entries of a leader that had put a fence behind node 4's loss in its term.
    after_a_fence: usize,
    joints: usize,
}

/// Whether X's last voters are committed.
fn moved(records: &[TraceRecord]) -> bool {
    let mut last = None;
    for record in records {
        match &record.event {
            TraceEvent::RaftConfig {
                range: FIRST_RANGE,
                joint: false,
                old,
                index,
                ..
            } if *old == [1, 2, INCOMING] => last = last.or(Some(*index)),
            TraceEvent::RaftCommit {
                range: FIRST_RANGE,
                index,
                ..
            } if last.is_some_and(|last| *index >= last) => return true,
            _ => {}
        }
    }
    false
}

/// No leader brings node 4 in beside its open fence, or before node 4 took the word after it.
fn told_first(records: &[TraceRecord], ended: &mut Ended) -> Result<(), String> {
    let mut leader = (0, 0);
    let mut fences: BTreeMap<(u64, u64), (u64, usize)> = BTreeMap::new();
    let mut commits: BTreeMap<u64, u64> = BTreeMap::new();
    let mut word = None;
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RaftLeader {
                server,
                range: FIRST_RANGE,
                term,
                ..
            } => leader = (*server, *term),
            TraceEvent::RaftFenced {
                server,
                range: FIRST_RANGE,
                term,
                follower,
                index,
            } => {
                ended.fences += 1;
                if *follower == INCOMING {
                    fences.insert((*server, *term), (*index, at));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range: FIRST_RANGE,
                index,
                ..
            } => {
                commits.insert(*server, *index);
            }
            TraceEvent::RaftReseedSettled {
                server,
                range: FIRST_RANGE,
                ..
            } => {
                ended.words += 1;
                if *server == INCOMING {
                    word = Some(at);
                }
            }
            TraceEvent::RaftConfig {
                server,
                range: FIRST_RANGE,
                joint: true,
                ..
            } if *server == leader.0 => {
                ended.joints += 1;
                if let Some((index, raised)) = fences.get(&leader) {
                    ended.after_a_fence += 1;
                    if commits.get(server).is_none_or(|commit| commit < index) {
                        return Err(format!(
                            "{leader:?} brings node 4 in, fence {index} is open"
                        ));
                    }
                    if word.is_none_or(|word| word < *raised) {
                        return Err(format!("{leader:?} brings node 4 in, which was not told"));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn faulted(
    seed: u64,
    (fault, lost): (Fault, bool),
    after: Duration,
    down: Duration,
) -> Result<Ended, String> {
    let mut cluster = ready_cluster(seed, RangeVariants::correct());
    if lost {
        goes_down(&mut cluster, INCOMING);
        comes_back_empty(&mut cluster, INCOMING, 0);
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let initial = compact_first_range(&mut cluster);
    let replace = || Command::MoveReplica {
        generation: initial.generation,
        from: OUTGOING,
        to: INCOMING,
    };
    let since = cluster.sim.trace_len();
    let _ = ask(&mut cluster, replace());
    cluster.sim.run_for(after);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let stayer = if leader == 1 { 2 } else { 1 };
    let generation = u64::from(lost);
    match fault {
        Fault::CrashNew => {
            goes_down(&mut cluster, INCOMING);
            cluster.sim.run_for(down);
            comes_back(&mut cluster, INCOMING);
        }
        Fault::LoseNew => {
            goes_down(&mut cluster, INCOMING);
            cluster.sim.run_for(down);
            comes_back_empty(&mut cluster, INCOMING, generation);
        }
        Fault::CrashLeader => {
            goes_down(&mut cluster, leader);
            cluster.sim.run_for(down);
            comes_back(&mut cluster, leader);
        }
        Fault::CrashLeaderLoseNew => {
            goes_down(&mut cluster, leader);
            goes_down(&mut cluster, INCOMING);
            cluster.sim.run_for(down);
            comes_back(&mut cluster, leader);
            comes_back_empty(&mut cluster, INCOMING, generation);
        }
        Fault::LoseStayer => {
            goes_down(&mut cluster, stayer);
            cluster.sim.run_for(down);
            comes_back_empty(&mut cluster, stayer, 0);
        }
    }
    let mut ended = Ended {
        asked: 1,
        ..Ended::default()
    };
    let done = loop {
        cluster.sim.run_for(Duration::from_millis(500));
        if moved(&cluster.sim.trace_from(since)) {
            break true;
        }
        if ended.asked == ASKS {
            break false;
        }
        let _ = ask(&mut cluster, replace());
        ended.asked += 1;
    };
    let what = format!("seed {seed}, {fault:?}, lost before {lost}, {after:?} on, down {down:?}");
    if !done {
        return Err(format!("the move does not end: {what}"));
    }
    let wrote = (0..8).any(|_| {
        let put = Command::Put {
            key: Bytes::from_static(b"k0"),
            value: Bytes::from_static(b"after the move"),
        };
        let answer = ask(&mut cluster, put);
        cluster.sim.run_for(Duration::from_millis(500));
        let answer = answer.lock().unwrap();
        matches!(&*answer, Some(Reply::Outcome(Outcome::Done)))
    });
    if !wrote {
        return Err(format!("no write commits: {what}"));
    }
    let records = cluster.sim.trace();
    let mut raft = raft_checker();
    raft.extend(traced(&records));
    invariants::all_for_moves(&records)
        .and_then(|()| raft.verdict())
        .and_then(|()| settled_once(traced(&records)))
        .and_then(|()| no_vote_after_a_loss(traced(&records)))
        .map_err(|violation| format!("a check fails: {what}: {violation}"))?;
    told_first(&records, &mut ended).map_err(|why| format!("too early: {what}: {why}"))?;
    Ok(ended)
}

/// Every case at every moment, on `ANANKE_SEEDS` seeds.
#[test]
fn fourth_no_moment_of_a_move_is_a_bad_one() {
    let cases = CASES.len() as u64;
    let runs = sweep(seeds() * cases * MOMENTS, |number| {
        let (seed, rest) = (number / (cases * MOMENTS), number % (cases * MOMENTS));
        let case = CASES[usize::try_from(rest / MOMENTS).expect("small")];
        let moment = u32::try_from(rest % MOMENTS).expect("small");
        let down = if (u64::from(moment) + seed) % 2 == 0 {
            Duration::ZERO
        } else {
            Duration::from_millis(700)
        };
        // Between two moments of one seed lie those of the others.
        let shift = Duration::from_micros(seed * 731 % 6_000);
        (case, faulted(seed, case, STEP * moment + shift, down))
    });
    let mut wrong = Vec::new();
    let mut by: BTreeMap<(Fault, bool), (u64, Ended, usize)> = BTreeMap::new();
    for (case, run) in runs {
        match run {
            Ok(ended) => {
                let (count, sum, most) = by.entry(case).or_default();
                *count += 1;
                *most = (*most).max(ended.asked);
                sum.asked += ended.asked;
                sum.fences += ended.fences;
                sum.words += ended.words;
                sum.joints += ended.joints;
                sum.after_a_fence += ended.after_a_fence;
            }
            Err(why) => wrong.push(why),
        }
    }
    for ((fault, lost), (count, sum, most)) in &by {
        println!(
            "FOURTH nodes {fault:?}, node 4 lost its engine before {lost}: {count} moves ended, \
             asked at most {most} times, in all {sum:?}"
        );
    }
    println!("FOURTH nodes: {} wrong", wrong.len());
    for why in wrong.iter().take(40) {
        println!("FOURTH nodes wrong: {why}");
    }
    assert!(wrong.is_empty(), "{} wrong", wrong.len());
}

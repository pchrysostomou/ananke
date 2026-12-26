//! A question about an attempt that comes while L's leader writes the attempt's abort, and a crash
//! of that leader between the abort's batch and its record (SHARD.md §6).
//!
//! Whoever hears that the attempt was given up frees R. If the answer left before the record and the
//! node failed right then, R would be free by an abort that no record shows (check 12). So a leader
//! answers only once the record is in its trace.
//!
//! **When the question has to come.** The batch and the record fall into one step of the `apply`
//! task. A question sees the batch before the record only if a later write of the same log group is
//! polled first, since that makes every earlier write visible. The network brings it about:
//! 1. A write to a third range keeps the leader's log busy as the abort commits. The abort's batch
//!    waits for the next group.
//! 2. A put to L comes, and L's core writes it into that group, behind the abort.
//! 3. The question comes. L's core is held until its write is durable, and so is the question.
//! 4. The group is synced. If the scheduler polls the `raft` task before the `apply` task, the
//!    question is answered in between.
// D-NNN

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{Environment, Instant, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::merge::Standing;
use ananke_shard::range::RangeId;
use bytes::Bytes;

use super::crash::{Attempt, Crash, Crashed, Entry, Moment, Place};
use super::{AGAIN, FINE, LANDS, LEFT, Pair, RIGHT, STEP, aborts, unfreezes};
use crate::raft::{self, leader_of_range};

/// The range whose write keeps the log busy.
const OTHER: u64 = RIGHT + 1;
/// How long before the commit that write comes: less than its own write and sync take.
const BUSY: Duration = Duration::from_micros(100);
/// How long after the commit the put and the question come: before the busy group can end.
const BEHIND: Duration = Duration::from_micros(10);

/// Where the answer to a request goes.
type Answer = Arc<Mutex<Option<Reply>>>;

/// Whether an answer tells that the attempt was given up.
fn given_up(answer: &Answer) -> bool {
    match answer.lock().unwrap().take() {
        Some(Reply::Outcome(Outcome::Value(Some(bytes)))) => {
            Standing::decode(bytes).expect("a standing").given_up
        }
        _ => false,
    }
}

/// An attempt up to its abort, and three requests that the network keeps on their way to `victim`.
struct Ready {
    attempt: Attempt,
    /// L's leader.
    victim: u64,
    /// The write to [`OTHER`], the put to L and the question, each from a node of its own.
    kept: [NodeId; 3],
    /// The question's answer.
    answer: Answer,
}

impl Ready {
    fn new(seed: u64) -> Self {
        let mut attempt = Attempt::on(Pair::quiet(seed, 0.0), Entry::Abort);
        let victim = leader_of_range(&attempt.pair.cluster.sim, LEFT);
        attempt.pair.give_the_lead(OTHER, victim);
        attempt.pair.run_for(AGAIN);
        let put = |key: &'static str| Command::Put {
            key: Bytes::from_static(key.as_bytes()),
            value: Bytes::from_static(b"kept"),
        };
        let question = Command::MergeStatus {
            left: LEFT,
            begun: attempt.begun,
        };
        let asked = [(OTHER, put("k4")), (LEFT, put("k0")), (LEFT, question)];
        let mut client = 200;
        let kept = asked.map(|(range, command)| {
            client += 1;
            keep(&mut attempt.pair, client, (range, command), victim)
        });
        let answer = kept[2].1.clone();
        Self {
            attempt,
            victim,
            kept: kept.map(|(node, _)| node),
            answer,
        }
    }

    /// Lets the `which`th request arrive.
    fn release(&mut self, which: usize) {
        let to = self.attempt.pair.cluster.node(self.victim).0;
        let sim = &mut self.attempt.pair.cluster.sim;
        let released = sim.release_frames(self.kept[which], to);
        assert_eq!(released, 1, "seed {}: request {which} was lost", sim.seed());
    }

    /// Sends the abort, which commits after `wait`, and brings the three requests around that. Then
    /// steps on to the abort's record on the leader, or for `most` steps. The steps.
    fn around_the_commit(&mut self, wait: Duration, most: Option<u64>) -> u64 {
        let begun = self.attempt.begun;
        self.attempt.pair.send(LEFT, aborts(begun));
        self.attempt.pair.run_for(wait - BUSY);
        self.release(0);
        self.attempt.pair.run_for(BUSY + BEHIND);
        self.release(1);
        self.release(2);
        let node = self.attempt.pair.cluster.node(self.victim).0;
        let sim = &mut self.attempt.pair.cluster.sim;
        let limit = sim.now() + STEP;
        let (mut steps, mut seen) = (0, sim.trace_len());
        while most.is_none_or(|most| steps < most) {
            assert!(sim.now() < limit, "seed {}: no abort", sim.seed());
            steps += sim.run_steps(1);
            let fresh = sim.trace_from(seen);
            seen += fresh.len();
            if fresh.iter().any(|record| {
                record.node == Some(node) && Entry::Abort.is_recorded_by(&record.event)
            }) {
                break;
            }
        }
        steps
    }
}

/// Sends `command` to `range` at `server` as `client`, from a node of its own, and keeps the frame
/// under way.
fn keep(
    pair: &mut Pair,
    client: u64,
    (range, command): (u64, Command),
    server: u64,
) -> (NodeId, Answer) {
    let at = pair.cluster.sim.add_node();
    let env = pair.cluster.sim.env(at);
    let request = RangedRequest {
        range: RangeId(range),
        generation: FIRST_GENERATION,
        request: Request {
            client,
            seq: 1,
            command,
        },
    };
    let answer = Answer::default();
    let says = answer.clone();
    env.clone().spawn("asks", async move {
        let asked = async {
            let socket = env.net().bind(raft::admin_addr(client)).await?;
            socket
                .send(raft::server_addr(server), request.encode())
                .await?;
            let (_, bytes) = socket.recv().await?;
            RangedResponse::decode(bytes)
        };
        if let Ok(reply) = asked.await {
            *says.lock().unwrap() = Some(reply.response.reply);
        }
    });
    pair.run_for(FINE);
    let to = pair.cluster.node(server).0;
    let sim = &mut pair.cluster.sim;
    let held = sim.hold_frames(at, to);
    assert_eq!(held, 1, "seed {}: no request under way", sim.seed());
    (at, answer)
}

/// What a run left whose leader crashed between the abort's batch and its record.
pub struct Told {
    /// The run and its crash.
    pub crashed: Crashed,
    /// Whether the question was answered with the abort all the same.
    pub early: bool,
    /// When the leader committed the abort, and when it did in the run without the crash.
    pub committed: [Option<Instant>; 2],
}

/// One attempt whose abort is asked about as its leader writes it, and the leader crashes between
/// the abort's batch and its record. Whoever asked frees [`RIGHT`] as soon as it is told.
#[must_use]
pub fn asked_as_it_aborts(seed: u64) -> Told {
    let mut plain = Ready::new(seed);
    let sent = plain.attempt.pair.cluster.sim.now();
    let index = plain.attempt.until_committed(Entry::Abort, plain.victim);
    let committed = plain.attempt.pair.cluster.sim.now();
    let wait = committed.duration_since(sent);
    let steps = Ready::new(seed).around_the_commit(wait, None);
    let mut ready = Ready::new(seed);
    let from = ready.attempt.pair.cluster.sim.trace_len();
    ready.around_the_commit(wait, Some(steps - 1));
    let Ready {
        mut attempt,
        victim,
        answer,
        ..
    } = ready;
    let crashed = attempt.pair.cluster.sim.now();
    let node = attempt.pair.cluster.node(victim).0;
    attempt.pair.cluster.sim.crash(node);
    // An answer that has left the node still arrives.
    attempt.pair.run_for(LANDS);
    let early = given_up(&answer);
    if early {
        let free = unfreezes(attempt.begun, attempt.frozen);
        attempt.pair.send(RIGHT, free);
    }
    let down = Duration::from_millis(200);
    attempt.pair.run_for(down - LANDS);
    attempt.pair.start_again(victim);
    attempt.settles(Entry::Abort, index, from, victim, crashed);
    let limit = attempt.pair.cluster.sim.now() + STEP;
    while !early {
        let leader = raft::server_addr(leader_of_range(&attempt.pair.cluster.sim, LEFT));
        let question = Command::MergeStatus {
            left: LEFT,
            begun: attempt.begun,
        };
        let (_, answer) = attempt.pair.cluster.send_at(LEFT, question, leader);
        attempt.pair.run_for(AGAIN);
        if given_up(&answer) {
            attempt.take(Entry::Unfreeze);
            break;
        }
        assert!(
            attempt.pair.cluster.sim.now() < limit,
            "seed {seed}: never told"
        );
    }
    attempt.pair.run_for(Duration::from_secs(2));
    let run = attempt.pair.end();
    let commits = run.records.iter().find_map(|record| match &record.event {
        TraceEvent::RaftCommit {
            server,
            range: LEFT,
            index: up_to,
            ..
        } if *server == victim && *up_to >= index => Some(record.at),
        _ => None,
    });
    Told {
        crashed: Crashed {
            run,
            crash: Crash {
                entry: Entry::Abort,
                moment: Moment::Synced,
                place: Place::LeadsLeft,
                down,
            },
            victim,
            index,
        },
        early,
        committed: [commits, Some(committed)],
    }
}

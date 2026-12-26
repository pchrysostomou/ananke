//! A question about an attempt that comes while L's leader writes the attempt's abort, and a crash
//! of that leader between the abort's batch and its record (SHARD.md §6).
//!
//! Whoever hears that the attempt was given up frees R. If the answer left before the record and the
//! node failed right then, R would be free by an abort that no record shows (check 12). So a leader
//! answers only once the record is in its trace.
//!
//! **When the question has to come.** The batch and the record fall into one step of the `apply`
//! task. A question sees the batch before the record only if a later write of the same log group is
//! polled first, since that makes every earlier write visible. And a question that comes after the
//! abort's commit waits, as every read does, until the abort is applied. So it has to come before
//! the commit and be confirmed after it. The nodes have no lease here, so the leader confirms each
//! read by a round of heartbeats, and the network brings the rest about:
//! 1. Every node has the abort in its log. The network keeps the answers of both followers.
//! 2. The question comes. The network keeps the leader's heartbeat to the first follower, and the
//!    second follower's answer to its own.
//! 3. A write to a third range keeps the leader's log busy. The first follower's answer arrives and
//!    commits the abort, whose batch waits for the next group.
//! 4. A put to L comes, and L's core writes it into that group, behind the abort. The core is held
//!    until its write is durable. The second follower's answer arrives meanwhile and is held too.
//! 5. The group is synced. If the scheduler polls the `raft` task before the `apply` task, the held
//!    answer confirms the question in between.
//!
//! The network keeps what the leader sends to the followers from the commit on, also what still
//! waits in its socket when it crashes. So nobody else knows that the abort is committed until
//! another server leads L, 100 ms after the crash at the earliest. An R that is freed at once on an
//! early answer is free before any node has a record of the abort.
// D-NNN

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{Environment, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::merge::Standing;
use ananke_shard::range::RangeId;
use bytes::Bytes;

use super::crash::{Attempt, Crash, Entry, Moment, Place};
use super::{AGAIN, FINE, LANDS, LEFT, Pair, RIGHT, Report, STEP, aborts, unfreezes};
use crate::raft::{self, leader_of_range};
use crate::ranges::{NODES, fixture};

/// The range whose write keeps the log busy.
const OTHER: u64 = RIGHT + 1;
/// How long before the commit that write comes: less than its own write and sync take.
const BUSY: Duration = Duration::from_micros(50);
/// The time between the commit, the put and the second follower's answer: all of them come before
/// the busy group can end.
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
    /// The other two servers' nodes.
    followers: [NodeId; 2],
    /// The write to [`OTHER`], the put to L and the question, each from a node of its own.
    kept: [NodeId; 3],
    /// The question's answer.
    answer: Answer,
}

impl Ready {
    fn new(seed: u64) -> Self {
        let without_a_lease = |node| {
            let mut config = fixture::config(node);
            config.raft.lease_margin_nanos = u64::MAX;
            config
        };
        let pair = Pair::configured(seed, 0.0, without_a_lease);
        let mut attempt = Attempt::on(pair, Entry::Abort);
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
        let nodes = &attempt.pair.cluster.nodes;
        let leader = attempt.pair.cluster.node(victim).0;
        let mut others = nodes.iter().map(|(node, _)| *node);
        let mut follower = || others.find(|node| *node != leader).expect("three nodes");
        let followers = [follower(), follower()];
        Self {
            attempt,
            victim,
            followers,
            kept: kept.map(|(node, _)| node),
            answer,
        }
    }

    /// Lets what the network keeps from `from` to the leader arrive.
    fn release(&mut self, from: NodeId) {
        let to = self.attempt.pair.cluster.node(self.victim).0;
        let sim = &mut self.attempt.pair.cluster.sim;
        let released = sim.release_frames(from, to);
        assert!(released > 0, "seed {}: nothing kept at {from}", sim.seed());
    }

    /// Runs until `done` has taken its last record, and `more` after that. The network keeps what
    /// the followers send to the leader meanwhile, and with `cut` what the leader sends to the
    /// first one.
    fn keep_answers(
        &mut self,
        cut: bool,
        more: Duration,
        mut done: impl FnMut(&TraceEvent) -> bool,
    ) {
        let leader = self.attempt.pair.cluster.node(self.victim).0;
        let [first, second] = self.followers;
        let sim = &mut self.attempt.pair.cluster.sim;
        let limit = sim.now() + STEP;
        let (mut seen, mut until) = (sim.trace_len(), None);
        while until.is_none_or(|until| sim.now() < until) {
            assert!(sim.now() < limit, "seed {}: no answer to keep", sim.seed());
            // A frame is under way for a millisecond at least, so none slips by.
            sim.run_for(FINE);
            sim.hold_frames(first, leader);
            sim.hold_frames(second, leader);
            if cut {
                sim.hold_frames(leader, first);
            }
            let fresh = sim.trace_from(seen);
            seen += fresh.len();
            if until.is_none() && fresh.iter().any(|record| done(&record.event)) {
                until = Some(sim.now() + more);
            }
        }
    }

    /// Sends the abort, and brings its commit and the three requests to the leader in the order that
    /// the module tells. Then steps on to the abort's record on the leader, or for `most` steps. The
    /// steps, and the abort's index if its record came.
    fn around_the_commit(&mut self, most: Option<u64>) -> (u64, Option<u64>) {
        let [busy, put, question] = self.kept;
        let [first, second] = self.followers;
        let begun = self.attempt.begun;
        self.attempt.pair.send(LEFT, aborts(begun));
        let mut logs = 0;
        self.keep_answers(false, FINE * 2, |event| {
            logs += u64::from(matches!(event, TraceEvent::RaftAppend { range: LEFT, .. }));
            logs == NODES
        });
        self.release(question);
        self.keep_answers(true, LANDS + FINE, |_| true);
        self.release(busy);
        self.attempt.pair.run_for(BUSY);
        self.release(first);
        self.attempt.pair.run_for(BEHIND);
        self.release(put);
        self.attempt.pair.run_for(BEHIND);
        self.release(second);
        let node = self.attempt.pair.cluster.node(self.victim).0;
        let sim = &mut self.attempt.pair.cluster.sim;
        let limit = sim.now() + STEP;
        let (mut steps, mut seen) = (0, sim.trace_len());
        while most.is_none_or(|most| steps < most) {
            assert!(sim.now() < limit, "seed {}: no abort", sim.seed());
            steps += sim.run_steps(1);
            // No follower hears of the commit before the crash.
            sim.hold_frames(node, first);
            sim.hold_frames(node, second);
            let fresh = sim.trace_from(seen);
            seen += fresh.len();
            let index = fresh
                .iter()
                .filter(|record| record.node == Some(node))
                .find_map(|record| Entry::Abort.recorded_by(&record.event));
            if index.is_some() {
                return (steps, index);
            }
        }
        (steps, None)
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

/// Asks L's leader how the attempt stands until the answer is that it was given up.
fn ask_until_told(attempt: &mut Attempt) {
    let limit = attempt.pair.cluster.sim.now() + STEP;
    loop {
        let sim = &attempt.pair.cluster.sim;
        assert!(sim.now() < limit, "seed {}: never told", sim.seed());
        let leader = raft::server_addr(leader_of_range(sim, LEFT));
        let question = Command::MergeStatus {
            left: LEFT,
            begun: attempt.begun,
        };
        let (_, answer) = attempt.pair.cluster.send_at(LEFT, question, leader);
        attempt.pair.run_for(AGAIN);
        if given_up(&answer) {
            return;
        }
    }
}

/// What a run left whose leader crashed between the abort's batch and its record.
pub struct Told {
    /// The run.
    pub run: Report,
    /// Whether the question was answered with the abort all the same.
    pub early: bool,
    /// Whether L's core went on between the abort's batch and its record, and so with the question.
    pub between: bool,
}

/// One attempt whose abort is asked about as its leader writes it, and the leader crashes between
/// the abort's batch and its record. Whoever asked frees [`RIGHT`] as soon as it is told.
#[must_use]
pub fn asked_as_it_aborts(seed: u64) -> Told {
    let (steps, index) = Ready::new(seed).around_the_commit(None);
    let index = index.expect("it ran until the record");
    let mut ready = Ready::new(seed);
    let from = ready.attempt.pair.cluster.sim.trace_len();
    ready.around_the_commit(Some(steps - 1));
    let Ready {
        mut attempt,
        victim,
        followers,
        answer,
        ..
    } = ready;
    let crashed = attempt.pair.cluster.sim.now();
    let node = attempt.pair.cluster.node(victim).0;
    // The put to L stands behind the abort, and is in the trace once L's core goes on.
    let since = attempt.pair.cluster.sim.trace_from(from);
    let between = since.iter().any(|record| {
        record.node == Some(node)
            && matches!(&record.event, TraceEvent::RaftAppend { range: LEFT, index: at, .. }
                if *at > index)
    });
    attempt.pair.cluster.sim.crash(node);
    // An answer that has left the node still arrives.
    let sim = &mut attempt.pair.cluster.sim;
    while sim.now() < crashed + LANDS {
        sim.run_for(FINE);
        for follower in followers {
            sim.hold_frames(node, follower);
        }
    }
    let early = given_up(&answer);
    if early {
        let free = unfreezes(attempt.begun, attempt.frozen);
        attempt.pair.send(RIGHT, free);
    }
    let crash = Crash {
        entry: Entry::Abort,
        moment: Moment::Synced,
        place: Place::LeadsLeft,
        down: Duration::from_millis(200),
    };
    attempt.pair.run_for(crash.down - LANDS);
    attempt.comes_back(crash, victim, index);
    attempt.settles(Entry::Abort, index, from, victim, crashed);
    if !early {
        ask_until_told(&mut attempt);
        attempt.take(Entry::Unfreeze);
    }
    attempt.pair.run_for(Duration::from_secs(2));
    Told {
        run: attempt.pair.end(),
        early,
        between,
    }
}

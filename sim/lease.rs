//! What a leader's lease rests on (RAFT.md §1, D-215): a follower that has heard its leader
//! votes for nobody else for one shortest election timeout. Three shapes in which something can
//! lift that promise while the lease still counts on it. They run on one group or on the node
//! ([`Cluster`]), where they are about its first user range.
//!
//! 1. **[`hand_over`].** The leader hands over. As soon as the server that it asked stands, it
//!    is cut off with a client. The new leader answers a write, and then that client reads at
//!    the old one (#361).
//! 2. **[`restart`].** One follower hears the leader no more, and asks for a pre-vote. While its
//!    question is under way to the other follower, that one restarts, and the leader is cut off
//!    with a client. The rest is as above (#362).
//! 3. **[`lost_hand_over`].** The leader hands over, and the server that it asked is cut off as
//!    soon as it stands, so its election is lost. The leader goes on, and crashes. Then the
//!    server that lost may stand again, and nobody has asked it to (#361).
//!
//! A message takes one to five milliseconds, and none is lost but at a cut. The disks take no
//! time, so a server that restarts is back long before its promise has run out. Every clock is
//! within a third of the bound that the lease assumes.
//!
//! [`promises`] reads any trace for what a lease needs, whether or not somebody read a stale
//! value: no server votes within its promise, and no vote request has the mark of a hand-over
//! that no leader asked for.
// D-215

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{ClientOp, Environment, Instant, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::client::Request;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::message::Message;
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;
use moirae_sched::Policy;

use crate::lin::History;
use crate::raft::{
    self, Cluster, DRIFT_BOUND_PPM, Run, SERVERS, Scripted, SharedStats, TICK, messages_of,
    node_of_server, server_addr,
};

/// How often the driver looks for a record: less than the least delay, so that a cut made at a
/// record finds every message of that step still under way.
const LOOK: Duration = Duration::from_micros(250);
/// How long the driver waits for a record before the run is no shape at all.
const PATIENCE: Duration = Duration::from_secs(2);
/// How long the servers elect a leader, and its lease comes to hold, before a shape begins. The
/// drift guard trusts a follower after two windows of 400 ms.
const WARMUP: Duration = Duration::from_millis(1500);
/// How long the server whose election is lost stays cut off: longer than any election timeout.
const LOST: Duration = Duration::from_millis(300);
/// How long the old leader stays cut off after the last read there.
const CUT: Duration = Duration::from_millis(400);
/// How long the run goes on after its last fault.
const SETTLE: Duration = Duration::from_millis(1500);
/// The operator's process id.
const OPERATOR: u64 = 99 << 32;
/// The key that every shape writes and reads. On the node it is the first user range's.
const KEY: &[u8] = b"k0";

/// One run of a shape.
#[derive(Debug)]
pub struct Report {
    /// The leader whose lease the shape is about.
    pub old: u64,
    /// The server that asks for votes: the one that the leader asked, or the follower that hears
    /// the leader no more.
    pub asker: u64,
    /// The other follower, which votes.
    pub voter: u64,
    /// The range that the shape is about.
    pub range: u64,
    /// The place among the records where the shape begins.
    began: usize,
    /// The run as the raft sweep reads one, with its checks ([`raft::Report::check`]).
    pub checked: raft::Report,
}

impl Report {
    /// Every check of the raft sweep, and then what a lease needs ([`promises`]).
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<Promises, String> {
        self.checked.check()?;
        self.promises()
    }

    /// [`promises`] over the run.
    ///
    /// # Errors
    ///
    /// The first vote or vote request that should not be, with the seed.
    pub fn promises(&self) -> Result<Promises, String> {
        promises(&self.checked.records, &self.checked.schedule.drifts)
            .map_err(|why| format!("seed {}: {why}", self.checked.seed))
    }

    /// The records of the shape itself.
    fn shape(&self) -> impl Iterator<Item = &TraceRecord> {
        self.checked.records[self.began..].iter()
    }

    /// How many reads the old leader served since the shape began, by its lease and by a round.
    #[must_use]
    pub fn reads_at_old(&self) -> (usize, usize) {
        let mut reads = (0, 0);
        for record in self.shape() {
            if let TraceEvent::RaftRead {
                server,
                range,
                lease,
                ..
            } = record.event
                && (server, range) == (self.old, self.range)
            {
                *(if lease { &mut reads.0 } else { &mut reads.1 }) += 1;
            }
        }
        reads
    }

    /// What the voter said to each pre-vote since the shape began.
    #[must_use]
    pub fn pre_votes(&self) -> Vec<bool> {
        self.shape()
            .filter_map(|record| match record.event {
                TraceEvent::RaftVote {
                    server,
                    range,
                    granted,
                    pre: true,
                    ..
                } if (server, range) == (self.voter, self.range) => Some(granted),
                _ => None,
            })
            .collect()
    }

    /// The terms in which the asker stood since the shape began.
    #[must_use]
    pub fn stood(&self) -> Vec<u64> {
        self.shape()
            .filter_map(|record| match record.event {
                TraceEvent::RaftTerm {
                    server,
                    range,
                    term,
                    role: "candidate",
                    ..
                } if (server, range) == (self.asker, self.range) => Some(term),
                _ => None,
            })
            .collect()
    }
}

/// The run while it is driven.
struct Stage {
    sim: Sim,
    cluster: Cluster,
    variants: Variants,
    drifts: Vec<i64>,
    range: u64,
    old: u64,
    asker: u64,
    voter: u64,
    /// The client that stays beside the old leader.
    beside: NodeId,
    /// The client that stays beside the others.
    away: NodeId,
    operator: NodeId,
    began: usize,
    /// The next record to look at.
    next: usize,
    isolations: Vec<(u64, Instant, Instant)>,
    /// How many calls the clients have made, each as a client of its own.
    calls: u64,
    stats: SharedStats,
}

impl Stage {
    /// Three servers that have elected a leader, whose lease holds and whose log everybody has.
    fn new(cluster: Cluster, seed: u64, variants: Variants) -> Self {
        let mut config = SimConfig::new(seed);
        config.net.delay_max = Duration::from_millis(5);
        // No task starves, so a shape takes as long as its messages do.
        config.policy = Some(Policy::Uniform);
        let mut sim = Sim::with_panic_decoder(config, &ananke_raft::message::studio);
        let mut dice = moirae_sched::stream(seed, "lease");
        let mut within = |bound: u64| {
            let magnitude = i64::try_from(dice.below(bound + 1)).expect("small");
            if dice.below(2) == 0 {
                magnitude
            } else {
                -magnitude
            }
        };
        let drifts: Vec<i64> = (0..SERVERS).map(|_| within(DRIFT_BOUND_PPM / 3)).collect();
        for &drift in &drifts {
            sim.add_node_with_clock(within(50_000_000), drift);
        }
        let [beside, away, operator] = [(); 3].map(|()| sim.add_node());
        for id in 1..=SERVERS {
            cluster.spawn(
                &sim,
                id,
                variants,
                NodeVariants::correct(),
                RangeVariants::correct(),
            );
        }
        sim.run_for(WARMUP);
        let range = cluster.ranges()[0];
        let old = raft::leader_of_range(&sim, range);
        let mut others: Vec<u64> = (1..=SERVERS).filter(|&id| id != old).collect();
        if dice.below(2) == 0 {
            others.reverse();
        }
        let next = sim.trace_len();
        let mut stage = Self {
            sim,
            cluster,
            variants,
            drifts,
            range,
            old,
            asker: others[0],
            voter: others[1],
            beside,
            away,
            operator,
            began: next,
            next,
            isolations: Vec::new(),
            calls: 0,
            stats: SharedStats::default(),
        };
        stage.write(beside, old, "a");
        stage.sim.run_for(Duration::from_millis(100));
        stage.began = stage.sim.trace_len();
        stage
    }

    /// A client on `node` makes one call, to `server` first, under the rules of the sweeps'
    /// clients. The number of its process.
    fn call(&mut self, node: NodeId, server: u64, op: ClientOp) -> u64 {
        self.calls += 1;
        let who = (self.calls, SERVERS);
        let (cluster, stats) = (self.cluster, self.stats.clone());
        let script = vec![Scripted {
            op,
            first: Some(server),
        }];
        let env = self.sim.env(node);
        env.clone().spawn(
            "client",
            raft::client_with(
                cluster,
                env,
                who,
                stats,
                RangeVariants::correct(),
                cluster.client_keys(),
                // The third client's cache is the configuration's.
                cluster.initial_cache(3),
                Some(script),
            ),
        );
        self.calls << 32
    }

    /// A client on `node` writes `value` at `server`, and has its answer.
    fn write(&mut self, node: NodeId, server: u64, value: &'static str) {
        let op = ClientOp::Put {
            key: Bytes::from_static(KEY),
            value: Bytes::from_static(value.as_bytes()),
        };
        let writer = self.call(node, server, op);
        self.until(
            "the write has no answer",
            |event| matches!(event, TraceEvent::ClientReturn { client, .. } if *client == writer),
        );
    }

    /// The client beside the old leader reads there.
    fn read(&mut self) {
        let key = Bytes::from_static(KEY);
        self.call(self.beside, self.old, ClientOp::Get { key });
    }

    /// The first event from here on that `is` names, for which the run goes on if it must.
    fn until(&mut self, why: &str, is: impl Fn(&TraceEvent) -> bool) -> TraceEvent {
        let deadline = self.sim.now() + PATIENCE;
        loop {
            let fresh = self.sim.trace_from(self.next);
            if let Some(at) = fresh.iter().position(|record| is(&record.event)) {
                self.next += at + 1;
                return fresh[at].event.clone();
            }
            self.next += fresh.len();
            assert!(self.sim.now() < deadline, "seed {}: {why}", self.sim.seed());
            self.sim.run_for(LOOK);
        }
    }

    /// The operator asks the old leader to hand over to the asker, which stands at once.
    fn asker_is_asked(&mut self) {
        let (cluster, range, old, to) = (self.cluster, self.range, self.old, self.asker);
        let env = self.sim.env(self.operator);
        env.clone().spawn("operator", async move {
            let Ok(socket) = env.net().bind(raft::admin_addr(1)).await else {
                return;
            };
            let request = Request {
                client: OPERATOR,
                seq: 1,
                command: Command::Transfer { to },
            };
            let request = cluster.encode(range, FIRST_GENERATION, request);
            let _ = socket.send(server_addr(old), request).await;
        });
        self.until("the server that was asked does not stand", |event| {
            matches!(event, TraceEvent::RaftTerm { server, range: of, role: "candidate", .. }
                if (*server, *of) == (to, range))
        });
    }

    /// The leader that is elected next, in a later term than the old one's.
    fn next_leader(&mut self) -> u64 {
        let (old, range) = (self.old, self.range);
        let event = self.until("nobody is elected", |event| {
            matches!(event, TraceEvent::RaftLeader { server, range: of, .. }
                if *server != old && *of == range)
        });
        let TraceEvent::RaftLeader { server, .. } = event else {
            unreachable!("found by its event");
        };
        server
    }

    /// Cuts the servers of `these`, and the nodes with them, off from everybody else.
    fn cut(&mut self, server: u64, with: &[NodeId]) -> (u64, Instant) {
        let side: Vec<NodeId> = [&[node_of_server(server)], with].concat();
        let rest: Vec<NodeId> = (1..=SERVERS)
            .map(node_of_server)
            .chain([self.beside, self.away, self.operator])
            .filter(|node| !side.contains(node))
            .collect();
        self.sim.partition(&side, &rest);
        (server, self.sim.now())
    }

    fn heal(&mut self, (server, from): (u64, Instant)) {
        self.sim.heal();
        self.isolations.push((server, from, self.sim.now()));
    }

    /// `server`'s process ends.
    fn crash(&mut self, server: u64) {
        self.sim.crash(node_of_server(server));
    }

    /// `server` starts again on its disk.
    fn start_again(&mut self, server: u64) {
        self.sim.restart(node_of_server(server));
        self.cluster.spawn(
            &self.sim,
            server,
            self.variants,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
    }

    /// The others have a leader behind the old one's back, which answers a write, and the old
    /// one is asked for a read. A while later the cut ends.
    fn behind_its_back(&mut self, cut: (u64, Instant)) {
        let new = self.next_leader();
        self.write(self.away, new, "b");
        self.read();
        self.sim.run_for(CUT);
        self.heal(cut);
    }

    /// The faults are over, and the group must serve again.
    fn end(mut self) -> Report {
        let last_heal = self.sim.now();
        let leader = raft::leader_of_range(&self.sim, self.range);
        self.write(self.away, leader, "c");
        self.sim.run_for(SETTLE);
        let records = self.sim.trace();
        let clients = self.stats.lock().unwrap().clone();
        let mut checked = raft::Report::over_a_run(Run {
            seed: self.sim.seed(),
            variants: self.variants,
            policy: self.sim.policy(),
            header: self.sim.run_header(),
            last_heal,
            ended: self.sim.now(),
            isolations: self.isolations,
            history: History::from_trace(&records),
            clients,
            ranges: self.cluster.hosted(),
            key_range: self.cluster.key_range(),
            stopped: None,
            records,
        });
        checked.cluster = self.cluster;
        checked.schedule.drifts = self.drifts;
        Report {
            old: self.old,
            asker: self.asker,
            voter: self.voter,
            range: self.range,
            began: self.began,
            checked,
        }
    }
}

/// Shape 1: a read at a leader that handed over, once its successor has answered a write.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn hand_over(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into());
    stage.asker_is_asked();
    let cut = stage.cut(stage.old, &[stage.beside]);
    stage.behind_its_back(cut);
    stage.end()
}

/// Shape 2: a read at a leader one of whose followers has restarted, once the other one has been
/// elected and has answered a write. The first read is asked at the cut, and its lease serves it.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn restart(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into());
    let (range, voter) = (stage.range, server_addr(stage.voter));
    let [old, asker] = [stage.old, stage.asker].map(node_of_server);
    stage.sim.block(old, asker);
    stage.until("the follower goes on without a leader", |event| {
        let TraceEvent::MessageSent { to, payload, .. } = event else {
            return false;
        };
        *to == voter
            && messages_of(payload)
                .iter()
                .any(|(of, message)| *of == range && matches!(message, Message::PreVote { .. }))
    });
    stage.sim.heal();
    let cut = stage.cut(stage.old, &[stage.beside]);
    stage.crash(stage.voter);
    stage.start_again(stage.voter);
    stage.read();
    stage.behind_its_back(cut);
    stage.end()
}

/// Shape 3: the server whose election the leader asked for loses it, and later nobody leads. The
/// old leader is read in between, when its lease is gone and it is still in office.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn lost_hand_over(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into());
    stage.asker_is_asked();
    let cut = stage.cut(stage.asker, &[]);
    stage.sim.run_for(LOST);
    stage.read();
    stage.sim.run_for(LOST);
    stage.crash(stage.old);
    stage.heal(cut);
    let new = stage.next_leader();
    stage.write(stage.away, new, "b");
    stage.start_again(stage.old);
    stage.end()
}

/// How much of what a lease needs a trace had to show.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Promises {
    /// Answers to a leader that promise it to vote for nobody else.
    pub made: usize,
    /// Votes and pre-votes refused within a promise.
    pub kept: usize,
    /// Vote requests with the mark of a hand-over.
    pub marked: usize,
}

/// A promise of one replica.
struct Promise {
    leader: u64,
    term: u64,
    /// When the answer that made it was sent.
    made: Instant,
    /// When a lease that counts on it has ended at the latest, by the clock of the server that
    /// made it.
    until: Instant,
}

/// Reads a trace for what a lease needs (RAFT.md §1, D-215): no replica stands or votes in a
/// later term, or grants a pre-vote for one, within its promise, and no vote request has a mark
/// that no leader asked for. A promise runs for the lease's span from the moment at which the
/// leader sent what the follower answered. It outlives the follower's process. It ends when that
/// leader hands over, since its lease does.
///
/// `drifts` are the servers' clock rates, in parts per million, and a server that is not among
/// them has none. A leader whose clock is off by more than the bound has no lease, but its
/// followers keep their promises by their own clocks all the same.
///
/// # Errors
///
/// The first vote or vote request that should not be.
// D-215
pub fn promises(records: &[TraceRecord], drifts: &[i64]) -> Result<Promises, String> {
    let config = RaftConfig {
        tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
        drift_bound_ppm: DRIFT_BOUND_PPM,
        ..RaftConfig::default()
    };
    let span = config.lease_span_nanos();
    let lasts = |server: u64| {
        let place = usize::try_from(server - 1).expect("small");
        let rate = 1_000_000 + drifts.get(place).copied().unwrap_or(0);
        Duration::from_nanos(span * 1_000_000 / u64::try_from(rate).expect("a clock that runs"))
    };
    let server_of = |addr: SocketAddr| match addr.ip() {
        IpAddr::V4(ip) => match ip.octets() {
            [10, 0, 0, id] => Some(u64::from(id)),
            _ => None,
        },
        IpAddr::V6(_) => None,
    };
    let mut told = Promises::default();
    // Who was asked to stand, for which range and in which term, and the leaders that asked.
    let mut asked = BTreeSet::new();
    let mut handed_over = BTreeSet::new();
    // When a leader sent what, by its own clock's reading, which the answer carries back.
    let mut sent = BTreeMap::new();
    let mut promises: BTreeMap<(u64, u64), Promise> = BTreeMap::new();
    for record in records {
        let (server, range, term, candidate, granted) = match &record.event {
            TraceEvent::MessageSent {
                from, to, payload, ..
            } => {
                let (Some(from), Some(to)) = (server_of(*from), server_of(*to)) else {
                    continue;
                };
                for (range, message) in messages_of(payload) {
                    match message {
                        Message::TimeoutNow { term } => {
                            asked.insert((range, to, term + 1));
                            handed_over.insert((range, from, term));
                        }
                        Message::RequestVote {
                            term,
                            transfer: true,
                            ..
                        } => {
                            if !asked.contains(&(range, from, term)) {
                                return Err(format!(
                                    "hand-over: server {from} asks for a vote of range {range} \
                                     in term {term} with the mark of a hand-over, and no leader \
                                     asked it to stand in that term"
                                ));
                            }
                            told.marked += 1;
                        }
                        Message::AppendEntries {
                            term, sent: clock, ..
                        } => {
                            sent.insert((range, from, clock), (term, record.at));
                        }
                        Message::AppendEntriesResponse { term, echo, .. } if echo != 0 => {
                            let Some(&(of, at)) = sent.get(&(range, to, echo)) else {
                                continue;
                            };
                            let until = at + lasts(from);
                            let last = promises.get(&(range, from));
                            if of == term && last.is_none_or(|last| last.until < until) {
                                told.made += 1;
                                let promise = Promise {
                                    leader: to,
                                    term,
                                    made: record.at,
                                    until,
                                };
                                promises.insert((range, from), promise);
                            }
                        }
                        _ => {}
                    }
                }
                continue;
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted,
                ..
            } => (*server, *range, *term, *candidate, *granted),
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role: "candidate",
                ..
            } => (*server, *range, *term, *server, true),
            _ => continue,
        };
        let Some(promise) = promises.get(&(range, server)) else {
            continue;
        };
        let within = promise.made <= record.decided && record.decided < promise.until;
        let lease_ended = handed_over.contains(&(range, promise.leader, promise.term));
        if !within || lease_ended || term <= promise.term {
            continue;
        }
        if granted {
            return Err(format!(
                "a lease's promise: server {server} is for server {candidate} in term {term} of \
                 range {range} at {:?}, and it promised server {}, the leader of term {}, to \
                 vote for nobody else until {:?}",
                record.decided, promise.leader, promise.term, promise.until
            ));
        }
        told.kept += 1;
    }
    Ok(told)
}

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
    /// Every check of the raft sweep, and then what a lease needs ([`promises_kept`]).
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        self.checked.check()?;
        self.promises()
    }

    /// [`promises_kept`] over the run.
    ///
    /// # Errors
    ///
    /// The first vote or vote request that should not be, with the seed.
    pub fn promises(&self) -> Result<(), String> {
        let run = &self.checked;
        promises_kept(run.seed, &run.records, &run.schedule.drifts)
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
        Self::slow(cluster, seed, variants, 5)
    }

    /// VERIFY ONLY: the same, on a network that takes up to `ms` for a message.
    fn slow(cluster: Cluster, seed: u64, variants: Variants, ms: u64) -> Self {
        let mut config = SimConfig::new(seed);
        config.net.delay_max = Duration::from_millis(ms);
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
        assert!(
            stage.write_somehow(beside, old, "a"),
            "seed {seed}: no first write"
        );
        stage.sim.run_for(Duration::from_millis(100));
        stage.next = stage.sim.trace_len();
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

    /// VERIFY ONLY: whether a write has an answer within five calls of two seconds each.
    fn write_somehow(&mut self, node: NodeId, server: u64, value: &'static str) -> bool {
        for _ in 0..5 {
            let op = ClientOp::Put {
                key: Bytes::from_static(KEY),
                value: Bytes::from_static(value.as_bytes()),
            };
            let from = self.sim.trace_len();
            let writer = self.call(node, server, op);
            for _ in 0..200 {
                self.sim.run_for(Duration::from_millis(10));
                let answered = |record: &TraceRecord| matches!(&record.event, TraceEvent::ClientReturn { client, .. } if *client == writer);
                if self.sim.trace_from(from).iter().any(answered) {
                    return true;
                }
            }
        }
        false
    }

    /// VERIFY ONLY: each server's last term and last voters.
    fn describe(&self) -> String {
        let mut last: BTreeMap<(u64, &'static str), String> = BTreeMap::new();
        for record in &self.sim.trace() {
            match &record.event {
                TraceEvent::RaftTerm {
                    server,
                    range,
                    term,
                    role,
                    ..
                } if *range == self.range => {
                    last.insert(
                        (*server, "a role"),
                        format!("{role} in {term} at {:?}", record.at),
                    );
                }
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    new,
                    joint,
                    ..
                } if *range == self.range => {
                    last.insert(
                        (*server, "voters"),
                        format!("{old:?} {new:?} joint {joint} at index {index}"),
                    );
                }
                _ => {}
            }
        }
        format!("old {} asked {}: {last:?}", self.old, self.asker)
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

    /// VERIFY ONLY. The faults are over, and the group must serve again.
    fn end_somehow(mut self) -> Report {
        let last_heal = self.sim.now();
        let leader = raft::leader_of_range(&self.sim, self.range);
        assert!(self.write_somehow(self.away, leader, "c"), "no last write");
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

/// VERIFY ONLY: what a race of a hand-over and a change of the voters came to.
#[derive(Debug)]
pub struct Raced {
    /// Reads that clients asked for, and those that had an answer.
    pub asked: usize,
    /// See `asked`.
    pub answered: usize,
    /// Whether the old leader sent `TimeoutNow`, whether it was the only voter for a while
    /// after that, and whether somebody else was elected before the others came back.
    pub handed_over: bool,
    /// See `handed_over`.
    pub alone: bool,
    /// See `handed_over`.
    pub deposed: bool,
    /// Reads that the old leader served by its lease in the term of its hand-over, after it.
    pub by_its_lease: usize,
    /// Whether the others were voters again in the end.
    pub back: bool,
    /// How the servers are, if they answer no write in the end.
    pub stands: Option<String>,
    /// What happened, if a read has no answer.
    pub told: Vec<String>,
    /// The run with its checks.
    pub report: Option<Report>,
}

/// VERIFY ONLY. The operator asks the old leader to hand over, and up to 40 ms later to be the
/// only voter. A message takes up to `slow` ms, and with `cut` what the asked server sends is
/// lost for a while as well. Clients read and write at the old leader all the time. Later the
/// others come back as voters.
///
/// # Panics
///
/// If the group answers no write in the end.
#[must_use]
pub fn raced(
    cluster: Cluster,
    seed: u64,
    variants: impl Into<Variants>,
    slow: u64,
    cut: bool,
) -> Raced {
    let mut stage = Stage::slow(cluster, seed, variants.into(), slow);
    let mut dice = moirae_sched::stream(seed, "verify-raced");
    let (old, range) = (stage.old, stage.range);
    let from = stage.sim.trace_len();
    let mut readers = BTreeSet::new();
    let ask = |stage: &mut Stage, readers: &mut BTreeSet<u64>, turn: u64| {
        let key = Bytes::from_static(KEY);
        let node = stage.beside;
        readers.insert(stage.call(node, old, ClientOp::Get { key: key.clone() }));
        if turn % 4 == 3 {
            let value = Bytes::from(turn.to_string());
            let node = stage.away;
            stage.call(node, old, ClientOp::Put { key, value });
        }
    };
    stage.operator_asks(1, Command::Transfer { to: stage.asker });
    if cut {
        // The hand-over's vote requests are lost, and so is all that the asked server says.
        let [asker, voter] = [stage.asker, stage.voter].map(node_of_server);
        stage.sim.block(asker, node_of_server(old));
        stage.sim.block(asker, voter);
    }
    stage.sim.run_for(Duration::from_millis(dice.below(40)));
    stage.operator_asks(2, Command::Change { voters: vec![old] });
    for turn in 0..24 {
        ask(&mut stage, &mut readers, turn);
        stage.sim.run_for(Duration::from_millis(5 + dice.below(25)));
        if cut && turn == 16 {
            stage.sim.heal();
        }
    }
    let middle = stage.sim.trace_len();
    let all: Vec<u64> = (1..=SERVERS).collect();
    stage.operator_asks(
        3,
        Command::Change {
            voters: all.clone(),
        },
    );
    for turn in 24..44 {
        ask(&mut stage, &mut readers, turn);
        stage.sim.run_for(Duration::from_millis(5 + dice.below(25)));
    }
    stage.sim.run_for(Duration::from_secs(2));
    let records = stage.sim.trace_from(from).to_vec();
    let answered = records
        .iter()
        .filter(|record| {
            matches!(&record.event, TraceEvent::ClientReturn { client, .. }
                if readers.contains(client))
        })
        .count();
    let (mut handed_over, mut alone, mut deposed, mut back) = (false, false, false, false);
    let mut by_its_lease = 0;
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RaftTransfer {
                server, range: of, ..
            } if (*server, *of) == (old, range) => {
                handed_over = true;
            }
            TraceEvent::RaftConfig {
                server,
                range: of,
                joint: false,
                old: voters,
                ..
            } if (*server, *of) == (old, range) => {
                alone |= handed_over && !deposed && *voters == [old];
                back |= *voters == all;
            }
            TraceEvent::RaftLeader {
                server, range: of, ..
            } if *of == range && *server != old && at + from < middle => {
                deposed = true;
            }
            TraceEvent::RaftRead {
                server,
                range: of,
                lease: true,
                ..
            } if (*server, *of) == (old, range) && handed_over && !deposed => {
                by_its_lease += 1;
            }
            _ => {}
        }
    }
    let mut raced = Raced {
        asked: readers.len(),
        answered,
        handed_over,
        alone,
        deposed,
        by_its_lease,
        back,
        stands: None,
        told: Vec::new(),
        report: None,
    };
    if raced.answered < raced.asked {
        let returned: BTreeSet<u64> = records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::ClientReturn { client, .. } => Some(*client),
                _ => None,
            })
            .collect();
        for record in &records {
            let said = match &record.event {
                TraceEvent::ClientInvoke { client, .. }
                    if readers.contains(client) && !returned.contains(client) =>
                {
                    format!("read {} is asked and has no answer", client >> 32)
                }
                TraceEvent::RaftTerm {
                    server,
                    range: of,
                    term,
                    role,
                    ..
                } if *of == range => {
                    format!("{server} is {role} in {term}")
                }
                TraceEvent::RaftTransfer {
                    server,
                    range: of,
                    to,
                } if *of == range => {
                    format!("{server} hands over to {to}")
                }
                TraceEvent::RaftQuorumLost {
                    server, range: of, ..
                } if *of == range => {
                    format!("{server} has lost its quorum")
                }
                TraceEvent::RaftConfig {
                    server,
                    range: of,
                    index,
                    old,
                    new,
                    ..
                } if *of == range => {
                    format!("{server} has voters {old:?} new {new:?} at {index}")
                }
                TraceEvent::RaftRead {
                    server,
                    range: of,
                    lease,
                    ..
                } if *of == range => {
                    format!("{server} serves a read, lease {lease}")
                }
                _ => continue,
            };
            raced.told.push(format!("{:?} {said}", record.at));
        }
    }
    let (away, leader) = (stage.away, raft::leader_of_range(&stage.sim, range));
    if stage.write_somehow(away, leader, "z") {
        raced.report = Some(stage.end_somehow());
    } else {
        raced.stands = Some(stage.describe());
    }
    raced
}

/// What the verification's shape saw at a leader that is alone in its group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Alone {
    /// Reads that clients asked for while nobody wrote, those that had an answer in time, and
    /// those that the leader served at all.
    pub asked: usize,
    /// See `asked`.
    pub answered: usize,
    /// See `asked`.
    pub served: usize,
    /// Reads that the leader had served a while after somebody wrote.
    pub served_after_a_write: usize,
    /// Whether the first leader was still in office in the end.
    pub still_leads: bool,
}

impl Stage {
    /// The operator sends one command for the shape's range to the old leader.
    fn operator_asks(&mut self, seq: u64, command: Command) {
        let (cluster, range, old) = (self.cluster, self.range, self.old);
        let env = self.sim.env(self.operator);
        env.clone().spawn("operator", async move {
            let Ok(socket) = env.net().bind(raft::admin_addr(seq)).await else {
                return;
            };
            let request = Request {
                client: OPERATOR,
                seq,
                command,
            };
            let request = cluster.encode(range, FIRST_GENERATION, request);
            let _ = socket.send(server_addr(old), request).await;
        });
    }

    /// How many reads the old leader has served since record `from`.
    fn served_since(&self, from: usize) -> usize {
        self.sim
            .trace_from(from)
            .iter()
            .filter(|record| {
                matches!(record.event, TraceEvent::RaftRead { server, range, .. }
                    if (server, range) == (self.old, self.range))
            })
            .count()
    }
}

/// The verification's shape. With `hands_over` the leader is asked to hand over, and its message
/// is lost. Then the operator takes the two others out of the group. Clients read at the leader,
/// one after another and a hundred milliseconds apart, while nobody writes; then one writes.
///
/// # Panics
///
/// If a step of the shape does not happen.
#[must_use]
pub fn alone(
    cluster: Cluster,
    seed: u64,
    variants: impl Into<Variants>,
    hands_over: bool,
) -> Alone {
    let mut stage = Stage::new(cluster, seed, variants.into());
    let (old, range) = (stage.old, stage.range);
    if hands_over {
        let [from, to] = [stage.old, stage.asker].map(node_of_server);
        stage.sim.block(from, to);
        stage.operator_asks(1, Command::Transfer { to: stage.asker });
        stage.until("no hand-over", |event| {
            matches!(event, TraceEvent::RaftTransfer { server, range: of, .. }
                if (*server, *of) == (old, range))
        });
        stage.sim.run_for(Duration::from_millis(1));
        stage.sim.heal();
    }
    stage.operator_asks(2, Command::Change { voters: vec![old] });
    stage.until("the others are not taken out", |event| {
        matches!(event, TraceEvent::RaftConfig { server, range: of, joint: false, old: voters, .. }
            if (*server, *of) == (old, range) && voters == &[old])
    });
    stage.sim.run_for(Duration::from_millis(300));
    let from = stage.sim.trace_len();
    let mut readers = BTreeSet::new();
    for _ in 0..20 {
        let key = Bytes::from_static(KEY);
        let node = stage.beside;
        readers.insert(stage.call(node, old, ClientOp::Get { key }));
        stage.sim.run_for(Duration::from_millis(100));
    }
    stage.sim.run_for(Duration::from_secs(1));
    let answered = stage
        .sim
        .trace_from(from)
        .iter()
        .filter(|record| {
            matches!(&record.event, TraceEvent::ClientReturn { client, .. }
                if readers.contains(client))
        })
        .count();
    let served = stage.served_since(from);
    stage.write(stage.away, old, "z");
    stage.sim.run_for(Duration::from_millis(500));
    Alone {
        asked: readers.len(),
        answered,
        served,
        served_after_a_write: stage.served_since(from),
        still_leads: raft::leader_of_range(&stage.sim, range) == old,
    }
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
/// leader sent what the follower answered, and it outlives the follower's process. No lease
/// counts on it any more once that leader has handed over, or once another one is elected in a
/// later term: that election needed a majority without any promise.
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
    // The last term in which each range has had a leader.
    let mut elected: BTreeMap<u64, u64> = BTreeMap::new();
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
            TraceEvent::RaftLeader { range, term, .. } => {
                let last = elected.entry(*range).or_default();
                *last = (*last).max(*term);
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
        let lease_over = handed_over.contains(&(range, promise.leader, promise.term))
            || elected.get(&range).is_some_and(|&last| last > promise.term);
        if !within || lease_over || term <= promise.term {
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

/// [`promises`] as a check of one run. The sweeps of the correct server ask it beside their
/// own checks.
///
/// # Errors
///
/// What [`promises`] finds, with the seed, or that the run shows no promise at all, so that
/// nothing was checked.
// D-215
pub fn promises_kept(seed: u64, records: &[TraceRecord], drifts: &[i64]) -> Result<(), String> {
    match promises(records, drifts) {
        Ok(told) if told.made > 0 => Ok(()),
        Ok(told) => Err(format!("seed {seed}: no server answers a leader: {told:?}")),
        Err(why) => Err(format!("seed {seed}: {why}")),
    }
}

#[cfg(test)]
mod tests {
    //! [`promises`] on records built by hand: what breaks a promise, what keeps one, and when no
    //! lease counts on it any more.

    use ananke_env::MessageId;
    use ananke_raft::node::SINGLE_GROUP as RANGE;
    use ananke_raft::{Frame, ServerId};

    use super::*;

    fn at(ms: u64) -> Instant {
        Instant::from_nanos(ms * 1_000_000)
    }

    fn record(ms: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: at(ms),
            decided: at(ms),
            node: None,
            event,
        }
    }

    fn sent(ms: u64, from: u64, to: u64, message: Message) -> TraceRecord {
        let frame = Frame {
            from: ServerId(from),
            message,
        };
        record(
            ms,
            TraceEvent::MessageSent {
                id: MessageId::new(ms),
                from: server_addr(from),
                to: server_addr(to),
                payload: frame.encode(),
            },
        )
    }

    /// What server `server` says to server 3, which asks for its vote in `term`.
    fn vote(ms: u64, server: u64, term: u64, (granted, pre): (bool, bool)) -> TraceRecord {
        record(
            ms,
            TraceEvent::RaftVote {
                server,
                range: RANGE,
                term,
                candidate: 3,
                granted,
                pre,
            },
        )
    }

    fn elected(ms: u64, range: u64, term: u64) -> TraceRecord {
        record(
            ms,
            TraceEvent::RaftLeader {
                server: 3,
                range,
                term,
                last_index: 0,
            },
        )
    }

    fn asks(ms: u64, term: u64, transfer: bool) -> TraceRecord {
        let request = Message::RequestVote {
            term,
            last_index: 0,
            last_term: 0,
            transfer,
        };
        sent(ms, 3, 2, request)
    }

    /// Server 1 leads term 4. It sends an append at 100 ms, by its clock and in truth, and
    /// server 2 answers at 103 ms with this echo. So its promise runs to 179.9 ms by a clock
    /// without drift, and then come `rest`.
    fn promised(echo: u64, rest: &[TraceRecord]) -> Vec<TraceRecord> {
        let append = Message::AppendEntries {
            term: 4,
            prev_index: 0,
            prev_term: 0,
            entries: Vec::new(),
            commit: 0,
            sent: 100_000_000,
        };
        let answer = Message::AppendEntriesResponse {
            term: 4,
            success: true,
            prev_index: 0,
            match_index: 0,
            hint: 0,
            echo,
            local: 1,
            incarnation: 1,
            refused: false,
        };
        let mut records = vec![sent(100, 1, 2, append), sent(103, 2, 1, answer)];
        records.extend_from_slice(rest);
        records
    }

    /// What the check says of these records after the promise, on clocks without drift.
    fn of(rest: &[TraceRecord]) -> Result<Promises, String> {
        promises(&promised(100_000_000, rest), &[])
    }

    const GRANTED: (bool, bool) = (true, false);

    #[test]
    fn a_vote_within_a_promise_is_found() {
        let broken = |records: &[TraceRecord], drifts: &[i64]| {
            promises(records, drifts).is_err_and(|why| why.starts_with("a lease's promise: "))
        };
        let within = |record: TraceRecord| broken(&promised(100_000_000, &[record]), &[]);
        assert!(within(vote(179, 2, 5, GRANTED)));
        assert!(within(vote(179, 2, 5, (true, true))), "a pre-vote");
        let stands = TraceEvent::RaftTerm {
            server: 2,
            range: RANGE,
            term: 5,
            role: "candidate",
            received: None,
        };
        assert!(within(record(179, stands)), "it stands itself");

        assert!(!within(vote(180, 2, 5, GRANTED)), "it has run out");
        assert!(!within(vote(179, 2, 4, GRANTED)), "the leader's own term");
        assert!(!within(vote(179, 1, 5, GRANTED)), "another server");
        // A step's record comes once the step is durable. This one was taken before the answer.
        let mut before = vote(110, 2, 5, GRANTED);
        before.decided = at(102);
        assert!(!within(before));
        // An echo of 0 is no promise.
        assert!(!broken(&promised(0, &[vote(110, 2, 5, GRANTED)]), &[]));

        // The promise runs by the clock of the server that made it.
        let late = promised(100_000_000, &[vote(160, 2, 5, GRANTED)]);
        assert!(broken(&late, &[0, 1_000]));
        assert!(!broken(&late, &[0, 400_000]), "80 ms of a fast clock");
        assert!(broken(&late, &[400_000, 0]), "the leader's clock");
    }

    #[test]
    fn a_promise_that_is_kept_is_counted() {
        let kept = of(&[
            vote(110, 2, 5, (false, true)),
            vote(120, 2, 5, (false, false)),
            vote(190, 2, 5, (false, true)),
        ]);
        let told = Promises {
            made: 1,
            kept: 2,
            marked: 0,
        };
        assert_eq!(kept, Ok(told));
    }

    #[test]
    fn no_lease_counts_on_a_promise_after_a_hand_over_or_a_later_election() {
        let asked = |from, term| sent(110, from, 3, Message::TimeoutNow { term });
        let voted = vote(120, 2, 5, GRANTED);
        assert!(of(&[asked(1, 4), voted.clone()]).is_ok());
        assert!(of(&[asked(3, 4), voted.clone()]).is_err(), "another leader");
        assert!(of(&[asked(1, 3), voted]).is_err(), "an earlier term");

        let voted = vote(120, 2, 6, GRANTED);
        assert!(of(&[elected(110, RANGE, 5), voted.clone()]).is_ok());
        assert!(of(&[elected(110, RANGE, 4), voted.clone()]).is_err());
        assert!(of(&[elected(110, RANGE + 1, 5), voted]).is_err());
    }

    #[test]
    fn a_mark_that_no_leader_asked_for_is_found() {
        let asked = |to| sent(110, 1, to, Message::TimeoutNow { term: 4 });
        let told = Promises {
            made: 1,
            kept: 0,
            marked: 1,
        };
        assert_eq!(of(&[asked(3), asks(111, 5, true)]), Ok(told));
        let found =
            |rest: &[TraceRecord]| of(rest).is_err_and(|why| why.starts_with("hand-over: "));
        assert!(found(&[asks(111, 5, true)]), "nobody asked");
        assert!(found(&[asked(3), asks(400, 6, true)]), "the next election");
        assert!(found(&[asked(2), asks(111, 5, true)]), "it asked another");
        assert!(!found(&[asks(111, 5, false)]), "an ordinary request");
    }
}

//! What a leader's lease rests on (RAFT.md §1, D-215): a follower that has heard its leader
//! votes for nobody else for one shortest election timeout. In the first four shapes something
//! can lift that promise, or cut it short, while the lease still counts on it. In the next two a
//! leader gets an answer to an append of an earlier office of its own, which promises it nothing.
//! In the last one the promise runs out, and the leader's clock does not say so. They run on one
//! group or on the node ([`Cluster`]), where they are about its first user range.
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
//! 4. **[`late_voter`].** One follower hears the leader no more, and its process stands still. Then
//!    the other one's loop is late: its process stands still too, or it waits for a slow write
//!    ([`Late`]). Meanwhile a heartbeat comes, and waits for it. It goes on and answers, and the
//!    leader is cut off with a client. Then the first follower goes on, and asks for votes at
//!    once, since its election is long due. The rest is as above (#367).
//! 5. **[`earlier_office`].** The leader's process ends while a heartbeat to one follower stays
//!    under way. It starts again, its clock starts with it, and it is elected again. Its lease
//!    holds when the heartbeat arrives. The follower answers in the new term, and the leader is
//!    cut off with a client. The rest is as above (#374).
//! 6. **[`late_first_append`].** A new group of three with one server down. The first append of
//!    its leader stays under way until that server has lost its office and has been elected
//!    again. What it sends first in its new office is lost, and then the old append arrives. The
//!    group must commit all the same (#374).
//! 7. **[`stood_still`].** The leader is cut off with a client, and stands still. The others elect
//!    a leader, which answers a write. Then the old one goes on, and that client reads there. If
//!    its clock stood still with it, its lease has not ended. No rule of the leader helps against
//!    that, so its lease answers reads only where that is switched on (#356, D-296).
//! 8. **[`stood_still_after_a_heartbeat`].** No lease answers reads. A tick's heartbeat leaves the
//!    leader, whose machine stands still at that moment. The answer to it is late. The others elect
//!    a leader, which answers a write. Then the old one goes on, a client reads there, and the late
//!    answer comes. The clock reads what it read when the heartbeat left, and all the same that
//!    answer must not confirm the read (D-297).
//! 9. **[`read_by_its_round`].** No lease answers reads, and nothing goes wrong. A client reads at the
//!    leader. The round that begins for the read leaves at the reading at which the read came, and
//!    its answers must confirm the read all the same (D-297).
//!
//! A message takes one to five milliseconds, and none is lost but at a cut. The disks take no
//! time, but for the slow write of shape 4, so a server that restarts is back long before its
//! promise has run out. Every clock is within a third of the bound that the lease assumes. But
//! for shape 5 a clock runs on over a restart, as it does in every other scenario.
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
use ananke_raft::core::{RaftConfig, Variant, Variants};
use ananke_raft::message::Message;
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;
use moirae_sched::{Pcg32, Policy};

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
/// How long the voter of shape 4 is late: less than the shortest election timeout, so that it
/// does not ask for votes itself, and the leader does not miss its answers.
const LATE: (Duration, Duration) = (Duration::from_millis(80), Duration::from_millis(90));
/// How long the asker of shape 4 stands still before the voter is late. With the voter's time
/// that is longer than any election timeout.
const STILL: Duration = Duration::from_millis(150);
/// How long after the cut the asker of shape 4 goes on. The lease that counts on what the voter
/// has just answered runs for 45 ms more at least.
const ASKS: (Duration, Duration) = (Duration::from_millis(5), Duration::from_millis(25));
/// Longer than any message takes.
const DELIVERED: Duration = Duration::from_micros(5_500);
/// A heartbeat is sent and delivered within this time: one goes out every 20 ms.
const HEARTBEAT: Duration = Duration::from_micros(25_500);
/// How long the leader of shape 5 is in office before its heartbeat stays under way. Its first
/// process must be up for longer than the second one is until the read there.
const LONG: Duration = Duration::from_secs(2);
/// How long the group of shape 6 has for a commit. Its leader could lose its office, and be
/// elected again, ten times.
const STUCK: Duration = Duration::from_secs(5);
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
    /// the leader no more. In shape 6 it is the one that is down.
    pub asker: u64,
    /// The other follower, which votes.
    pub voter: u64,
    /// The range that the shape is about.
    pub range: u64,
    /// The client that stays beside the old leader.
    beside: NodeId,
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

    /// How many reads of any range any server served in the whole run, by its lease and by a round.
    #[must_use]
    pub fn reads(&self) -> (usize, usize) {
        let mut reads = (0, 0);
        for record in self.checked.records.iter() {
            if let TraceEvent::RaftRead { lease, .. } = record.event {
                *(if lease { &mut reads.0 } else { &mut reads.1 }) += 1;
            }
        }
        reads
    }

    /// Whether the client beside the old leader asked it for something between the end of its
    /// standstill and the end of the cut.
    #[must_use]
    pub fn asked_once_it_went_on(&self) -> bool {
        let old = node_of_server(self.old);
        self.shape()
            .skip_while(|record| record.event != TraceEvent::NodeResumed { node: old })
            .take_while(|record| !matches!(record.event, TraceEvent::PartitionHealed { .. }))
            .any(|record| {
                record.node == Some(self.beside)
                    && matches!(&record.event, TraceEvent::MessageSent { to, .. }
                        if *to == server_addr(self.old))
            })
    }

    /// How many rounds began in the run for reads that share one, as they do where no lease answers
    /// them.
    // D-297
    #[must_use]
    pub fn shared_rounds(&self) -> usize {
        let records = self.checked.records.iter();
        let begins =
            |record: &&TraceRecord| matches!(record.event, TraceEvent::RaftReadRound { .. });
        records.filter(begins).count()
    }

    /// Whether each read that the old leader served by a round since the shape began was confirmed
    /// by the round that had begun for it: it is served within the time that two messages take, ten
    /// milliseconds at most. The next heartbeat leaves at the second tick from there, which is ten
    /// milliseconds later at least, and its answer takes two messages more.
    ///
    /// # Errors
    ///
    /// The first read that waited longer, or that no round served any, with the seed.
    // D-297
    pub fn reads_by_their_rounds(&self) -> Result<(), String> {
        let (seed, there) = (self.checked.seed, (self.old, self.range));
        let (mut began, mut served) = (None, 0);
        for record in self.shape() {
            match record.event {
                TraceEvent::RaftReadRound { server, range, .. } if (server, range) == there => {
                    began = Some(record.at);
                }
                TraceEvent::RaftRead {
                    server,
                    range,
                    lease: false,
                    ..
                } if (server, range) == there => {
                    let Some(began) = began else {
                        return Err(format!("seed {seed}: a read is served and no round began"));
                    };
                    let took = record.at - began;
                    if took > DELIVERED * 2 {
                        return Err(format!(
                            "seed {seed}: a read misses its own round: it is served {took:?} after \
                             the round began"
                        ));
                    }
                    served += 1;
                }
                _ => {}
            }
        }
        if served == 0 {
            return Err(format!("seed {seed}: no read is served by a round"));
        }
        Ok(())
    }

    /// How many answers to an append of an earlier term the voter sent the old leader since the
    /// shape began.
    #[must_use]
    pub fn late_answers(&self) -> usize {
        let (voter, old) = (server_addr(self.voter), server_addr(self.old));
        self.shape()
            .filter_map(|record| match &record.event {
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } if (*from, *to) == (voter, old) => Some(messages_of(payload)),
                _ => None,
            })
            .flatten()
            .filter(|(range, message)| *range == self.range && message.answers_an_earlier_term())
            .count()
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
    /// Whether the servers' leases answer reads.
    lease_reads: bool,
    drifts: Vec<i64>,
    dice: Pcg32,
    range: u64,
    /// The servers' parts, once there is a leader ([`Report`]).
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
    /// How many requests the operator has made.
    asked: u64,
    stats: SharedStats,
}

impl Stage {
    /// A new cluster of three, of which those servers start that `up` names.
    fn begin(
        cluster: Cluster,
        seed: u64,
        variants: Variants,
        lease_reads: bool,
        up: impl Fn(u64) -> bool,
    ) -> Self {
        let mut config = SimConfig::new(seed);
        config.net.delay_max = Duration::from_millis(5);
        // No task starves, so a shape takes as long as its messages do.
        config.policy = Some(Policy::Uniform);
        let mut sim = Sim::with_panic_decoder(config, cluster.decoder());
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
        let stage = Self {
            sim,
            cluster,
            variants,
            lease_reads,
            drifts,
            dice,
            range: cluster.ranges()[0],
            old: 0,
            asker: 0,
            voter: 0,
            beside,
            away,
            operator,
            began: 0,
            next: 0,
            isolations: Vec::new(),
            calls: 0,
            asked: 0,
            stats: SharedStats::default(),
        };
        for id in (1..=SERVERS).filter(|&id| up(id)) {
            stage.start(id);
        }
        stage
    }

    /// Three servers that have elected a leader, whose lease holds and whose log everybody has.
    fn new(cluster: Cluster, seed: u64, variants: Variants) -> Self {
        Self::reading(cluster, seed, variants, true)
    }

    /// The same, where `lease_reads` says whether a lease answers a client's read.
    fn reading(cluster: Cluster, seed: u64, variants: Variants, lease_reads: bool) -> Self {
        let mut stage = Self::begin(cluster, seed, variants, lease_reads, |_| true);
        stage.sim.run_for(WARMUP);
        let old = raft::leader_of_range(&stage.sim, stage.range);
        let mut others: Vec<u64> = (1..=SERVERS).filter(|&id| id != old).collect();
        if stage.dice.below(2) == 0 {
            others.reverse();
        }
        (stage.old, stage.asker, stage.voter) = (old, others[0], others[1]);
        stage.next = stage.sim.trace_len();
        stage.write(stage.beside, old, "a");
        stage.sim.run_for(Duration::from_millis(100));
        stage.began = stage.sim.trace_len();
        stage
    }

    /// `server`'s process starts on its disk.
    fn start(&self, server: u64) {
        self.cluster
            .spawn(&self.sim, server, self.variants, self.lease_reads);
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

    /// The client away from the old leader reads at the leader of now, and has its answer.
    fn read_there(&mut self) {
        let leader = raft::leader_of_range(&self.sim, self.range);
        let key = Bytes::from_static(KEY);
        let reader = self.call(self.away, leader, ClientOp::Get { key });
        self.until(
            "the read has no answer",
            |event| matches!(event, TraceEvent::ClientReturn { client, .. } if *client == reader),
        );
    }

    /// The first event from here on that `is` names, for which the run goes on if it must.
    fn until(&mut self, why: &str, is: impl Fn(&TraceEvent) -> bool) -> TraceEvent {
        let found = self.within(PATIENCE, is);
        found.unwrap_or_else(|| panic!("seed {}: {why}", self.sim.seed()))
    }

    /// The same, if it comes before `long` has passed.
    fn within(&mut self, long: Duration, is: impl Fn(&TraceEvent) -> bool) -> Option<TraceEvent> {
        let deadline = self.sim.now() + long;
        loop {
            let fresh = self.sim.trace_from(self.next);
            if let Some(at) = fresh.iter().position(|record| is(&record.event)) {
                self.next += at + 1;
                return Some(fresh[at].event.clone());
            }
            self.next += fresh.len();
            if self.sim.now() >= deadline {
                return None;
            }
            self.sim.run_for(LOOK);
        }
    }

    /// The operator asks `leader` to hand over to `to`.
    fn ask_to_hand_over(&mut self, leader: u64, to: u64) {
        self.asked += 1;
        let (cluster, range, seq) = (self.cluster, self.range, self.asked);
        let env = self.sim.env(self.operator);
        env.clone().spawn("operator", async move {
            let Ok(socket) = env.net().bind(raft::admin_addr(1)).await else {
                return;
            };
            let request = Request {
                client: OPERATOR,
                seq,
                command: Command::Transfer { to },
            };
            let request = cluster.encode(range, FIRST_GENERATION, request);
            let _ = socket.send(server_addr(leader), request).await;
        });
    }

    /// The operator asks the old leader to hand over to the asker, which stands at once.
    fn asker_is_asked(&mut self) {
        let (range, to) = (self.range, self.asker);
        self.ask_to_hand_over(self.old, to);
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
        self.start(server);
    }

    /// The old leader sends the voter an append, which stays under way.
    fn an_append_stays_under_way(&mut self) {
        let (range, old, voter) = (self.range, self.old, self.voter);
        self.until("the leader sends the voter no append", |event| {
            let TraceEvent::MessageSent {
                from, to, payload, ..
            } = event
            else {
                return false;
            };
            (*from, *to) == (server_addr(old), server_addr(voter))
                && messages_of(payload).iter().any(|(of, message)| {
                    *of == range && matches!(message, Message::AppendEntries { .. })
                })
        });
        // By the next look its last byte is written, and it cannot have arrived yet.
        self.sim.run_for(LOOK);
        let [old, voter] = [old, voter].map(node_of_server);
        assert!(self.sim.hold_frames(old, voter) > 0, "it was just sent");
    }

    /// The old leader is elected again. Whoever is elected before it is asked to hand over to it.
    fn old_leads_again(&mut self) {
        let (range, old) = (self.range, self.old);
        loop {
            let event = self.until(
                "nobody is elected",
                |event| matches!(event, TraceEvent::RaftLeader { range: of, .. } if *of == range),
            );
            match event {
                TraceEvent::RaftLeader { server, .. } if server != old => {
                    self.ask_to_hand_over(server, old);
                }
                _ => return,
            }
        }
    }

    /// `long` passes, and of what the leader sends to its followers meanwhile, only the voter's
    /// last heartbeat comes through. From then on it hears the leader no more either.
    fn one_heartbeat_comes(&mut self, long: Duration) {
        let [old, asker, voter] = [self.old, self.asker, self.voter].map(node_of_server);
        self.sim.block(old, voter);
        self.sim.run_for(long - HEARTBEAT);
        self.sim.heal();
        self.sim.block(old, asker);
        self.sim.run_for(HEARTBEAT);
        self.sim.block(old, voter);
    }

    /// The voter's process stands still for `long`, and then goes on.
    fn voter_stands_still(&mut self, long: Duration) {
        let voter = node_of_server(self.voter);
        self.sim.pause(voter);
        self.one_heartbeat_comes(long);
        self.sim.resume(voter);
    }

    /// The voter writes an entry, and its disk takes `long` for that.
    fn voter_writes_slowly(&mut self, long: Duration) {
        let voter = node_of_server(self.voter);
        let (range, id, to) = (self.range, self.voter, server_addr(self.voter));
        let op = ClientOp::Put {
            key: Bytes::from_static(KEY),
            value: Bytes::from_static(b"slow"),
        };
        self.call(self.beside, self.old, op);
        self.until("no entry goes to the voter", |event| {
            let TraceEvent::MessageSent {
                to: at, payload, ..
            } = event
            else {
                return false;
            };
            *at == to
                && messages_of(payload).iter().any(|(of, message)| {
                    *of == range
                        && matches!(message, Message::AppendEntries { entries, .. }
                            if !entries.is_empty())
                })
        });
        // The write is asked for as the entry arrives, and what follows it takes no time again.
        self.sim.set_disk_delay(voter, long, long);
        self.sim.run_for(DELIVERED);
        self.sim
            .set_disk_delay(voter, Duration::ZERO, Duration::ZERO);
        self.one_heartbeat_comes(long - DELIVERED);
        self.until("the voter does not write the entry", |event| {
            matches!(event, TraceEvent::RaftAppend { server, range: of, .. }
                if (*server, *of) == (id, range))
        });
    }

    /// Runs step by step until the trace has such an event, and stops at that very moment.
    // D-297
    fn until_the_moment(&mut self, why: &str, is: impl Fn(&TraceEvent) -> bool) {
        self.next = self.sim.trace_len();
        let end = self.sim.now() + PATIENCE;
        while self.sim.now() < end && self.sim.run_steps(1) > 0 {
            let fresh = self.sim.trace_from(self.next);
            self.next += fresh.len();
            if fresh.iter().any(|record| is(&record.event)) {
                return;
            }
        }
        panic!("seed {}: {why}", self.sim.seed());
    }

    /// The voter answers the next thing that the leader sends it.
    fn voter_answers(&mut self) {
        let (range, voter, old) = (self.range, server_addr(self.voter), server_addr(self.old));
        self.next = self.sim.trace_len();
        self.until("the voter does not answer", |event| {
            let TraceEvent::MessageSent {
                from, to, payload, ..
            } = event
            else {
                return false;
            };
            (*from, *to) == (voter, old)
                && messages_of(payload).iter().any(|(of, message)| {
                    *of == range && matches!(message, Message::AppendEntriesResponse { .. })
                })
        });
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
            records: records.into(),
        });
        checked.cluster = self.cluster;
        checked.schedule.drifts = self.drifts;
        Report {
            old: self.old,
            asker: self.asker,
            voter: self.voter,
            range: self.range,
            beside: self.beside,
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

/// Why the voter's loop is late in shape 4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Late {
    /// Its process stands still ([`Sim::pause`]).
    StoodStill,
    /// It waits for a write that its disk takes long for ([`Sim::set_disk_delay`]). Only the
    /// one-group server's loop waits for its disk. The node's goes on with other cores, and
    /// holds what comes for the one that writes in the order in which it came (SHARD.md §4).
    SlowWrite,
}

/// Shape 4: a read at a leader one of whose followers was late, once the other one has been
/// elected and has answered a write.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn late_voter(cluster: Cluster, seed: u64, variants: impl Into<Variants>, why: Late) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into());
    let mut dice = moirae_sched::stream(seed, "late");
    let mut within = |(least, most): (Duration, Duration)| {
        let span = u64::try_from((most - least).as_nanos()).expect("small");
        least + Duration::from_nanos(dice.below(span))
    };
    let (long, asks) = (within(LATE), within(ASKS));
    let [old, asker] = [stage.old, stage.asker].map(node_of_server);
    stage.sim.block(old, asker);
    stage.sim.pause(asker);
    stage.sim.run_for(STILL);
    stage.voter_answers();
    match why {
        Late::StoodStill => stage.voter_stands_still(long),
        Late::SlowWrite => stage.voter_writes_slowly(long),
    }
    // Its answer reaches the leader.
    stage.sim.run_for(DELIVERED);
    stage.sim.heal();
    let cut = stage.cut(stage.old, &[stage.beside]);
    stage.sim.run_for(asks);
    stage.sim.resume(asker);
    stage.behind_its_back(cut);
    stage.end()
}

/// Shape 5: a read at a leader that has had an answer to an append of its last process, once
/// another leader has been elected and has answered a write.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn earlier_office(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into());
    let [old, voter] = [stage.old, stage.voter].map(node_of_server);
    stage.sim.run_for(LONG);
    stage.next = stage.sim.trace_len();
    stage.an_append_stays_under_way();
    stage.crash(stage.old);
    stage.sim.start_clock(old);
    stage.start_again(stage.old);
    stage.old_leads_again();
    // Its lease comes to hold again.
    stage.sim.run_for(WARMUP);
    stage.sim.release_frames(old, voter);
    // The answer reaches the leader.
    stage.sim.run_for(DELIVERED);
    let cut = stage.cut(stage.old, &[stage.beside]);
    stage.behind_its_back(cut);
    stage.end()
}

/// Shape 6: a new group whose first append comes when its leader leads for the second time. If
/// it commits something then, the third server starts, and the run is told. `None` if it
/// commits nothing.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
#[must_use]
pub fn late_first_append(
    cluster: Cluster,
    seed: u64,
    variants: impl Into<Variants>,
) -> Option<Report> {
    let down = 1 + moirae_sched::stream(seed, "down").below(SERVERS);
    let mut stage = Stage::begin(cluster, seed, variants.into(), true, |id| id != down);
    stage.old = stage.next_leader();
    stage.asker = down;
    stage.voter = (1..=SERVERS)
        .find(|id| ![stage.old, down].contains(id))
        .expect("three servers");
    let [old, voter] = [stage.old, stage.voter].map(node_of_server);
    let (leader, range) = (stage.old, stage.range);
    stage.an_append_stays_under_way();
    stage.sim.block(old, voter);
    stage.until("the leader stays in office", |event| {
        matches!(event, TraceEvent::RaftTerm { server, range: of, role: "follower", .. }
            if (*server, *of) == (leader, range))
    });
    stage.sim.heal();
    stage.until("it is not elected again", |event| {
        matches!(event, TraceEvent::RaftLeader { server, range: of, .. }
            if (*server, *of) == (leader, range))
    });
    stage.sim.block(old, voter);
    stage.sim.run_for(DELIVERED);
    stage.sim.heal();
    stage.began = stage.sim.trace_len();
    stage.next = stage.began;
    stage.sim.release_frames(old, voter);
    stage.within(
        STUCK,
        |event| matches!(event, TraceEvent::RaftCommit { range: of, .. } if *of == range),
    )?;
    stage.start(down);
    Some(stage.end())
}

/// How long the others of shape 7 have to elect a leader before the old one's process goes on all
/// the same, where its clock runs. That is well within the two election timeouts after which a
/// silent replica owes its election.
// D-296
const PAUSED: Duration = Duration::from_millis(300);

/// How the leader of shape 7 stands still.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Still {
    /// With its clock, as a machine that sleeps or that its host has paused ([`Sim::suspend`]).
    ClockStops,
    /// Alone, as a process that gets no processor: its clock says how long that was
    /// ([`Sim::pause`]).
    ClockRuns,
}

/// Shape 7: a read at a leader that stood still, once another one has been elected and has answered
/// a write. `lease_reads` says whether a lease answers a client's read. The leader is cut off from
/// its peers before it stands still. Otherwise what they send waits for it, and it can learn of its
/// successor before it takes the read. The client there gives up before the cut ends. Once it has
/// ended, a client reads at the successor, which answers by its lease or by a round.
///
/// Where its clock runs, the leader goes on after 300 ms if nobody has been elected by then: its
/// other replicas owe an election by that clock, and the check of the timers asks for it. The
/// client reads there after the successor's write all the same.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
// D-296
#[must_use]
pub fn stood_still(cluster: Cluster, seed: u64, still: Still, lease_reads: bool) -> Report {
    let mut stage = Stage::reading(cluster, seed, Variant::Correct.into(), lease_reads);
    let old = node_of_server(stage.old);
    let cut = stage.cut(stage.old, &[stage.beside]);
    match still {
        Still::ClockStops => stage.sim.suspend(old),
        Still::ClockRuns => stage.sim.pause(old),
    }
    let (deposed, range) = (stage.old, stage.range);
    let elected = stage.within(PAUSED, |event| {
        matches!(event, TraceEvent::RaftLeader { server, range: of, .. }
            if *server != deposed && *of == range)
    });
    let new = if let Some(TraceEvent::RaftLeader { server, .. }) = elected {
        server
    } else {
        if still == Still::ClockRuns {
            stage.sim.resume(old);
        }
        stage.next_leader()
    };
    stage.write(stage.away, new, "b");
    stage.sim.resume(old);
    stage.read();
    stage.sim.run_for(CUT);
    stage.heal(cut);
    stage.read_there();
    stage.end()
}

/// Shape 8: a read at a leader whose machine stood still from the moment at which a heartbeat left
/// it. No lease answers a read. The client asks while the leader stands still, so its request is
/// there when the leader goes on. The leader takes the read at the reading at which the heartbeat
/// left, and begins a round for it. Then the voter's answer to that heartbeat arrives. It was given
/// before the others elected a leader and before that one answered a write. The leader stays cut
/// off until the round has begun, so that nothing tells it of its successor before.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
// D-297
#[must_use]
pub fn stood_still_after_a_heartbeat(cluster: Cluster, seed: u64, variant: Variant) -> Report {
    let mut stage = Stage::reading(cluster, seed, variant.into(), false);
    let (old, voter, range) = (stage.old, stage.voter, stage.range);
    let [leader, answers] = [old, voter].map(node_of_server);
    stage.until_the_moment("no heartbeat leaves", |event| {
        let TraceEvent::MessageSent {
            from, to, payload, ..
        } = event
        else {
            return false;
        };
        (*from, *to) == (server_addr(old), server_addr(voter))
            && messages_of(payload).iter().any(|(of, message)| {
                *of == range && matches!(message, Message::AppendEntries { .. })
            })
    });
    stage.sim.suspend(leader);
    stage.voter_answers();
    stage.sim.run_for(LOOK);
    assert!(
        stage.sim.hold_frames(answers, leader) > 0,
        "it was just sent"
    );
    let cut = stage.cut(old, &[stage.beside]);
    let new = stage.next_leader();
    stage.write(stage.away, new, "b");
    stage.read();
    stage.sim.run_for(DELIVERED);
    stage.sim.resume(leader);
    stage.until_the_moment("no round begins for the read", |event| {
        matches!(event, TraceEvent::RaftReadRound { server, range: of, .. }
            if (*server, *of) == (old, range))
    });
    stage.heal(cut);
    stage.sim.release_frames(answers, leader);
    stage.sim.run_for(CUT);
    stage.read_there();
    stage.end()
}

/// Shape 9: a read at a leader that hears from everybody, where no lease answers it.
/// [`Report::reads_by_their_rounds`] says whether its own round confirmed it.
///
/// # Panics
///
/// If a step of the shape does not happen. The message names the seed.
// D-297
#[must_use]
pub fn read_by_its_round(cluster: Cluster, seed: u64, variant: Variant) -> Report {
    let mut stage = Stage::reading(cluster, seed, variant.into(), false);
    stage.read_there();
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
                payload: frame.encode().into(),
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
            asker: None,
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
            settled: false,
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
            reseeded: false,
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

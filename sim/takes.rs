//! `sim/takes.rs` (SHARD.md §4, Q14): a node that leads many ranges is asked for a snapshot of each
//! of them at once.
//!
//! One of the three bootstrap nodes, the *full* one, leads all [`RANGES`] user ranges. Each range
//! has a client that writes its one key, and writes again soon after each answer. Then the operator
//! moves a replica of every range to node 4, which holds nothing, all at the same time. Each range
//! so gets a new voter that needs a snapshot, and the full node takes one of each.
//!
//! No node crashes and no link fails. So every range has its leader and a majority all the time,
//! and what a client waits for is the full node's one `apply` task. [`Report`] says how long that
//! node applied nothing, how long a client waited, and how many takes came with no apply between
//! them, from the moment at which the moves are asked for until the last one has ended.
//!
//! The takes are over about a second after the asking. Node 4 installs the twelve snapshots one
//! after the other, which takes it longer than the operator's patience of two seconds. So two to
//! five of the moves are given up, and their changes end by themselves (ananke#428).
// D-278: a node does what waits between two takes.

use std::io;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{
    Clock, Either, Environment, Instant, Network, RebalancePhase, Socket, TraceEvent, race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{Range, bootstrap_descriptor};
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use crate::r#move::checked;
use crate::raft::{self, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, add, start, start_move};
use crate::ranges::{FIRST_RANGE, NODES, ROOT_RANGE, SNAPSHOT_THRESHOLD, server_config_of};

/// How many ranges the full node leads, and so how many snapshots it is asked for at once.
pub const RANGES: u64 = 12;
/// The node that joins, holds nothing and gets a replica of every range.
pub const INCOMING: u64 = 4;
/// How long the clients write before the moves are asked for.
const BEFORE: Duration = Duration::from_secs(1);
/// How long the moves may take. A run in which one has not ended by then fails.
const MOVES: Duration = Duration::from_secs(60);
/// How long a run goes on after the last move.
const AFTER: Duration = Duration::from_secs(1);
/// How long a client pauses after an answer.
const PAUSE: Duration = Duration::from_millis(20);
/// How long a client waits for an answer before it sends its write again.
const RESEND: Duration = Duration::from_secs(20);
/// The first of the clients' numbers, and of their sockets.
const CLIENTS: u64 = 200;

/// How long the full node may apply nothing while the moves go on. The longest of 1 000 seeds is
/// 92 ms. With its takes in a row it is from 85 to 537 ms.
// D-278
pub const STILL: Duration = Duration::from_millis(120);
/// How long a client may wait for the outcome of a write while the moves go on. The longest of
/// 1 000 seeds is 137 ms. With takes in a row it is from 510 to 624 ms.
// D-278
pub const WAIT: Duration = Duration::from_millis(200);

/// One write of a client: when it was first sent, and when its outcome came.
#[derive(Clone, Copy, Debug)]
pub struct Write {
    /// The range.
    pub range: u64,
    /// When the client first sent it.
    pub sent: Instant,
    /// When the client had its outcome, if it had one before the run ended.
    pub answered: Option<Instant>,
}

/// One run.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// The trace.
    pub records: Vec<TraceRecord>,
    /// The node that leads every user range.
    pub full: u64,
    /// When the moves were asked for.
    pub asked: Instant,
    /// When the last of them had ended.
    pub ended: Instant,
    /// When the run was over.
    pub over: Instant,
    /// How many of the moves the operator gave up, which waits two seconds for each (`PATIENCE`).
    /// Their changes end by themselves soon after.
    pub abandoned: usize,
    /// The clients' writes.
    pub writes: Vec<Write>,
}

/// A client of range `n` of the run: it writes the range's key for as long as the run goes on, to
/// the node that answers for the range. It follows a refusal to the leader that it names.
async fn write<E: Environment>(
    env: E,
    n: u64,
    mut target: u64,
    writes: Arc<Mutex<Vec<Write>>>,
) -> io::Result<()> {
    let socket = env.net().bind(raft::admin_addr(CLIENTS + n)).await?;
    let range = FIRST_RANGE + n;
    let mut seq = 0;
    loop {
        let this = {
            let mut writes = writes.lock().unwrap();
            writes.push(Write {
                range,
                sent: env.clock().now(),
                answered: None,
            });
            writes.len() - 1
        };
        loop {
            seq += 1;
            let request = RangedRequest {
                range: RangeId(range),
                generation: FIRST_GENERATION,
                request: Request {
                    client: CLIENTS + n,
                    seq,
                    command: Command::Put {
                        key: Bytes::from(format!("k{n:02}")),
                        value: Bytes::from(seq.to_string()),
                    },
                },
            };
            socket.send(server_addr(target), request.encode()).await?;
            let until = env.clock().now() + RESEND;
            let reply = loop {
                let came = pin!(socket.recv());
                let late = pin!(env.clock().sleep_until(until));
                match race(&env, came, late).await {
                    Either::Right(()) => break None,
                    Either::Left(came) => {
                        let response = RangedResponse::decode(came?.1)?.response;
                        if response.seq == seq {
                            break Some(response.reply);
                        }
                    }
                }
            };
            match reply {
                Some(Reply::Outcome(_)) => break,
                Some(Reply::NotLeader {
                    leader: Some(ServerId(leader)),
                }) => target = leader,
                _ => {}
            }
            env.clock().sleep(PAUSE).await;
        }
        writes.lock().unwrap()[this].answered = Some(env.clock().now());
        env.clock().sleep(PAUSE).await;
    }
}

/// Has the full node lead every user range before the clients begin.
fn gather(cluster: &mut Cluster, full: u64) {
    let seed = cluster.sim.seed();
    for _ in 0..20 {
        let mut elsewhere = false;
        for range in FIRST_RANGE..FIRST_RANGE + RANGES {
            let leader = raft::leader_of_range(&cluster.sim, range);
            if leader != full {
                elsewhere = true;
                cluster.send_at(range, Command::Transfer { to: full }, server_addr(leader));
            }
        }
        if !elsewhere {
            return;
        }
        cluster.sim.run_for(Duration::from_millis(500));
    }
    panic!("seed {seed}: node {full} does not lead every range");
}

/// One run on `variants`. The seed chooses the full node.
///
/// # Panics
///
/// Where the run is not the one described: the full node does not get every range, or a move has not
/// ended in time.
#[must_use]
pub fn run(seed: u64, variants: RangeVariants) -> Report {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let ranges: Vec<Range> = (0..RANGES)
        .map(|n| Range {
            id: RangeId(FIRST_RANGE + n),
            start: Bytes::from(format!("k{n:02}")),
            end: Bytes::from(format!("k{:02}", n + 1)),
        })
        .collect();
    let configs = (1..=INCOMING).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        server_config_of(id, raft, node, variants, ranges.clone(), SNAPSHOT_THRESHOLD)
    });
    let mut cluster = Cluster::with_sim(simulation, configs, start);
    let joins = add(INCOMING, server_addr(INCOMING));
    let Reply::Outcome(Outcome::Value(Some(_))) = cluster.call(ROOT_RANGE, joins) else {
        panic!("seed {seed}: node {INCOMING} was not registered");
    };
    let full = 1 + seed % NODES;
    gather(&mut cluster, full);
    let writes: Arc<Mutex<Vec<Write>>> = Arc::default();
    for n in 0..RANGES {
        let (env, writes) = (cluster.sim.env(cluster.operator), writes.clone());
        env.clone().spawn("client", async move {
            if let Err(why) = write(env, n, full, writes).await {
                panic!("seed {seed}: the client of range {n}: {why}");
            }
        });
    }
    cluster.sim.run_for(BEFORE);

    let asked = cluster.sim.now();
    let from = if full == 1 { 2 } else { 1 };
    let voters: Vec<ServerId> = (1..=NODES).map(ServerId).collect();
    let moves: Vec<_> = ranges
        .iter()
        .map(|range| bootstrap_descriptor(range, &voters))
        .map(|initial| start_move(&mut cluster, initial, from, INCOMING))
        .collect();
    let (ended, abandoned) = loop {
        let results: Vec<Option<MoveResult>> =
            moves.iter().map(|result| *result.lock().unwrap()).collect();
        if results.iter().all(Option::is_some) {
            let ended = |phase| Some(MoveResult::Finished(phase));
            let (done, given_up) = (
                ended(RebalancePhase::Done),
                ended(RebalancePhase::Abandoned),
            );
            assert!(
                results
                    .iter()
                    .all(|result| [done, given_up].contains(result)),
                "seed {seed}: a move neither came to its end nor was given up: {results:?}"
            );
            let abandoned = results.iter().filter(|result| **result == given_up).count();
            break (cluster.sim.now(), abandoned);
        }
        assert!(
            cluster.sim.now() < asked + MOVES,
            "seed {seed}: a move has not ended: {results:?}"
        );
        cluster.sim.run_for(Duration::from_millis(5));
    };
    cluster.sim.run_for(AFTER);
    let writes = writes.lock().unwrap().clone();
    Report {
        seed,
        records: cluster.sim.trace(),
        full,
        asked,
        ended,
        over: cluster.sim.now(),
        abandoned,
        writes,
    }
}

impl Report {
    /// What the full node did while the moves went on.
    fn meanwhile(&self) -> impl Iterator<Item = &TraceRecord> {
        let (from, until, full) = (self.asked, self.ended, self.full);
        self.records.iter().filter(move |record| {
            let server = match record.event {
                TraceEvent::RaftApply { server, .. }
                | TraceEvent::RaftSnapshot {
                    server,
                    taken: true,
                    ..
                } => server,
                _ => return false,
            };
            server == full && record.at >= from && record.at <= until
        })
    }

    /// The longest time in which the full node applied nothing for any range.
    #[must_use]
    pub fn longest_without_an_apply(&self) -> Duration {
        let mut last = self.asked;
        let mut longest = Duration::ZERO;
        let applies = self
            .meanwhile()
            .filter(|record| matches!(record.event, TraceEvent::RaftApply { .. }))
            .map(|record| record.at);
        for at in applies.chain([self.ended]) {
            longest = longest.max(at.duration_since(last));
            last = at;
        }
        longest
    }

    /// The longest time that a client waited for a write's outcome, of the writes that waited while
    /// the moves went on. A write that had none when the run was over waited until then.
    #[must_use]
    pub fn longest_wait(&self) -> Duration {
        self.writes
            .iter()
            .map(|write| (write.sent, write.answered.unwrap_or(self.over)))
            .filter(|(sent, until)| *until >= self.asked && *sent <= self.ended)
            .map(|(sent, until)| until.duration_since(sent))
            .max()
            .unwrap_or_default()
    }

    /// How many snapshots the full node took, and the most that it took with no apply between them.
    #[must_use]
    pub fn takes(&self) -> (usize, usize) {
        let (mut takes, mut row, mut most) = (0, 0, 0);
        for record in self.meanwhile() {
            if matches!(record.event, TraceEvent::RaftApply { .. }) {
                row = 0;
            } else {
                takes += 1;
                row += 1;
                most = most.max(row);
            }
        }
        (takes, most)
    }

    /// Which of the two bounds the run is beyond, in words: [`STILL`] and [`WAIT`].
    // D-278
    #[must_use]
    pub fn beyond(&self) -> Vec<String> {
        let (still, wait) = (self.longest_without_an_apply(), self.longest_wait());
        let mut beyond = Vec::new();
        if still > STILL {
            let full = self.full;
            beyond.push(format!(
                "node {full} applied nothing for {still:?}, over {STILL:?}"
            ));
        }
        if wait > WAIT {
            beyond.push(format!(
                "a client waited {wait:?} for a write, over {WAIT:?}"
            ));
        }
        beyond
    }

    /// The figures of the run, for a measurement.
    #[must_use]
    pub fn figures(&self) -> String {
        let (takes, row) = self.takes();
        format!(
            "T seed {} full {} moves {} ms abandoned {} takes {takes} row {row} still {} ms wait {} ms writes {}",
            self.seed,
            self.full,
            self.ended.duration_since(self.asked).as_millis(),
            self.abandoned,
            self.longest_without_an_apply().as_millis(),
            self.longest_wait().as_millis(),
            self.writes.len(),
        )
    }

    /// Every check of the range layer and of Raft over the whole run.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records).map(|_| ())
    }
}

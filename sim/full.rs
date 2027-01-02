//! A disk that is slower than the writers, under a node with ranges: the clients wait, and the memory that
//! the node's engine takes stays within its bound (SHARD.md §4; D-331).
//!
//! Three servers as in [`mod@crate::reseed`], and [`CLIENTS`] clients that never pause: each sends its next
//! operation as it has the answer to the one before. The servers in [`Setup::slow`] need [`SLOW`] or longer for each
//! write of a table, which is far less than the clients ask for. All else of their disks is as fast as ever.
//!
//! [`Full`] says how many full memtables waited in each server at most, which servers let somebody wait,
//! and which operations had no answer. No message is lost where [`Setup::then`] says nothing, so each of them has to
//! have one there. Where a server is cut off or crashes, a client gives an operation up after [`PATIENCE`] and goes on
//! as another client.
// D-334: the servers wait for room in their engine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{
    ClientOp, ClientResult, Clock, Either, Environment, Instant, Network, NodeId, Rng, Socket,
    TraceEvent, race,
};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::identity::Named;
use ananke_shard::range::RangeId;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use ananke_storage::engine;
use bytes::Bytes;

use crate::lin::{self, History};
use crate::raft::{client_addr, server_addr};
use crate::ranges::{KEYS, range_of_key};
use crate::reseed::{SERVERS, config, server_config};

/// How many clients there are, each with one operation under way.
pub const CLIENTS: u64 = 32;
/// The length of a value. A write goes to the engine twice, in the log and applied, so about seven of them fill a
/// memtable, which has 16 KiB.
pub const VALUE: usize = 1 << 10;
/// What a slow disk takes at least for each write of a table.
pub const SLOW: Duration = Duration::from_millis(20);
/// What a memtable holds before it is full.
pub const MEMTABLE: u64 = 16 << 10;
/// How many full memtables may wait in a server.
pub const BOUND: usize = 4;

/// How long the three servers run before the clients come, so that each range has its leader.
const BEFORE: Duration = Duration::from_secs(3);
/// How long the clients write.
const LOAD: Duration = Duration::from_secs(5);
/// The longest that the last operations may need once no client begins another.
const LAST: Duration = Duration::from_secs(20);
/// How long a client waits before it asks the next server, where the one it asked knows no leader.
const ELSEWHERE: Duration = Duration::from_millis(20);
const SLICE: Duration = Duration::from_millis(50);
/// How long a client waits for an answer in a run in which something happens to a server.
pub const PATIENCE: Duration = Duration::from_secs(3);
/// After how long a client asks the next server for a read. One that does not lead the range answers none (D-076).
const ASKS_AGAIN: Duration = Duration::from_millis(250);
/// How long after the clients have come that is, and how long it lasts: longer than an election takes.
const THEN: Duration = Duration::from_millis(1500);
const GONE: Duration = Duration::from_millis(1500);

/// What happens to the server that leads most ranges, while its clients' writes wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Then {
    /// Nothing.
    Nothing,
    /// It is cut off from the two others for a time, and the clients still reach it. So it loses its offices.
    CutOff,
    /// It loses its power, and comes back.
    Crash,
}

/// How a run's servers are set up.
#[derive(Clone, Debug)]
pub struct Setup {
    /// The servers whose disk is slow.
    pub slow: BTreeSet<u64>,
    /// Whether the engine has a bound on its full memtables at all.
    pub engine: engine::Variant,
    /// The node's mistakes.
    pub node: NodeVariants,
    /// What happens meanwhile.
    pub then: Then,
}

impl Setup {
    /// The correct node, with a slow disk in each of the servers `slow`.
    #[must_use]
    pub fn slow(slow: impl IntoIterator<Item = u64>) -> Self {
        Self {
            slow: slow.into_iter().collect(),
            engine: engine::Variant::Correct,
            node: NodeVariants::correct(),
            then: Then::Nothing,
        }
    }

    fn server(&self, id: u64) -> ServerConfig {
        let mut server = server_config(id, Variants::correct(), self.node);
        server.engine.memtable_bytes = MEMTABLE;
        server.engine.full_memtables = BOUND;
        server.engine.variant = self.engine;
        server
    }
}

/// What a run came to.
#[derive(Debug)]
pub struct Full {
    /// Which run it is.
    pub seed: u64,
    /// How it was set up.
    pub setup: Setup,
    /// The most full memtables that waited for the flusher at one time, by server.
    pub most: BTreeMap<u64, usize>,
    /// The same with those that were not full. An install flushes the one that is being filled, and asks for no room.
    pub with_installs: BTreeMap<u64, usize>,
    /// How often somebody began to wait for room, by server.
    pub waits: BTreeMap<u64, usize>,
    /// The leaders that were elected and the votes that were asked for, once the clients had come.
    pub elections: (usize, usize),
    /// How many operations had their answer, and how many had none at the end.
    pub answers: (usize, usize),
    /// The longest that an operation took which has its answer.
    pub longest: Duration,
    /// The most entries of one range that a server had in its log and had not applied, by server.
    pub behind: BTreeMap<u64, u64>,
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl Full {
    /// The figures of the run, in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}: {:?} full memtables at most, {:?} waits, {:?} elections and votes, {:?} operations \
             with and without an answer, the longest {:?}, {:?} entries not applied",
            self.seed,
            self.most,
            self.waits,
            self.elections,
            self.answers,
            self.longest,
            self.behind
        )
    }

    /// Whether the memory of every server stayed within its bound.
    ///
    /// # Errors
    ///
    /// The server that went past it.
    pub fn bounded(&self) -> Result<(), String> {
        let past = |(_, most): &(&u64, &usize), bound| **most > bound;
        if let Some((server, most)) = self.most.iter().find(|one| past(one, BOUND)) {
            return Err(format!(
                "server {server} had {most} full memtables where {BOUND} may wait: {}",
                self.figures()
            ));
        }
        // A server makes one install at a time.
        match self.with_installs.iter().find(|one| past(one, BOUND + 1)) {
            Some((server, most)) => Err(format!(
                "server {server} had {most} memtables in its queue, and {BOUND} full ones and that of an install may \
                 wait: {}",
                self.figures()
            )),
            None => Ok(()),
        }
    }

    /// What the trace says of the operations that have no answer: what each one was, and where it was proposed.
    #[must_use]
    pub fn unanswered(&self) -> String {
        let mut open = BTreeMap::new();
        let mut proposed: BTreeMap<(u64, u64), Vec<String>> = BTreeMap::new();
        let mut dropped: BTreeMap<String, usize> = BTreeMap::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op } => {
                    let what = match op {
                        ClientOp::Get { key } => format!("a read of {key:?}"),
                        _ => "a write".to_owned(),
                    };
                    open.insert((*client, *seq), (record.at, what));
                }
                TraceEvent::ClientReturn { client, seq, .. } => {
                    open.remove(&(*client, *seq));
                }
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client,
                    seq,
                    index,
                    ..
                } => {
                    let of = proposed.entry((*client, *seq)).or_default();
                    of.push(format!("server {server}, range {range}, entry {index}"));
                }
                TraceEvent::MessageDropped { reason, .. } => {
                    *dropped.entry(format!("{reason:?}")).or_default() += 1;
                }
                _ => {}
            }
        }
        let of = |number: &(u64, u64)| proposed.get(number).cloned().unwrap_or_default();
        let open: Vec<_> = open
            .iter()
            .map(|(number, (at, what))| format!("{number:?} {what} at {at:?}, in {:?}", of(number)))
            .collect();
        format!("{}; messages dropped: {dropped:?}", open.join("; "))
    }

    /// What has to hold on every run, but for the bound.
    ///
    /// # Errors
    ///
    /// What does not.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        crate::raft_checks(&self.records, SERVERS, Variants::correct()).or_else(fail)?;
        ananke_shard::invariants::all(&self.records).or_else(fail)?;
        if self.answers.1 > 0 {
            return fail(format!(
                "{} operations have no answer: {}",
                self.answers.1,
                self.unanswered()
            ));
        }
        if self.setup.then == Then::Nothing && self.elections != (0, 0) {
            return fail("a range had an election while its servers waited".to_owned());
        }
        lin::check(&History::from_trace(&self.records)).or_else(|found| fail(found.to_string()))
    }
}

/// What the clients of a run share.
#[derive(Default)]
struct Shared {
    /// No client begins another operation.
    ends: bool,
    /// The clients that still have one under way.
    open: BTreeSet<u64>,
    answered: usize,
    longest: Duration,
}

fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A client that never pauses: seven writes of eight operations, each of one of the keys, and a read.
async fn client<E: Environment>(env: E, n: u64, patient: bool, shared: Arc<Mutex<Shared>>) {
    let sock = env.net().bind(client_addr(n)).await.expect("a socket");
    let sock = Named::plain(env.clone(), sock);
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    // One that gave an operation up does not know what came of it, and goes on as another client.
    let (mut seq, mut process) = (0, n);
    loop {
        {
            let mut shared = lock(&shared);
            shared.open.remove(&n);
            if shared.ends {
                return;
            }
            shared.open.insert(n);
        }
        seq += 1;
        let key = Bytes::from(format!("k{}", env.rng().below(KEYS)));
        let range = range_of_key(&key);
        let value = Bytes::from(format!("{:.<VALUE$}", format!("{n}.{seq}")));
        let (op, command) = if env.rng().below(8) > 0 {
            let (of, to) = (key.clone(), value.clone());
            (
                ClientOp::Put { key, value },
                Command::Put { key: of, value: to },
            )
        } else {
            (ClientOp::Get { key: key.clone() }, Command::Get { key })
        };
        let began = env.clock().now();
        env.trace(TraceEvent::ClientInvoke {
            client: process,
            seq,
            op,
        });
        let read = matches!(command, Command::Get { .. });
        let request = RangedRequest {
            generation: FIRST_GENERATION,
            range: RangeId(range),
            request: Request {
                client: process,
                seq,
                command,
            },
        };
        let mut target = leaders.get(&range).copied().unwrap_or(1 + n % SERVERS);
        let result = 'asks: loop {
            sock.send(server_addr(target), request.encode())
                .await
                .expect("a way to the server");
            let until = match (read, patient) {
                (true, _) => Some(env.clock().now() + ASKS_AGAIN),
                (false, true) => None,
                (false, false) => Some(began + PATIENCE),
            };
            let reply = loop {
                let recv = pin!(sock.recv());
                let bytes = if let Some(until) = until {
                    let timer = pin!(env.clock().sleep_until(until));
                    match race(&env, recv, timer).await {
                        Either::Left(came) => came.expect("an answer").1,
                        Either::Right(()) if read && (patient || until < began + PATIENCE) => {
                            target = 1 + target % SERVERS;
                            continue 'asks;
                        }
                        Either::Right(()) => break 'asks None,
                    }
                } else {
                    recv.await.expect("an answer").1
                };
                let answer = RangedResponse::decode(bytes).expect("an answer that can be read");
                if answer.response.seq == seq {
                    break answer.response.reply;
                }
            };
            match reply {
                Reply::Outcome(Outcome::Done) => break Some(ClientResult::Done),
                Reply::Outcome(Outcome::Value(value)) => break Some(ClientResult::Value(value)),
                Reply::NotLeader {
                    leader: Some(leader),
                } => target = leader.0,
                // Nothing was proposed, so it may be asked for again under its number.
                Reply::NotLeader { leader: None } => {
                    env.clock().sleep(ELSEWHERE).await;
                    target = 1 + target % SERVERS;
                }
                other => unreachable!("{other:?} as the answer to a write or a read"),
            }
        };
        let Some(result) = result else {
            process += CLIENTS;
            leaders.remove(&range);
            continue;
        };
        leaders.insert(range, target);
        env.trace(TraceEvent::ClientReturn {
            client: process,
            seq,
            result,
        });
        let took = env.clock().now().duration_since(began);
        let mut shared = lock(&shared);
        shared.answered += 1;
        shared.longest = shared.longest.max(took);
    }
}

fn is_a_table(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "sst")
}

/// Starts a server on its node.
fn spawn(sim: &Sim, node: NodeId, server: ServerConfig) {
    let env = sim.env(node);
    env.clone().spawn("node", async move {
        let _ = ananke_shard::server::run(env, server).await;
    });
}

/// The server that leads most of the users' ranges by `records`, and the two others.
fn leads_most(records: &[TraceRecord]) -> (u64, Vec<u64>) {
    let mut leaders = BTreeMap::new();
    for record in records {
        if let TraceEvent::RaftLeader { server, range, .. } = record.event {
            leaders.insert(range, server);
        }
    }
    let led = |id: &u64| leaders.values().filter(|leader| *leader == id).count();
    let one = (1..=SERVERS).max_by_key(led).expect("a server");
    (one, (1..=SERVERS).filter(|id| *id != one).collect())
}

/// Runs `seed` with the servers of `setup`.
#[must_use]
pub fn run(seed: u64, setup: Setup) -> Full {
    let mut of_run = config(seed);
    (of_run.net.p_drop, of_run.net.p_duplicate) = (0.0, 0.0);
    let mut sim = Sim::with_panic_decoder(of_run, &ananke_shard::frame::studio);
    let nodes: BTreeMap<u64, NodeId> = (1..=SERVERS).map(|id| (id, sim.add_node())).collect();
    let host = sim.add_node();
    for (&id, &node) in &nodes {
        spawn(&sim, node, setup.server(id));
    }
    sim.run_for(BEFORE);
    let came = sim.trace_len();
    for id in &setup.slow {
        sim.slow_writes(nodes[id], is_a_table, SLOW);
    }
    let shared: Arc<Mutex<Shared>> = Arc::default();
    for n in 1..=CLIENTS {
        let (env, patient) = (sim.env(host), setup.then == Then::Nothing);
        env.spawn("client", client(env.clone(), n, patient, shared.clone()));
    }
    if setup.then != Then::Nothing {
        sim.run_for(THEN);
        let (one, others) = leads_most(&sim.trace());
        let others: Vec<NodeId> = others.iter().map(|id| nodes[id]).collect();
        if setup.then == Then::CutOff {
            sim.partition(&[nodes[&one]], &others);
            sim.run_for(GONE);
            sim.heal();
        } else {
            sim.crash(nodes[&one]);
            sim.run_for(GONE);
            sim.restart(nodes[&one]);
            spawn(&sim, nodes[&one], setup.server(one));
        }
    }
    sim.run_for(LOAD);
    lock(&shared).ends = true;
    let end: Instant = sim.now() + LAST;
    while !lock(&shared).open.is_empty() && sim.now() < end {
        sim.run_for(SLICE);
    }
    let records = sim.trace();
    let id_of: BTreeMap<NodeId, u64> = nodes.iter().map(|(&id, &node)| (node, id)).collect();
    // Whether each memtable in a server's queue was full.
    let mut queues: BTreeMap<u64, VecDeque<bool>> = BTreeMap::new();
    let mut most: BTreeMap<u64, usize> = BTreeMap::new();
    let (mut with_installs, mut waits) = (most.clone(), most.clone());
    let mut elections = (0, 0);
    let mut applied: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut behind: BTreeMap<u64, u64> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        let Some(&server) = record.node.as_ref().and_then(|node| id_of.get(node)) else {
            continue;
        };
        let queue = queues.entry(server).or_default();
        match record.event {
            TraceEvent::MemtableRotated { bytes, .. } => {
                queue.push_back(bytes > MEMTABLE);
            }
            TraceEvent::MemtableFlushed { .. } => {
                queue.pop_front();
            }
            TraceEvent::NodeCrashed { .. } => queue.clear(),
            TraceEvent::RaftApply { range, index, .. } => {
                applied.insert((server, range), index);
            }
            TraceEvent::RaftAppend { range, index, .. } => {
                let of = applied.get(&(server, range)).copied().unwrap_or(0);
                let behind = behind.entry(server).or_default();
                *behind = (*behind).max(index.saturating_sub(of));
            }
            TraceEvent::EngineFull { .. } => *waits.entry(server).or_default() += 1,
            TraceEvent::RaftLeader { .. } if at >= came => elections.0 += 1,
            TraceEvent::RaftVote { .. } if at >= came => elections.1 += 1,
            _ => {}
        }
        let full = queue.iter().filter(|full| **full).count();
        for (most, now) in [(&mut most, full), (&mut with_installs, queue.len())] {
            let most = most.entry(server).or_default();
            *most = (*most).max(now);
        }
    }
    let shared = lock(&shared);
    Full {
        seed,
        setup,
        most,
        with_installs,
        waits,
        elections,
        answers: (shared.answered, shared.open.len()),
        longest: shared.longest,
        behind,
        records,
    }
}

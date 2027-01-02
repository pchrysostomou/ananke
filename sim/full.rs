//! A disk that is slower than the writers, under a node with ranges: the clients wait, and the memory that
//! the node's engine takes stays within its bound (SHARD.md §4; D-331).
//!
//! Three servers as in [`mod@crate::reseed`], and [`CLIENTS`] clients that never pause: each sends its next
//! operation as it has the answer to the one before. The servers in [`Setup::slow`] need [`SLOW`] or longer for each
//! write of a table, which is far less than the clients ask for. All else of their disks is as fast as ever.
//!
//! [`Full`] says how many full memtables waited in each server at most, which servers let somebody wait,
//! and which operations had no answer. No message is lost here, so each of them has to have one.
// D-334: the servers wait for room in their engine.

use std::collections::{BTreeMap, BTreeSet};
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

/// How a run's servers are set up.
#[derive(Clone, Debug)]
pub struct Setup {
    /// The servers whose disk is slow.
    pub slow: BTreeSet<u64>,
    /// Whether the engine has a bound on its full memtables at all.
    pub engine: engine::Variant,
    /// The node's mistakes.
    pub node: NodeVariants,
}

impl Setup {
    /// The correct node, with a slow disk in each of the servers `slow`.
    #[must_use]
    pub fn slow(slow: impl IntoIterator<Item = u64>) -> Self {
        Self {
            slow: slow.into_iter().collect(),
            engine: engine::Variant::Correct,
            node: NodeVariants::correct(),
        }
    }

    fn server(&self, id: u64) -> ServerConfig {
        let mut server = server_config(id, Variants::correct(), self.node);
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
    /// How often somebody began to wait for room, by server.
    pub waits: BTreeMap<u64, usize>,
    /// The leaders that were elected and the votes that were asked for, once the clients had come.
    pub elections: (usize, usize),
    /// How many operations had their answer, and how many had none at the end.
    pub answers: (usize, usize),
    /// The longest that an operation took which has its answer.
    pub longest: Duration,
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl Full {
    /// The figures of the run, in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}: {:?} full memtables at most, {:?} waits, {:?} elections and votes, {:?} operations \
             with and without an answer, the longest {:?}",
            self.seed, self.most, self.waits, self.elections, self.answers, self.longest
        )
    }

    /// Whether the memory of every server stayed within its bound.
    ///
    /// # Errors
    ///
    /// The server that went past it.
    pub fn bounded(&self) -> Result<(), String> {
        match self.most.iter().find(|(_, most)| **most > BOUND) {
            Some((server, most)) => Err(format!(
                "server {server} had {most} full memtables where {BOUND} may wait: {}",
                self.figures()
            )),
            None => Ok(()),
        }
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
            return fail(format!("{} operations have no answer", self.answers.1));
        }
        if self.elections != (0, 0) {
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
async fn client<E: Environment>(env: E, n: u64, shared: Arc<Mutex<Shared>>) {
    let sock = env.net().bind(client_addr(n)).await.expect("a socket");
    let sock = Named::plain(env.clone(), sock);
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut seq = 0;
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
        env.trace(TraceEvent::ClientInvoke { client: n, seq, op });
        let request = RangedRequest {
            generation: FIRST_GENERATION,
            range: RangeId(range),
            request: Request {
                client: n,
                seq,
                command,
            },
        };
        let mut target = leaders.get(&range).copied().unwrap_or(1 + n % SERVERS);
        let result = loop {
            sock.send(server_addr(target), request.encode())
                .await
                .expect("a way to the server");
            let reply = loop {
                let (_, bytes) = sock.recv().await.expect("an answer");
                let answer = RangedResponse::decode(bytes).expect("an answer that can be read");
                if answer.response.seq == seq {
                    break answer.response.reply;
                }
            };
            match reply {
                Reply::Outcome(Outcome::Done) => break ClientResult::Done,
                Reply::Outcome(Outcome::Value(value)) => break ClientResult::Value(value),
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
        leaders.insert(range, target);
        env.trace(TraceEvent::ClientReturn {
            client: n,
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

/// Runs `seed` with the servers of `setup`.
#[must_use]
pub fn run(seed: u64, setup: Setup) -> Full {
    let mut of_run = config(seed);
    (of_run.net.p_drop, of_run.net.p_duplicate) = (0.0, 0.0);
    let mut sim = Sim::with_panic_decoder(of_run, &ananke_shard::frame::studio);
    let nodes: BTreeMap<u64, NodeId> = (1..=SERVERS).map(|id| (id, sim.add_node())).collect();
    let host = sim.add_node();
    for (&id, &node) in &nodes {
        let (env, server) = (sim.env(node), setup.server(id));
        env.clone().spawn("node", async move {
            let _ = ananke_shard::server::run(env, server).await;
        });
    }
    sim.run_for(BEFORE);
    let came = sim.trace_len();
    for id in &setup.slow {
        sim.slow_writes(nodes[id], is_a_table, SLOW);
    }
    let shared: Arc<Mutex<Shared>> = Arc::default();
    for n in 1..=CLIENTS {
        let env = sim.env(host);
        env.spawn("client", client(env.clone(), n, shared.clone()));
    }
    sim.run_for(LOAD);
    lock(&shared).ends = true;
    let end: Instant = sim.now() + LAST;
    while !lock(&shared).open.is_empty() && sim.now() < end {
        sim.run_for(SLICE);
    }
    let records = sim.trace();
    let id_of: BTreeMap<NodeId, u64> = nodes.iter().map(|(&id, &node)| (node, id)).collect();
    let mut now: BTreeMap<u64, usize> = BTreeMap::new();
    let mut most = now.clone();
    let (mut waits, mut elections) = (now.clone(), (0, 0));
    for (at, record) in records.iter().enumerate() {
        let Some(&server) = record.node.as_ref().and_then(|node| id_of.get(node)) else {
            continue;
        };
        let now = now.entry(server).or_default();
        match record.event {
            TraceEvent::MemtableRotated { .. } => *now += 1,
            TraceEvent::MemtableFlushed { .. } => *now -= 1,
            TraceEvent::EngineFull { .. } => *waits.entry(server).or_default() += 1,
            TraceEvent::RaftLeader { .. } if at >= came => elections.0 += 1,
            TraceEvent::RaftVote { .. } if at >= came => elections.1 += 1,
            _ => {}
        }
        let most = most.entry(server).or_default();
        *most = (*most).max(*now);
    }
    let shared = lock(&shared);
    Full {
        seed,
        setup,
        most,
        waits,
        elections,
        answers: (shared.answered, shared.open.len()),
        longest: shared.longest,
        records,
    }
}

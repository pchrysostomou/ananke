//! Five nodes or fewer and an operator, driven through the nodes' public sockets: what the
//! directed runs that register nodes and move ranges off the bootstrap nodes are built on
//! (D-159, D-168, D-180). A step that fails panics with the seed, so that a sweep over it
//! says which run to repeat.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, Network, NodeId, RebalancePhase, Socket};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::identity::Named;
use ananke_shard::movement::{MoveDriver, MoveStart, PATIENCE};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::{FIRST_RANGE, NODES, server_config};
use crate::raft::{self, server_addr};

/// The nodes of one run, each with the configuration it starts on, and the operator.
pub(crate) struct Cluster {
    pub(crate) sim: Sim,
    pub(crate) nodes: Vec<(NodeId, ServerConfig)>,
    pub(crate) operator: NodeId,
    pub(crate) seq: u64,
    /// Whether the nodes know who they are, so that the operator's requests have a head.
    // D-308
    pub(crate) named: bool,
}

/// Runs `node` on what its disk holds, at its first start or after a restart. A node that
/// stops on an error fails the run at once.
pub(crate) fn start(sim: &Sim, node: NodeId, config: ServerConfig) {
    let (env, seed) = (sim.env(node), sim.seed());
    env.clone().spawn("node", async move {
        if let Err(why) = ananke_shard::server::run(env, config).await {
            panic!("seed {seed}: node {node} stopped: {why}");
        }
    });
}

impl Cluster {
    /// The registration tests' one schedule: seed 159, on a network and a disk with no
    /// faults.
    #[cfg(test)]
    pub(crate) fn new(configs: impl IntoIterator<Item = ServerConfig>) -> Self {
        Self::with_sim(SimConfig::new(159), configs, start)
    }

    /// One node for each configuration, each started by `start`, an operator, and two
    /// seconds for every range to elect.
    pub(crate) fn with_sim(
        sim_config: SimConfig,
        configs: impl IntoIterator<Item = ServerConfig>,
        start: impl Fn(&Sim, NodeId, ServerConfig),
    ) -> Self {
        let mut sim = Sim::with_panic_decoder(sim_config, &ananke_shard::frame::studio);
        let nodes = configs
            .into_iter()
            .map(|config| {
                let at = sim.add_node();
                start(&sim, at, config.clone());
                (at, config)
            })
            .collect();
        let operator = sim.add_node();
        sim.run_for(Duration::from_secs(2));
        Self {
            sim,
            nodes,
            operator,
            seq: 0,
            named: false,
        }
    }

    /// Server `id`'s node, and the configuration it starts on.
    pub(crate) fn node(&self, id: u64) -> (NodeId, ServerConfig) {
        self.nodes[usize::try_from(id - 1).expect("small")].clone()
    }

    /// Cuts `node` off from every other server, and from no operator.
    // D-167
    pub(crate) fn isolate(&mut self, node: NodeId) {
        let others: Vec<NodeId> = self
            .nodes
            .iter()
            .map(|(other, _)| *other)
            .filter(|other| *other != node)
            .collect();
        self.sim.partition(&[node], &others);
    }

    /// The operator's node, for a client that a run has beside the operator's requests.
    // D-220
    pub(crate) fn operator(&self) -> SimEnv {
        self.sim.env(self.operator)
    }

    /// Puts `count` values at `key` in the first user range, one after another.
    pub(crate) fn write_first_range(&mut self, key: &Bytes, count: u8) {
        for value in 0..count {
            let put = Command::Put {
                key: key.clone(),
                value: Bytes::from(vec![value]),
            };
            assert_eq!(
                self.call(FIRST_RANGE, put),
                Reply::Outcome(Outcome::Done),
                "seed {}: put {value} of {count}",
                self.sim.seed()
            );
        }
    }

    /// The answer of `range`'s leader to one request, 300 ms after it is sent.
    pub(crate) fn call(&mut self, range: u64, command: Command) -> Reply {
        let leader = raft::leader_of_range(&self.sim, range);
        self.call_at(range, command, server_addr(leader))
    }

    /// [`call`](Self::call), of the server at `target`.
    pub(crate) fn call_at(&mut self, range: u64, command: Command, target: SocketAddr) -> Reply {
        let (seq, answer) = self.send_at(range, command, target);
        self.sim.run_for(Duration::from_millis(300));
        answer.lock().unwrap().take().unwrap_or_else(|| {
            panic!(
                "seed {}: no reply from {target} to operator request {seq} for range {range}",
                self.sim.seed()
            )
        })
    }

    /// Sends one request and leaves the clock where it is: the request's number, and where
    /// its answer goes once it comes.
    pub(crate) fn send_at(
        &mut self,
        range: u64,
        command: Command,
        target: SocketAddr,
    ) -> (u64, Arc<Mutex<Option<Reply>>>) {
        self.send_as(80, range, command, target)
    }

    /// [`send_at`](Self::send_at), as the client `client`.
    // D-277
    pub(crate) fn send_as(
        &mut self,
        client: u64,
        range: u64,
        command: Command,
        target: SocketAddr,
    ) -> (u64, Arc<Mutex<Option<Reply>>>) {
        self.seq += 1;
        let (seq, seed) = (self.seq, self.sim.seed());
        let env = self.sim.env(self.operator);
        let named = self.named;
        let answer = Arc::new(Mutex::new(None));
        let received = answer.clone();
        let request = RangedRequest {
            range: RangeId(range),
            generation: FIRST_GENERATION,
            request: Request {
                client,
                seq,
                command,
            },
        };
        env.clone().spawn("operator", async move {
            let asked = async {
                let socket = env.net().bind(raft::admin_addr(seq)).await?;
                let socket = if named {
                    Named::client(env.clone(), socket)
                } else {
                    Named::plain(env.clone(), socket)
                };
                socket.send(target, request.encode()).await?;
                let (_, bytes) = socket.recv().await?;
                RangedResponse::decode(bytes)
            };
            let reply = asked
                .await
                .unwrap_or_else(|why| panic!("seed {seed}: operator request {seq}: {why}"));
            assert_eq!(
                (reply.range, reply.response.client, reply.response.seq),
                (request.range, client, seq),
                "seed {seed}: the answer is another request's"
            );
            *received.lock().unwrap() = Some(reply.response.reply);
        });
        (seq, answer)
    }
}

/// `node`'s configuration, which names the bootstrap nodes' addresses and nobody else's.
pub(crate) fn config(node: u64) -> ServerConfig {
    server_config(
        node,
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// The operator's registration of `node`, which is not in the register, at `address` in range 0 (Q8).
pub(crate) fn add(node: u64, address: impl ToString) -> Command {
    Command::AddNode {
        node,
        address: Bytes::from(address.to_string()),
        replaces: Some(0),
        store: None,
    }
}

/// The operator's word that `node` at `address`, which was added once, is to go (Q8).
// D-277
pub(crate) fn remove(node: u64, address: impl ToString) -> Command {
    Command::RemoveNode {
        node,
        address: Bytes::from(address.to_string()),
        replaces: Some(1),
    }
}

/// How the operator's move ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MoveResult {
    Finished(RebalancePhase),
    Ineligible,
    /// The destination still holds a replica.
    // D-234
    Occupied,
    /// The range's leader has another descriptor.
    // D-234
    Changed,
    /// The range's leader or the destination gave no answer, and nothing has begun. Only an operator who
    /// asks again hears of it ([`ask_for_move`]): under [`start_move`] it fails the run.
    // D-267
    Unavailable,
}

/// Runs the operator's move on a socket of its own, and hands back where its result will
/// be. The driver has the range layer's variants of the cluster's first node, since a
/// rebalancer is part of that layer.
pub(crate) fn start_move(
    cluster: &mut Cluster,
    initial: RangeDescriptor,
    from: u64,
    to: u64,
) -> Arc<Mutex<Option<MoveResult>>> {
    move_by_an_operator(cluster, initial, (from, to), false)
}

/// As [`start_move`], for an operator who asks again where nobody answers.
// D-267
pub(crate) fn ask_for_move(
    cluster: &mut Cluster,
    initial: RangeDescriptor,
    from: u64,
    to: u64,
) -> Arc<Mutex<Option<MoveResult>>> {
    move_by_an_operator(cluster, initial, (from, to), true)
}

fn move_by_an_operator(
    cluster: &mut Cluster,
    initial: RangeDescriptor,
    (from, to): (u64, u64),
    asks_again: bool,
) -> Arc<Mutex<Option<MoveResult>>> {
    cluster.seq += 1;
    let (seq, seed) = (cluster.seq, cluster.sim.seed());
    let variants = cluster.nodes[0].1.range_variants;
    let env = cluster.sim.env(cluster.operator);
    let observed = Arc::new(Mutex::new(None));
    let finished = observed.clone();
    env.clone().spawn("operator move", async move {
        let ended = drive_move(env, seq, variants, &initial, (from, to), asks_again)
            .await
            .unwrap_or_else(|why| panic!("seed {seed}: the move of {from} to {to}: {why}"));
        *finished.lock().unwrap() = Some(ended);
    });
    observed
}

/// Has an operator's driver register `node`, and says whether range 0 answered with its record.
// D-277
#[cfg(test)]
pub(crate) fn register(cluster: &mut Cluster, node: u64) -> Arc<Mutex<Option<bool>>> {
    cluster.seq += 1;
    let (seq, env) = (cluster.seq, cluster.operator());
    let roots = (1..=NODES).map(|id| (ServerId(id), server_addr(id)));
    let roots = roots.collect();
    let observed = Arc::new(Mutex::new(None));
    let registered = observed.clone();
    env.clone().spawn("operator registers", async move {
        let (at, wait) = (raft::admin_addr(seq), Duration::from_millis(100));
        let driver = MoveDriver::bind(env, at, 800 + seq, roots, wait).await;
        let mut driver = driver.expect("the operator's socket");
        let answer = driver.register_node(ServerId(node), server_addr(node));
        *registered.lock().unwrap() = Some(answer.await.expect("range 0 answers"));
    });
    observed
}

/// Asks for the move, then polls until the driver observes its end. A completed poll is
/// idempotent.
async fn drive_move<E: Environment>(
    env: E,
    seq: u64,
    variants: RangeVariants,
    initial: &RangeDescriptor,
    (from, to): (u64, u64),
    asks_again: bool,
) -> io::Result<MoveResult> {
    let roots = (1..=NODES)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let mut driver = MoveDriver::bind(
        env.clone(),
        raft::admin_addr(seq),
        800 + seq,
        roots,
        Duration::from_millis(100),
    )
    .await?
    .with_variants(variants);
    let mut attempt = match driver
        .begin(initial, ServerId(from), ServerId(to), PATIENCE)
        .await?
    {
        MoveStart::Started(attempt) => attempt,
        MoveStart::Ineligible => return Ok(MoveResult::Ineligible),
        MoveStart::Occupied => return Ok(MoveResult::Occupied),
        MoveStart::Changed => return Ok(MoveResult::Changed),
        MoveStart::Unavailable if asks_again => return Ok(MoveResult::Unavailable),
        MoveStart::Unavailable => {
            return Err(io::Error::other(
                "the operator could not reach the range or destination",
            ));
        }
    };
    for _ in 0..100 {
        let phase = driver.poll(&mut attempt).await?;
        if phase != RebalancePhase::Began {
            assert_eq!(driver.poll(&mut attempt).await?, phase);
            return Ok(MoveResult::Finished(phase));
        }
        env.clock().sleep(Duration::from_millis(40)).await;
    }
    Err(io::Error::other("no terminal observation for the move"))
}

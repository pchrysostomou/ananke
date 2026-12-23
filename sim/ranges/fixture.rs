//! Five nodes or fewer and an operator, driven through the nodes' public sockets: what
//! the directed runs of a range moved off the bootstrap nodes are built on (D-159, D-180).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Environment, Network, NodeId, Socket};
use ananke_raft::apply::Command;
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::server_config;
use crate::raft;

/// The nodes of one run, each with the configuration it starts on, and the operator.
pub(crate) struct Cluster {
    pub(crate) sim: Sim,
    pub(crate) nodes: Vec<(NodeId, ServerConfig)>,
    pub(crate) operator: NodeId,
    pub(crate) seq: u64,
}

/// Starts `node` on `config`. A node that stops on an error fails the run at once.
#[cfg(test)]
pub(crate) fn start(sim: &Sim, node: NodeId, config: ServerConfig) {
    let env = sim.env(node);
    env.clone().spawn("node", async move {
        ananke_shard::server::run(env, config).await.unwrap();
    });
}

impl Cluster {
    /// The cluster on a network and a disk with no faults, which the registration tests
    /// run at one seed.
    #[cfg(test)]
    pub(crate) fn new(configs: impl IntoIterator<Item = ServerConfig>) -> Self {
        Self::with_sim(SimConfig::new(159), configs, start)
    }

    /// One node for each configuration, each started by `start`, and two seconds for every
    /// range to elect.
    pub(crate) fn with_sim(
        sim: SimConfig,
        configs: impl IntoIterator<Item = ServerConfig>,
        start: impl Fn(&Sim, NodeId, ServerConfig),
    ) -> Self {
        let mut sim = Sim::with_panic_decoder(sim, &ananke_shard::frame::studio);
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
        }
    }

    /// The answer of `range`'s leader to one request, 300 ms after it is sent.
    #[cfg(test)]
    pub(crate) fn call(&mut self, range: u64, command: Command) -> Reply {
        let leader = raft::leader_of_range(&self.sim, range);
        self.call_at(range, command, raft::server_addr(leader))
    }

    /// [`call`](Self::call), of the server at `target`.
    #[cfg(test)]
    pub(crate) fn call_at(&mut self, range: u64, command: Command, target: SocketAddr) -> Reply {
        let (seq, answer) = self.send_at(range, command, target);
        self.sim.run_for(Duration::from_millis(300));
        answer.lock().unwrap().take().unwrap_or_else(|| {
            panic!("no reply from {target} to operator request {seq} for range {range}")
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
        self.seq += 1;
        let seq = self.seq;
        let env = self.sim.env(self.operator);
        let answer = Arc::new(Mutex::new(None));
        let received = answer.clone();
        let request = RangedRequest {
            range: RangeId(range),
            generation: FIRST_GENERATION,
            request: Request {
                client: 80,
                seq,
                command,
            },
        };
        env.clone().spawn("operator", async move {
            let socket = env.net().bind(raft::admin_addr(seq)).await.unwrap();
            socket.send(target, request.encode()).await.unwrap();
            let (_, bytes) = socket.recv().await.unwrap();
            let reply = RangedResponse::decode(bytes).unwrap();
            assert_eq!(reply.range, request.range);
            assert_eq!((reply.response.client, reply.response.seq), (80, seq));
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

/// The operator's registration of `node` at `address` in range 0 (Q8).
pub(crate) fn add(node: u64, address: impl ToString) -> Command {
    Command::AddNode {
        node,
        address: Bytes::from(address.to_string()),
    }
}

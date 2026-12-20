//! A node cluster and an operator connected through its public sockets.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Clock, Environment, Network, NodeId, Socket};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::{FIRST_RANGE, NODES, server_config};
use crate::raft::{self, server_addr};

pub(crate) struct Cluster {
    pub(crate) sim: Sim,
    pub(crate) nodes: Vec<(NodeId, ServerConfig)>,
    operator: NodeId,
    seq: u64,
}

pub(crate) fn start(sim: &Sim, node: NodeId, config: ServerConfig) {
    let env = sim.env(node);
    env.clone().spawn("node", async move {
        ananke_shard::server::run(env, config).await.unwrap();
    });
}

impl Cluster {
    #[cfg(test)]
    pub(crate) fn new(configs: impl IntoIterator<Item = ServerConfig>) -> Self {
        Self::with_sim(SimConfig::new(159), configs)
    }

    pub(crate) fn with_sim(
        sim_config: SimConfig,
        configs: impl IntoIterator<Item = ServerConfig>,
    ) -> Self {
        let mut sim = Sim::new(sim_config);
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

    pub(crate) fn write_first_range(&mut self, key: &Bytes, count: u8) {
        for value in 0..count {
            assert_eq!(
                self.call(
                    FIRST_RANGE,
                    Command::Put {
                        key: key.clone(),
                        value: Bytes::from(vec![value]),
                    },
                ),
                Reply::Outcome(Outcome::Done),
            );
        }
    }

    pub(crate) fn isolate(&mut self, victim: NodeId) {
        let peers: Vec<_> = self
            .nodes
            .iter()
            .map(|(node, _)| *node)
            .filter(|node| *node != victim)
            .collect();
        self.sim.partition(&[victim], &peers);
    }

    pub(crate) fn call(&mut self, range: u64, command: Command) -> Reply {
        let leader = raft::leader_of_range(&self.sim, range);
        self.call_at(range, command, server_addr(leader))
    }

    pub(crate) fn call_at(
        &mut self,
        range: u64,
        command: Command,
        target: std::net::SocketAddr,
    ) -> Reply {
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
        self.sim.run_for(Duration::from_millis(300));
        answer.lock().unwrap().take().unwrap_or_else(|| {
            panic!("no reply from {target} to operator request {seq} for range {range}")
        })
    }
}

pub(crate) fn config(node: u64) -> ServerConfig {
    server_config(
        node,
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

pub(crate) fn add(node: u64, address: impl ToString) -> Command {
    Command::AddNode {
        node,
        address: Bytes::from(address.to_string()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MoveResult {
    Finished(ananke_env::RebalancePhase),
    Ineligible,
}

/// Run the operator on a normal socket. A completed poll is idempotent.
pub(crate) fn start_move(
    cluster: &mut Cluster,
    initial: ananke_shard::descriptor::RangeDescriptor,
    from: u64,
    to: u64,
) -> Arc<Mutex<Option<MoveResult>>> {
    use ananke_env::RebalancePhase;
    use ananke_shard::movement::{MoveDriver, MoveStart};
    cluster.seq += 1;
    let seq = cluster.seq;
    let env = cluster.sim.env(cluster.operator);
    let observed = Arc::new(Mutex::new(None));
    let finished = observed.clone();
    env.clone().spawn("operator move", async move {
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
        .await
        .unwrap();
        let mut attempt = match driver
            .begin(
                &initial,
                ServerId(from),
                ServerId(to),
                Duration::from_secs(2),
            )
            .await
            .unwrap()
        {
            MoveStart::Started(attempt) => attempt,
            MoveStart::Ineligible => {
                *finished.lock().unwrap() = Some(MoveResult::Ineligible);
                return;
            }
            MoveStart::Unavailable => {
                panic!("the operator could not reach the range or destination")
            }
        };
        for _ in 0..100 {
            let phase = driver.poll(&mut attempt).await.unwrap();
            if phase != RebalancePhase::Began {
                assert_eq!(driver.poll(&mut attempt).await.unwrap(), phase);
                *finished.lock().unwrap() = Some(MoveResult::Finished(phase));
                return;
            }
            env.clock().sleep(Duration::from_millis(40)).await;
        }
        panic!("no terminal observation for the move");
    });
    observed
}

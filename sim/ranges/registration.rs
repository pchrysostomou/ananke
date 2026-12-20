//! Q8 operator requests through the node's normal socket and Raft apply paths.

use super::*;

struct Cluster {
    sim: Sim,
    nodes: Vec<(NodeId, ServerConfig)>,
    operator: NodeId,
    seq: u64,
}

fn start(sim: &Sim, node: NodeId, config: ServerConfig) {
    let env = sim.env(node);
    env.clone().spawn("node", async move {
        ananke_shard::server::run(env, config).await.unwrap();
    });
}

impl Cluster {
    fn new(configs: impl IntoIterator<Item = ServerConfig>) -> Self {
        let mut sim = Sim::new(SimConfig::new(159));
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

    fn restart(&mut self) {
        for (node, _) in &self.nodes {
            self.sim.crash(*node);
        }
        for (node, cfg) in &self.nodes {
            self.sim.restart(*node);
            start(&self.sim, *node, cfg.clone());
        }
        self.sim.run_for(Duration::from_secs(2));
    }

    fn call(&mut self, range: u64, command: Command) -> Reply {
        let leader = raft::leader_of_range(&self.sim, range);
        self.call_at(range, command, server_addr(leader))
    }

    fn call_at(&mut self, range: u64, command: Command, target: std::net::SocketAddr) -> Reply {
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

    fn installed(&self, node: u64) -> bool {
        self.sim.trace().iter().any(|r| matches!(r.event,
            TraceEvent::RaftSnapshot { server, range: FIRST_RANGE, taken: false, .. } if server == node))
    }
}

fn config(node: u64) -> ServerConfig {
    server_config(
        node,
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

fn add(node: u64, address: impl ToString) -> Command {
    Command::AddNode {
        node,
        address: Bytes::from(address.to_string()),
    }
}

fn remove(node: u64, address: impl ToString) -> Command {
    Command::RemoveNode {
        node,
        address: Bytes::from(address.to_string()),
    }
}

fn value(bytes: impl ToString) -> Reply {
    Reply::Outcome(Outcome::Value(Some(Bytes::from(bytes.to_string()))))
}

#[test]
fn the_root_retains_a_draining_nodes_address_across_restart() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let addr = server_addr(4);
    let absent = Reply::Outcome(Outcome::Value(None));
    let active = value(addr);
    let draining = value(format!("draining {addr}"));
    let lookup = Command::LookupNode { node: 4 };
    assert_eq!(cluster.call(ROOT_RANGE, lookup.clone()), absent);
    assert!(matches!(
        cluster.call(FIRST_RANGE, add(4, addr)),
        Reply::RangeMismatch { .. }
    ));
    assert_eq!(cluster.call(ROOT_RANGE, add(4, addr)), active);
    assert_eq!(cluster.call(ROOT_RANGE, add(4, addr)), active);
    assert_eq!(cluster.call(ROOT_RANGE, add(5, addr)), absent);
    assert_eq!(cluster.call(ROOT_RANGE, remove(1, server_addr(1))), absent);
    assert_eq!(cluster.call(ROOT_RANGE, remove(4, "[::1]:82")), absent);
    assert_eq!(cluster.call(ROOT_RANGE, add(6, "bad")), absent);
    assert_eq!(cluster.call(ROOT_RANGE, lookup.clone()), active);
    assert_eq!(cluster.call(ROOT_RANGE, remove(4, addr)), draining);
    assert_eq!(cluster.call(ROOT_RANGE, remove(4, addr)), draining);
    cluster.restart();
    assert_eq!(cluster.call(ROOT_RANGE, lookup), draining);
    assert_eq!(
        cluster.call(ROOT_RANGE, Command::LookupNode { node: 1 }),
        value(server_addr(1))
    );
    assert_eq!(cluster.call(ROOT_RANGE, add(4, addr)), active);
    let trace = cluster.sim.trace();
    for (node, _) in &cluster.nodes {
        let events: Vec<_> = trace
            .iter()
            .filter(|r| r.node == Some(*node))
            .filter_map(|r| match r.event {
                TraceEvent::NodeAdded { node } => Some((node, true)),
                TraceEvent::NodeRemoved { node } => Some((node, false)),
                _ => None,
            })
            .collect();
        assert_eq!(events, [(4, true), (4, false), (4, true)]);
    }
}

#[test]
fn a_joined_leader_reaches_another_learner_at_its_registered_address() {
    let last_address = "[::1]:14835".parse().unwrap();
    let mut cluster = Cluster::new((1..=5).map(|id| {
        let mut cfg = config(id);
        cfg.raft.snapshot_threshold = 4;
        assert!(cfg.servers.iter().all(|(id, _)| id.0 <= 3));
        if id == 5 {
            cfg.listen = last_address;
        }
        cfg
    }));
    for (node, addr) in [(4, server_addr(4)), (5, last_address)] {
        assert_eq!(cluster.call(ROOT_RANGE, add(node, addr)), value(addr));
    }
    for i in 0..8 {
        let put = Command::Put {
            key: Bytes::from_static(b"k0"),
            value: Bytes::from(vec![i]),
        };
        assert_eq!(
            cluster.call(FIRST_RANGE, put),
            Reply::Outcome(Outcome::Done)
        );
    }
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let first = Command::Change {
        voters: vec![leader, leader % 3 + 1, 4],
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, first),
        Reply::Outcome(Outcome::Done)
    );
    cluster.sim.run_for(Duration::from_secs(2));
    assert!(
        cluster.installed(4),
        "the first learner received the range snapshot"
    );
    let transfer = Command::Transfer { to: 4 };
    assert_eq!(
        cluster.call(FIRST_RANGE, transfer),
        Reply::Outcome(Outcome::Done)
    );
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(
        raft::leader_of_range(&cluster.sim, FIRST_RANGE),
        4,
        "a node with no root replica leads the range"
    );
    let second = Command::Change {
        voters: vec![leader, 4, 5],
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, second),
        Reply::Outcome(Outcome::Done)
    );
    cluster.sim.run_for(Duration::from_secs(2));
    assert!(
        cluster.installed(5),
        "the joined leader sent a snapshot to the address in range 0"
    );
    assert!(cluster.sim.trace().iter().any(|r| matches!(&r.event,
        TraceEvent::RaftConfig { server: 5, range: FIRST_RANGE, old, joint: false, .. } if old.contains(&4) && old.contains(&5))),
        "the second learner received the final plain configuration");

    let Reply::Outcome(Outcome::Value(Some(found))) = cluster.call(
        META_RANGE,
        Command::Lookup {
            key: Bytes::from_static(b"k0"),
        },
    ) else {
        panic!("meta did not return the moved descriptor")
    };
    let descriptor = ananke_shard::descriptor::RangeDescriptor::decode(found).unwrap();
    assert_eq!(
        descriptor.generation,
        FIRST_GENERATION + 2,
        "one generation for each completed change"
    );
    let voters: BTreeSet<_> = descriptor.voters.iter().map(|server| server.0).collect();
    assert_eq!(voters, BTreeSet::from([leader, 4, 5]));

    // The moved voters still form a quorum when the root and meta groups are down.
    for (node, _) in &cluster.nodes[..3] {
        cluster.sim.crash(*node);
    }
    cluster.sim.run_for(Duration::from_secs(2));
    assert!(matches!(
        cluster.call_at(FIRST_RANGE, Command::DescribeRange, last_address),
        Reply::NotLeader { .. }
    ));
    let start = cluster.sim.trace().len();
    assert_eq!(
        cluster.call_at(FIRST_RANGE, Command::DescribeRange, server_addr(4)),
        Reply::Outcome(Outcome::Value(Some(descriptor.encode())))
    );
    let trace = cluster.sim.trace();
    assert!(
        trace[start..].iter().any(|r| matches!(&r.event,
        TraceEvent::RangeDescriptorRead { server: 4, range: FIRST_RANGE, index, applied,
            generation: Some(3), voters: read_voters, .. }
            if applied >= index && read_voters.iter().copied().collect::<BTreeSet<_>>() == voters))
    );
    assert!(!trace[start..].iter().any(|r| matches!(
        &r.event,
        TraceEvent::RaftProposed {
            range: FIRST_RANGE,
            ..
        }
    )));
}

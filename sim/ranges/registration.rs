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
    raft::payload_is_well_formed(&trace, &raft::Cluster::Node.hosted()).unwrap();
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
        Reply::NotLeader {
            leader: Some(ServerId(4))
        }
    ));
    let start = cluster.sim.trace().len();
    assert_eq!(
        cluster.call_at(FIRST_RANGE, Command::DescribeRange, server_addr(4)),
        Reply::Outcome(Outcome::Value(Some(descriptor.encode())))
    );
    let trace = cluster.sim.trace();
    raft::payload_is_well_formed(&trace, &raft::Cluster::Node.hosted()).unwrap();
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MoveResult {
    Finished(ananke_env::RebalancePhase),
    Ineligible,
}

/// Run the operator on a normal socket. A completed poll is idempotent.
fn start_move(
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

#[test]
fn the_operator_abandons_a_lost_change_and_retries_one_replica_after_the_heal() {
    use ananke_env::RebalancePhase::{Abandoned, Began, Done};
    use ananke_shard::descriptor::RangeDescriptor;
    let mut cluster = Cluster::new((1..=4).map(|id| {
        let mut cfg = config(id);
        cfg.raft.snapshot_threshold = 4;
        cfg
    }));
    assert_eq!(
        cluster.call(ROOT_RANGE, add(4, server_addr(4))),
        value(server_addr(4))
    );
    for i in 0..8 {
        assert_eq!(
            cluster.call(
                FIRST_RANGE,
                Command::Put {
                    key: Bytes::from_static(b"k0"),
                    value: Bytes::from(vec![i])
                }
            ),
            Reply::Outcome(Outcome::Done)
        );
    }
    let locate = Command::Lookup {
        key: Bytes::from_static(b"k0"),
    };
    let Reply::Outcome(Outcome::Value(Some(bytes))) = cluster.call(META_RANGE, locate.clone())
    else {
        panic!("missing initial descriptor");
    };
    let initial = RangeDescriptor::decode(bytes).unwrap();
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let learner = cluster.nodes[3].0;
    let bootstrap: Vec<_> = cluster.nodes[..3].iter().map(|(node, _)| *node).collect();
    cluster.sim.partition(&[learner], &bootstrap);
    let start_record = cluster.sim.trace_len();
    let lost = start_move(&mut cluster, initial.clone(), leader, 4);
    cluster.sim.run_for(Duration::from_millis(250));
    let before = cluster.sim.trace_from(start_record);
    assert!(before.iter().any(|r| matches!(
        &r.event,
        TraceEvent::RaftChangeAccepted { range: FIRST_RANGE, voters, .. } if voters.contains(&4)
    )));
    assert!(!before.iter().any(|r| matches!(
        &r.event,
        TraceEvent::RaftConfig {
            range: FIRST_RANGE,
            joint: true,
            ..
        }
    )));
    let (crashed, cfg) = cluster.nodes[leader as usize - 1].clone();
    cluster.sim.crash(crashed);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(*lost.lock().unwrap(), Some(MoveResult::Finished(Abandoned)));

    cluster.sim.heal();
    cluster.sim.restart(crashed);
    start(&cluster.sim, crashed, cfg);
    cluster.sim.run_for(Duration::from_secs(2));
    let retried = start_move(&mut cluster, initial.clone(), leader, 4);
    for _ in 0..100 {
        cluster.sim.run_for(Duration::from_millis(20));
        if retried.lock().unwrap().is_some() {
            break;
        }
    }
    assert_eq!(*retried.lock().unwrap(), Some(MoveResult::Finished(Done)));
    let Reply::Outcome(Outcome::Value(Some(bytes))) = cluster.call(META_RANGE, locate) else {
        panic!("missing final descriptor");
    };
    let final_descriptor = RangeDescriptor::decode(bytes).unwrap();
    assert_eq!(final_descriptor.generation, initial.generation + 1);
    assert_eq!(
        Some(final_descriptor.voters.clone()),
        initial.moved_voters(ServerId(leader), ServerId(4))
    );
    // Both endpoints validate an operator that acts on an old placement.
    let stale = Command::MoveReplica {
        generation: initial.generation,
        from: 4,
        to: leader,
    };
    assert!(matches!(
        cluster.call(FIRST_RANGE, stale.clone()),
        Reply::RangeMismatch { descriptors } if descriptors == [final_descriptor.encode()]
    ));
    assert!(matches!(
        cluster.call(ROOT_RANGE, stale),
        Reply::RangeMismatch { .. }
    ));
    let expected: Vec<_> = final_descriptor.voters.iter().map(|v| v.0).collect();
    let original: Vec<_> = initial.voters.iter().map(|v| v.0).collect();
    // The old voter, still holding its replica, cannot be chosen for a return move.
    let readd = start_move(&mut cluster, final_descriptor, 4, leader);
    cluster.sim.run_for(Duration::from_millis(250));
    assert_eq!(*readd.lock().unwrap(), Some(MoveResult::Ineligible));
    let trace = cluster.sim.trace();
    raft::payload_is_well_formed(&trace, &raft::Cluster::Node.hosted()).unwrap();
    let records = &trace[start_record..];
    let phases: Vec<_> = records
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RebalanceMove {
                range: FIRST_RANGE,
                from,
                to: 4,
                phase,
            } if from == leader => Some(phase),
            _ => None,
        })
        .collect();
    assert_eq!(phases, [Began, Abandoned, Began, Done]);
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r.event, TraceEvent::RebalanceMove { phase: Began, .. }))
            .count(),
        2
    );
    let caught_up = records
        .iter()
        .position(|r| {
            matches!(
                r.event,
                TraceEvent::RaftLearnerRound {
                    range: FIRST_RANGE,
                    learner: 4,
                    caught_up: true,
                    ..
                }
            )
        })
        .expect("the incoming voter finished a round");
    let joint = records
        .iter()
        .position(|r| {
            matches!(&r.event,
                TraceEvent::RaftConfig { range: FIRST_RANGE, old, new, joint: true, .. }
                    if old == &original && new == &expected
            )
        })
        .expect("one joint entry replaced the outgoing voter");
    assert!(caught_up < joint);
    let mut checker = ananke_raft::invariants::Checker::for_membership(
        NODES as usize,
        config(1).raft.election_ticks.0,
    );
    checker.extend(crate::traced(&cluster.sim.trace()));
    checker.verdict().unwrap();
}

/// Seed 159. The first install creates the joining learner. The second updates
/// an existing voter that missed the change. Each restored core must state
/// the voters it will actually use before reporting its installed floor.
#[test]
fn the_joining_and_retained_replicas_state_their_membership_after_install() {
    let mut cluster = Cluster::new((1..=4).map(|id| {
        let mut cfg = config(id);
        cfg.raft.snapshot_threshold = 4;
        cfg
    }));
    assert_eq!(
        cluster.call(ROOT_RANGE, add(4, server_addr(4))),
        value(server_addr(4))
    );
    let write = |cluster: &mut Cluster, n: u8| {
        for i in 0..n {
            assert_eq!(
                cluster.call(
                    FIRST_RANGE,
                    Command::Put {
                        key: Bytes::from_static(b"k0"),
                        value: Bytes::from(vec![i]),
                    }
                ),
                Reply::Outcome(Outcome::Done)
            );
        }
    };
    write(&mut cluster, 8);
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let retained = leader % 3 + 1;
    let lagging = cluster.nodes[retained as usize - 1].0;
    let others: Vec<_> = cluster
        .nodes
        .iter()
        .map(|(node, _)| *node)
        .filter(|n| *n != lagging)
        .collect();
    cluster.sim.partition(&[lagging], &others);
    let from = cluster.sim.trace_len();
    let mut final_voters = vec![leader, retained, 4];
    final_voters.sort_unstable();
    assert_eq!(
        cluster.call(
            FIRST_RANGE,
            Command::Change {
                voters: final_voters.clone()
            }
        ),
        Reply::Outcome(Outcome::Done)
    );
    cluster.sim.run_for(Duration::from_secs(3));
    write(&mut cluster, 12);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(2));

    let records = cluster.sim.trace();
    for (server, voters) in [(4, vec![1, 2, 3]), (retained, final_voters)] {
        let (switch, floor) = records
            .iter()
            .enumerate()
            .skip(from)
            .find_map(|(i, r)| match r.event {
                TraceEvent::RaftSnapshot {
                    server: who,
                    range: FIRST_RANGE,
                    taken: false,
                    last_index,
                    ..
                } if who == server => Some((i, last_index)),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no live install on server {server}"));
        if server == 4 {
            assert!(
                records[from..switch].iter().any(|r| {
                    r.node.is_some_and(|node| u64::from(node.get()) == server)
                        && matches!(r.event, TraceEvent::RangeCreated {
                        range: FIRST_RANGE, cause: ananke_env::RangeCause::Snapshot, floor_index, ..
                    } if floor_index == floor)
                }),
                "the joining server's install did not create its replica at {floor}"
            );
        } else {
            let previous = records[..switch].iter().rev().find_map(|r| match &r.event {
                TraceEvent::RaftConfig {
                    server: who,
                    range: FIRST_RANGE,
                    old,
                    joint,
                    new,
                    ..
                } if *who == server => Some((old.as_slice(), *joint, new.as_slice())),
                _ => None,
            });
            assert_eq!(
                previous,
                Some((&[1, 2, 3][..], false, &[][..])),
                "the retained voter must still be using the original configuration before its install"
            );
        }
        let recovery = records[switch + 1..]
            .iter()
            .position(|r| {
                matches!(r.event,
                    TraceEvent::RaftRecovered { server: who, range: FIRST_RANGE, applied, .. }
                        if who == server && applied == floor
                )
            })
            .expect("the replica recovered at the installed floor")
            + switch
            + 1;
        assert!(
            matches!(&records[recovery - 1].event,
                TraceEvent::RaftConfig { server: who, range: FIRST_RANGE, index, old, joint: false, new, .. }
                    if *who == server && *index >= floor && old == &voters && new.is_empty()
            ),
            "server {server} recovered at {floor} without stating voters {voters:?}"
        );
    }
    let mut checker = ananke_raft::invariants::Checker::for_membership(
        NODES as usize,
        config(1).raft.election_ticks.0,
    );
    checker.extend(crate::traced(&records));
    checker.verdict().unwrap();
}

#[test]
fn a_silent_replica_collects_on_a_leader_read_and_rejoins_only_after_durable_removal() {
    collect_and_restart(false);
}

#[test]
fn a_whole_store_refusal_after_collection_cannot_recover_the_retired_replica() {
    collect_and_restart(true);
}

/// What a collection leaves: the cluster at the node's `RangeRemoved`, and what a check
/// after it needs.
struct Collected {
    cluster: Cluster,
    key: Bytes,
    departing: u64,
    victim: NodeId,
    cfg: ServerConfig,
    current: ananke_shard::descriptor::RangeDescriptor,
    old_incarnation: u64,
    cursor: usize,
}

/// Moves [`FIRST_RANGE`] off a follower that is cut off, heals, and runs until that node
/// has collected its replica.
fn collect() -> Collected {
    use ananke_env::{RangeRemovedCause, RebalancePhase};
    use ananke_shard::descriptor::RangeDescriptor;
    let mut cluster = Cluster::new((1..=4).map(|id| {
        let mut cfg = config(id);
        cfg.raft.snapshot_threshold = 4;
        cfg
    }));
    assert_eq!(
        cluster.call(ROOT_RANGE, add(4, server_addr(4))),
        value(server_addr(4))
    );
    let key = Bytes::from_static(b"k0");
    for i in 0..8 {
        assert_eq!(
            cluster.call(
                FIRST_RANGE,
                Command::Put {
                    key: key.clone(),
                    value: Bytes::from(vec![i])
                }
            ),
            Reply::Outcome(Outcome::Done)
        );
    }
    let locate = Command::Lookup { key: key.clone() };
    let Reply::Outcome(Outcome::Value(Some(bytes))) = cluster.call(META_RANGE, locate.clone())
    else {
        panic!("no placement")
    };
    let initial = RangeDescriptor::decode(bytes).unwrap();
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let departing = (1..=3).find(|n| *n != leader).unwrap();
    let mut commit_to_collection = None;
    let (victim, cfg) = cluster.nodes[departing as usize - 1].clone();
    let peers: Vec<_> = cluster
        .nodes
        .iter()
        .map(|(n, _)| *n)
        .filter(|n| *n != victim)
        .collect();
    cluster.sim.partition(&[victim], &peers);
    let attempt = start_move(&mut cluster, initial.clone(), departing, 4);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done))
    );
    let removed = |r: &ananke_env::sim::TraceRecord| {
        r.node == Some(victim)
            && matches!(
                r.event,
                TraceEvent::RangeRemoved {
                    range: FIRST_RANGE,
                    cause: RangeRemovedCause::Collected,
                    ..
                }
            )
    };
    assert!(!cluster.sim.trace().iter().any(removed));
    let Reply::Outcome(Outcome::Value(Some(bytes))) = cluster.call(META_RANGE, locate) else {
        panic!("no new placement")
    };
    let current = RangeDescriptor::decode(bytes).unwrap();
    assert_eq!(current.generation, initial.generation + 1);
    let trace = cluster.sim.trace();
    let index = trace
        .iter()
        .find_map(|r| match &r.event {
            TraceEvent::RangeDescriptor {
                range: FIRST_RANGE,
                index,
                generation,
                voters,
                ..
            } if *generation == current.generation && !voters.contains(&departing) => Some(*index),
            _ => None,
        })
        .expect("the final configuration applied");
    let committed = trace.iter().find(|r| matches!(r.event,
        TraceEvent::RaftCommit { range: FIRST_RANGE, index: through, .. } if through >= index
    )).expect("the final configuration committed").at;
    cluster.sim.heal();
    let mut cursor = cluster.sim.trace_len();
    let mut collected = None;
    for _ in 0..6000 {
        cluster.sim.run_for(Duration::from_millis(1));
        let events = cluster.sim.trace_from(cursor);
        cursor += events.len();
        if let Some(record) = events.iter().find(|r| removed(r)) {
            let TraceEvent::RangeRemoved {
                generation,
                incarnation,
                ..
            } = record.event
            else {
                unreachable!()
            };
            assert_eq!(generation, initial.generation);
            assert!(cluster.sim.now().duration_since(record.at) <= Duration::from_millis(1));
            commit_to_collection = Some(record.at.duration_since(committed));
            collected = Some(incarnation);
            break;
        }
    }
    let old_incarnation = collected.expect("the stale replica received the new leader's exclusion");
    eprintln!(
        "collection after configuration commit: {:?}",
        commit_to_collection.unwrap()
    );
    Collected {
        cluster,
        key,
        departing,
        victim,
        cfg,
        current,
        old_incarnation,
        cursor,
    }
}

/// A node that collected its replica refuses a client's request as a node that never held
/// one does (D-195's condition on the collection). A descriptor or a store left in the
/// node's tables would have it answer for ever as a node still creating the range, with
/// `NotLeader` and no leader.
#[test]
fn a_node_that_collected_its_replica_refuses_a_request_as_one_that_holds_none() {
    let Collected {
        mut cluster,
        key,
        departing,
        ..
    } = collect();
    assert_eq!(
        cluster.call_at(FIRST_RANGE, Command::Get { key }, server_addr(departing)),
        Reply::RangeMismatch {
            descriptors: Vec::new()
        }
    );
}

fn collect_and_restart(lose_store: bool) {
    use ananke_env::RebalancePhase;
    let Collected {
        mut cluster,
        key,
        departing,
        victim,
        cfg,
        current,
        old_incarnation,
        cursor,
    } = collect();
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    if lose_store {
        let env = cluster.sim.env(victim);
        env.clone().spawn("restart-after-loss", async move {
            ananke_raft::store::mark_store_lost(&env, &cfg.engine.dir, "lost after collection")
                .await
                .unwrap();
            ananke_shard::server::run(env, cfg).await.unwrap();
        });
    } else {
        start(&cluster.sim, victim, cfg);
    }
    cluster.sim.run_for(Duration::from_secs(1));
    if lose_store {
        assert!(cluster.sim.trace_from(cursor).iter().any(|r| matches!(
            r.event, TraceEvent::RaftRefused { server, .. } if server == departing
        )));
    }
    assert!(
        !cluster
            .sim
            .trace_from(cursor)
            .iter()
            .any(|r| matches!(r.event,
        TraceEvent::RaftRecovered{server,range:FIRST_RANGE,..} if server==departing))
    );
    assert_eq!(
        cluster.call_at(FIRST_RANGE, Command::ProbeReplica, server_addr(departing)),
        Reply::Outcome(Outcome::Value(None))
    );
    let back = start_move(&mut cluster, current, 4, departing);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *back.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done))
    );
    let records = cluster.sim.trace();
    assert!(records[cursor..].iter().any(|r| r.node==Some(victim) && matches!(r.event,TraceEvent::RangeCreated {range:FIRST_RANGE,incarnation,..} if incarnation!=old_incarnation)));
    let checker = ananke_shard::invariants::folded(&records);
    checker
        .verdict_of(ananke_shard::invariants::Fold::RemovalProof)
        .unwrap();
    checker
        .verdict_of(ananke_shard::invariants::Fold::RemovalDurability)
        .unwrap();
    checker.readd_window().verdict().unwrap();
    assert_eq!(
        cluster.call(FIRST_RANGE, Command::Get { key }),
        Reply::Outcome(Outcome::Value(Some(Bytes::from_static(&[7]))))
    );
}

/// PROTOTYPE(readd-vote): a range that comes back to a node which collected its replica.
/// Servers by part: the leader, `cut` (a voter cut off before the first change), `departing`
/// (removed, collected, added back) and node 4 (added in its place).
mod returning {
    use super::*;
    use ananke_env::sim::TraceRecord;
    use ananke_env::{RangeCause, RangeRemovedCause, StartOver};
    use ananke_raft::Message;
    use ananke_shard::range_variant::RangeVariant;

    impl Cluster {
        fn seeded(seed: u64, configs: impl IntoIterator<Item = ServerConfig>) -> Self {
            let mut faults = SimConfig::new(seed);
            faults.net.delay_max = Duration::from_millis(3);
            faults.fs.latency_min = Duration::from_micros(50);
            faults.fs.latency_max = Duration::from_micros(500);
            let mut sim = Sim::new(faults);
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

        /// Sends `command` and returns at once: the answer lands in what this hands back.
        fn fire(
            &mut self,
            range: u64,
            command: Command,
            target: u64,
        ) -> Arc<Mutex<Option<Reply>>> {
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
                socket
                    .send(server_addr(target), request.encode())
                    .await
                    .unwrap();
                let (_, bytes) = socket.recv().await.unwrap();
                let reply = RangedResponse::decode(bytes).unwrap();
                *received.lock().unwrap() = Some(reply.response.reply);
            });
            answer
        }

        fn try_call(&mut self, range: u64, command: Command, target: u64) -> Option<Reply> {
            let answer = self.fire(range, command, target);
            self.sim.run_for(Duration::from_millis(100));
            answer.lock().unwrap().take()
        }

        /// Asks every node in turn until one answers with an outcome.
        fn ask(&mut self, range: u64, command: Command, among: &[u64]) -> Outcome {
            for turn in 0..200 {
                let target = among[turn % among.len()];
                if let Some(Reply::Outcome(outcome)) =
                    self.try_call(range, command.clone(), target)
                {
                    return outcome;
                }
            }
            panic!("no outcome for {command:?} on range {range} from {among:?}");
        }

        fn id(&self, server: u64) -> NodeId {
            self.nodes[usize::try_from(server).unwrap() - 1].0
        }

        /// Steps the run until `found` picks a record out of what is new, for at most `limit`.
        fn until<T>(
            &mut self,
            cursor: &mut usize,
            step: Duration,
            limit: Duration,
            found: impl Fn(&TraceRecord) -> Option<T>,
        ) -> Option<T> {
            let deadline = self.sim.now() + limit;
            loop {
                let events = self.sim.trace_from(*cursor);
                for (at, record) in events.iter().enumerate() {
                    if let Some(value) = found(record) {
                        *cursor += at + 1;
                        return Some(value);
                    }
                }
                *cursor += events.len();
                if self.sim.now() >= deadline {
                    return None;
                }
                self.sim.run_for(step);
            }
        }
    }

    fn put(i: u8) -> Command {
        Command::Put {
            key: Bytes::from_static(b"k0"),
            value: Bytes::from(vec![i]),
        }
    }

    fn change(voters: &[u64]) -> Command {
        let mut voters = voters.to_vec();
        voters.sort_unstable();
        Command::Change { voters }
    }

    /// The cluster once `departing` is out of the range, with `cut` still cut off.
    struct Gone {
        cluster: Cluster,
        leader: u64,
        cut: u64,
        departing: u64,
        excluded_at: u64,
        cursor: usize,
    }

    /// [`left`], and then until the removed replica has been collected.
    fn gone(seed: u64, threshold: u64, variants: RangeVariants) -> Gone {
        let mut run = left(seed, threshold, variants);
        run.cluster
            .until(
                &mut run.cursor,
                Duration::from_millis(5),
                Duration::from_secs(20),
                |r| collected(r).then_some(()),
            )
            .expect("the removed replica was collected");
        run
    }

    fn collected(record: &TraceRecord) -> bool {
        matches!(
            record.event,
            TraceEvent::RangeRemoved {
                range: FIRST_RANGE,
                cause: RangeRemovedCause::Collected,
                ..
            }
        )
    }

    /// The cluster once the change that removes `departing` has completed.
    fn left(seed: u64, threshold: u64, variants: RangeVariants) -> Gone {
        let mut cluster = Cluster::seeded(
            seed,
            (1..=4).map(|id| {
                let mut cfg = config(id);
                cfg.raft.snapshot_threshold = threshold;
                cfg.range_variants = variants;
                cfg
            }),
        );
        cluster.ask(ROOT_RANGE, add(4, server_addr(4)), &[1, 2, 3]);
        for i in 0..8 {
            assert_eq!(cluster.ask(FIRST_RANGE, put(i), &[1, 2, 3]), Outcome::Done);
        }
        let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
        let mut others = (1..=3).filter(|n| *n != leader);
        let (cut, departing) = (others.next().unwrap(), others.next().unwrap());
        // Server `cut` hears nothing from here on; the system ranges move off it if it led one.
        let rest: Vec<_> = [leader, departing, 4].map(|n| cluster.id(n)).to_vec();
        let alone = [cluster.id(cut)];
        cluster.sim.partition(&alone, &rest);
        cluster.sim.run_for(Duration::from_secs(1));
        let mut cursor = cluster.sim.trace_len();
        assert_eq!(
            cluster.ask(FIRST_RANGE, change(&[leader, cut, 4]), &[leader]),
            Outcome::Done
        );
        let excluded_at = cluster
            .until(
                &mut cursor,
                Duration::from_millis(5),
                Duration::from_secs(5),
                |r| match &r.event {
                    TraceEvent::RangeDescriptor {
                        range: FIRST_RANGE,
                        generation,
                        voters,
                        ..
                    } if !voters.contains(&departing) => Some(*generation),
                    _ => None,
                },
            )
            .expect("the first change completed");
        Gone {
            cluster,
            leader,
            cut,
            departing,
            excluded_at,
            cursor,
        }
    }

    /// What a run showed.
    #[derive(Debug, Default)]
    struct Seen {
        excluded_at: u64,
        /// The generation, the voters and the floor the range came back with.
        created: Option<(u64, Vec<u64>, u64)>,
        refused: usize,
        retakes: usize,
        /// From the change's request to the creation, and to its last apply on the leader.
        took: Duration,
        finished: Option<Duration>,
        /// The returning learner's rounds: from, to, ticks, caught up.
        rounds: Vec<(u64, u64, u64, bool)>,
        /// A leader elected on the side of the two that hold no majority of any live
        /// configuration.
        usurper: Option<(u64, u64)>,
        committed_by_it: bool,
        completed: bool,
        verdict: Option<String>,
        /// The range layer's folds that failed.
        layer: Vec<String>,
    }

    fn refusals(records: &[TraceRecord]) -> (usize, usize) {
        let refused = records
            .iter()
            .filter(|r| {
                matches!(
                    r.event,
                    TraceEvent::RaftSnapshotStartOver {
                        range: FIRST_RANGE,
                        reason: StartOver::Outdated,
                        ..
                    }
                )
            })
            .count();
        let retakes = records
            .iter()
            .filter(|r| {
                matches!(
                    r.event,
                    TraceEvent::RaftSnapshotRestream {
                        range: FIRST_RANGE,
                        retake: true,
                        ..
                    }
                )
            })
            .count();
        (refused, retakes)
    }

    fn verdict(cluster: &Cluster) -> Option<String> {
        let mut checker = ananke_raft::invariants::Checker::for_membership(
            NODES as usize,
            config(1).raft.election_ticks.0,
        );
        checker.extend(crate::traced(&cluster.sim.trace()));
        checker.verdict().err().map(|e| format!("{e:?}"))
    }

    /// The proposed check, over the events the rebuild has today: a range comes back to a
    /// node only at or above the generation at which a leader's answer to that node said it
    /// had left.
    fn comes_back_below(records: &[TraceRecord]) -> Option<String> {
        let mut answers: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        let mut left: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        for record in records {
            let node = record.node.map(|node| u64::from(node.get()));
            match (&record.event, node) {
                (
                    TraceEvent::RangeCollectionAnswered {
                        range,
                        asker,
                        generation: Some(generation),
                        voters,
                        ..
                    },
                    _,
                ) if !voters.contains(asker) => {
                    let at = answers.entry((*range, *asker)).or_insert(*generation);
                    *at = (*at).max(*generation);
                }
                (
                    TraceEvent::RangeRemoved {
                        range,
                        cause: RangeRemovedCause::Collected,
                        ..
                    },
                    Some(node),
                ) => {
                    let at = *answers
                        .get(&(*range, node))
                        .expect("a removal follows an answer that left the node out");
                    let held = left.entry((*range, node)).or_insert(at);
                    *held = (*held).max(at);
                }
                (
                    TraceEvent::RangeCreated {
                        range, generation, ..
                    },
                    Some(node),
                ) => {
                    if let Some(at) = left.get(&(*range, node))
                        && generation < at
                    {
                        return Some(format!(
                            "ComesBackBelow: node {node} left range {range} at generation {at} \
                             and made a replica of it at generation {generation}"
                        ));
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Which of the range layer's folds fail over the whole run, the re-add window and the
    /// proposed check among them.
    fn layer(cluster: &Cluster) -> Vec<String> {
        use ananke_shard::invariants::{Fold, folded};
        let records = cluster.sim.trace();
        let checker = folded(&records);
        Fold::ALL
            .into_iter()
            .filter_map(|fold| {
                checker
                    .verdict_of(fold)
                    .err()
                    .map(|error| format!("{fold:?}: {error}"))
            })
            .chain(
                checker
                    .readd_window()
                    .verdict()
                    .err()
                    .map(|error| format!("ReaddWindow: {error}")),
            )
            .chain(comes_back_below(&records))
            .collect()
    }

    /// Counts the folds that failed, by name.
    fn tally(folds: &mut BTreeMap<String, usize>, failed: &[String]) {
        for line in failed {
            let name = line.split(':').next().unwrap_or_default().to_owned();
            *folds.entry(name).or_default() += 1;
        }
    }

    /// The claim's schedule: the re-add, and `{cut, departing}` cut from the others
    /// `after` the replica is made. Then five seconds, a heal and five more.
    fn claim(seed: u64, threshold: u64, variants: RangeVariants, after: Option<Duration>) -> Seen {
        let Gone {
            mut cluster,
            leader,
            cut,
            departing,
            excluded_at,
            mut cursor,
        } = gone(seed, threshold, variants);
        let from = cursor;
        let asked = cluster.sim.now();
        // Sent, and the run stepped from there: the cut has to fall on the return itself.
        let answer = cluster.fire(FIRST_RANGE, change(&[leader, departing, 4]), leader);
        let victim = cluster.id(departing);
        let made = cluster.until(
            &mut cursor,
            Duration::from_micros(100),
            Duration::from_secs(10),
            |r| match &r.event {
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE,
                    cause: RangeCause::Snapshot,
                    generation,
                    voters,
                    floor_index,
                    ..
                } if r.node == Some(victim) => {
                    Some((r.at, (*generation, voters.clone(), *floor_index)))
                }
                _ => None,
            },
        );
        assert_eq!(
            *answer.lock().unwrap(),
            Some(Reply::Outcome(Outcome::Done)),
            "the re-add was taken"
        );
        let mut seen = Seen {
            excluded_at,
            took: made.as_ref().map_or(Duration::ZERO, |(at, _)| at.duration_since(asked)),
            created: made.map(|(_, created)| created),
            ..Seen::default()
        };
        if let Some(after) = after {
            cluster.sim.run_for(after);
            let two = [cluster.id(cut), victim];
            let rest = [cluster.id(leader), cluster.id(4)];
            cluster.sim.heal();
            cluster.sim.partition(&two, &rest);
            let at = cluster.sim.trace_len();
            cluster.sim.run_for(Duration::from_secs(5));
            let records = cluster.sim.trace_from(at);
            seen.usurper = records.iter().find_map(|r| match r.event {
                TraceEvent::RaftLeader {
                    server,
                    range: FIRST_RANGE,
                    term,
                    ..
                } if server == cut || server == departing => Some((server, term)),
                _ => None,
            });
            seen.committed_by_it = seen.usurper.is_some_and(|(server, term)| {
                records.iter().any(|r| {
                    matches!(r.event,
                        TraceEvent::RaftCommit { server: by, range: FIRST_RANGE, term: t, .. }
                            if by == server && t == term)
                })
            });
            cluster.sim.heal();
        }
        cluster.sim.run_for(Duration::from_secs(5));
        let records = cluster.sim.trace_from(from);
        (seen.refused, seen.retakes) = refusals(&records);
        seen.rounds = records
            .iter()
            .filter_map(|r| match r.event {
                TraceEvent::RaftLearnerRound {
                    range: FIRST_RANGE,
                    learner,
                    from_index,
                    to_index,
                    ticks,
                    caught_up,
                } if learner == departing => Some((from_index, to_index, ticks, caught_up)),
                _ => None,
            })
            .collect();
        let mut wanted = vec![leader, departing, 4];
        wanted.sort_unstable();
        let last = records.iter().find(|r| {
            matches!(&r.event,
                TraceEvent::RangeDescriptor { range: FIRST_RANGE, generation, voters, .. }
                    if *generation == excluded_at + 1 && {
                        let mut voters = voters.clone();
                        voters.sort_unstable();
                        voters == wanted
                    })
        });
        seen.completed = last.is_some();
        seen.finished = last.map(|r| r.at.duration_since(asked));
        seen.verdict = verdict(&cluster);
        seen.layer = layer(&cluster);
        seen
    }

    fn without_the_rule() -> RangeVariants {
        RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval])
    }

    fn seeds() -> std::ops::Range<u64> {
        let n = std::env::var("RETURN_SEEDS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(5);
        0..n
    }

    const DEFAULT_THRESHOLD: u64 = 4096;

    /// The node as the rebuild has it: how often the range comes back below its removal, and
    /// what a cut at the moment of the return does.
    #[test]
    fn a_without_the_rule_a_returning_replica_elects_a_leader_of_the_old_configuration() {
        for (name, threshold) in [("default threshold", DEFAULT_THRESHOLD), ("threshold 4", 4)] {
            let (mut below, mut usurped, mut committed, mut caught, mut runs) = (0, 0, 0, 0, 0);
            let mut folds = BTreeMap::new();
            for seed in seeds() {
                let seen = claim(seed, threshold, without_the_rule(), Some(Duration::ZERO));
                tally(&mut folds, &seen.layer);
                eprintln!("{name}, seed {seed}: {seen:?}");
                runs += 1;
                below += usize::from(
                    seen.created
                        .as_ref()
                        .is_some_and(|(generation, _, _)| *generation < seen.excluded_at),
                );
                usurped += usize::from(seen.usurper.is_some());
                committed += usize::from(seen.committed_by_it);
                caught += usize::from(seen.verdict.is_some());
            }
            eprintln!(
                "WITHOUT, {name}: of {runs} runs, back below the removal {below}, a leader of the \
                 old configuration {usurped}, which committed {committed}, a Raft check failed \
                 {caught}; the range layer's folds that failed: {folds:?}"
            );
            if threshold == DEFAULT_THRESHOLD {
                assert_eq!(below, runs, "every ordinary re-add came back below its removal");
                assert!(caught > 0, "and a cut at the return broke the range");
            }
        }
    }

    /// The same runs with the rule: one refusal, one retake, a creation at or above the
    /// removal, no leader on the cut side, no check failed, and the change completes.
    #[test]
    fn b_with_the_rule_the_same_schedules_are_safe_and_the_change_completes() {
        for (name, threshold) in [("default threshold", DEFAULT_THRESHOLD), ("threshold 4", 4)] {
            for cut in [Some(Duration::ZERO), None] {
                let (mut refused, mut retakes, mut runs) = (0, 0, 0);
                let mut folds = BTreeMap::new();
                let (mut slowest, mut longest) = (Duration::ZERO, Duration::ZERO);
                for seed in seeds() {
                    let seen = claim(seed, threshold, RangeVariants::correct(), cut);
                    eprintln!("with, {name}, cut {cut:?}, seed {seed}: {seen:?}");
                    runs += 1;
                    refused += seen.refused;
                    retakes += seen.retakes;
                    tally(&mut folds, &seen.layer);
                    slowest = slowest.max(seen.took);
                    longest = longest.max(seen.finished.unwrap_or_default());
                    let (generation, _, _) = seen.created.clone().expect("the replica came back");
                    assert!(generation >= seen.excluded_at, "seed {seed}: {seen:?}");
                    assert_eq!(seen.usurper, None, "seed {seed}: {seen:?}");
                    assert_eq!(seen.verdict, None, "seed {seed}: {seen:?}");
                    assert!(seen.completed, "seed {seed}: {seen:?}");
                }
                eprintln!(
                    "WITH, {name}, cut {cut:?}: {runs} runs, {refused} refused streams, {retakes} \
                     retakes, slowest return {slowest:?}, longest change {longest:?}, folds \
                     that failed: {folds:?}"
                );
            }
        }
    }

    /// The two ways back without a re-add.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Late {
        /// The checkpoint the leader streamed to node 4 before the change, held on the wire
        /// with an old append, reaches the collected node. The leader cannot reach it.
        Checkpoint,
        /// An old append alone reaches it. The leader hears the refusal of a node it still
        /// tracks and streams its checkpoint from there.
        Append,
    }

    fn late(seed: u64, variants: RangeVariants, how: Late) -> Seen {
        let Gone {
            mut cluster,
            leader,
            cut,
            departing,
            excluded_at,
            mut cursor,
        } = gone(seed, DEFAULT_THRESHOLD, variants);
        let records = cluster.sim.trace();
        let frames: Vec<Bytes> = records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::MessageSent { to, payload, .. } if *to == server_addr(4) => {
                    Some(payload.clone())
                }
                _ => None,
            })
            .filter(|payload| {
                ananke_shard::frame::decode(payload).is_ok_and(|decoded| {
                    decoded.messages.iter().any(|tagged| {
                        tagged.range.get() == FIRST_RANGE
                            && matches!(tagged.frame.message, Message::InstallSnapshot { .. })
                    })
                })
            })
            .collect();
        let append = records
            .iter()
            .find_map(|r| match &r.event {
                TraceEvent::MessageSent { to, payload, .. } if *to == server_addr(departing) => {
                    ananke_shard::frame::decode(payload)
                        .is_ok_and(|decoded| {
                            decoded.messages.iter().all(|tagged| {
                                tagged.range.get() == FIRST_RANGE
                                    && matches!(tagged.frame.message, Message::AppendEntries { .. })
                            }) && !decoded.messages.is_empty()
                        })
                        .then(|| payload.clone())
                }
                _ => None,
            })
            .expect("an append of the range alone");
        assert!(!frames.is_empty(), "the leader streamed a checkpoint to node 4");
        let two = [cluster.id(cut), cluster.id(departing)];
        let rest = [cluster.id(leader), cluster.id(4)];
        let frames = match how {
            Late::Checkpoint => {
                cluster.sim.heal();
                cluster.sim.partition(&two, &rest);
                frames
            }
            Late::Append => Vec::new(),
        };
        let env = cluster.sim.env(cluster.operator);
        cluster.seq += 1;
        let from = raft::admin_addr(cluster.seq);
        env.clone().spawn("late messages", async move {
            let socket = env.net().bind(from).await.unwrap();
            socket.send(server_addr(departing), append).await.unwrap();
            env.clock().sleep(Duration::from_millis(5)).await;
            for frame in frames {
                socket.send(server_addr(departing), frame).await.unwrap();
                env.clock().sleep(Duration::from_millis(5)).await;
            }
        });
        let victim = cluster.id(departing);
        let start = cursor;
        let made = cluster.until(
            &mut cursor,
            Duration::from_micros(500),
            Duration::from_secs(2),
            |r| match &r.event {
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE,
                    cause: RangeCause::Snapshot,
                    generation,
                    voters,
                    floor_index,
                    ..
                } if r.node == Some(victim) => Some((*generation, voters.clone(), *floor_index)),
                _ => None,
            },
        );
        let mut seen = Seen {
            excluded_at,
            created: made,
            ..Seen::default()
        };
        cluster.sim.heal();
        cluster.sim.partition(&two, &rest);
        let at = cluster.sim.trace_len();
        cluster.sim.run_for(Duration::from_secs(5));
        let records = cluster.sim.trace_from(at);
        seen.usurper = records.iter().find_map(|r| match r.event {
            TraceEvent::RaftLeader {
                server,
                range: FIRST_RANGE,
                term,
                ..
            } if server == cut || server == departing => Some((server, term)),
            _ => None,
        });
        seen.committed_by_it = seen.usurper.is_some_and(|(server, term)| {
            records.iter().any(|r| {
                matches!(r.event,
                    TraceEvent::RaftCommit { server: by, range: FIRST_RANGE, term: t, .. }
                        if by == server && t == term)
            })
        });
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_secs(5));
        (seen.refused, seen.retakes) = refusals(&cluster.sim.trace_from(start));
        seen.verdict = verdict(&cluster);
        seen.layer = layer(&cluster);
        seen
    }

    #[test]
    fn c_a_replica_returns_without_a_re_add() {
        for how in [Late::Checkpoint, Late::Append] {
            let (mut below, mut usurped, mut committed, mut caught, mut runs) = (0, 0, 0, 0, 0);
            let mut refused = 0;
            let (mut folds, mut held) = (BTreeMap::new(), BTreeMap::new());
            for seed in seeds() {
                let seen = late(seed, without_the_rule(), how);
                tally(&mut folds, &seen.layer);
                eprintln!("late {how:?}, without, seed {seed}: {seen:?}");
                runs += 1;
                below += usize::from(
                    seen.created
                        .as_ref()
                        .is_some_and(|(generation, _, _)| *generation < seen.excluded_at),
                );
                usurped += usize::from(seen.usurper.is_some());
                committed += usize::from(seen.committed_by_it);
                caught += usize::from(seen.verdict.is_some());
                let seen = late(seed, RangeVariants::correct(), how);
                eprintln!("late {how:?}, with, seed {seed}: {seen:?}");
                assert_eq!(seen.created, None, "{how:?}, seed {seed}: {seen:?}");
                assert!(seen.refused >= 1, "{how:?}, seed {seed}: {seen:?}");
                assert_eq!(seen.usurper, None, "{how:?}, seed {seed}: {seen:?}");
                assert_eq!(seen.verdict, None, "{how:?}, seed {seed}: {seen:?}");
                refused += seen.refused;
                tally(&mut held, &seen.layer);
            }
            eprintln!(
                "LATE {how:?}, without: of {runs} runs, back below the removal {below}, a leader \
                 of the old configuration {usurped}, which committed {committed}, a Raft check \
                 failed {caught}, folds {folds:?}; with the rule {runs} runs, no replica made, \
                 {refused} refused streams, no such leader, no Raft check failed, folds {held:?}"
            );
            assert_eq!(below, runs, "{how:?}");
            assert!(caught > 0, "{how:?}");
        }
    }

    /// A leader that has taken a checkpoint since the removal streams that one: the rule
    /// then costs nothing.
    #[test]
    fn b2_a_checkpoint_taken_since_the_removal_is_admitted_at_once() {
        let (mut refused, mut runs) = (0, 0);
        let mut slowest = Duration::ZERO;
        for seed in seeds() {
            let Gone {
                mut cluster,
                leader,
                departing,
                excluded_at,
                ..
            } = gone(seed, 4, RangeVariants::correct());
            for i in 0..12 {
                assert_eq!(
                    cluster.ask(FIRST_RANGE, put(100 + i), &[leader]),
                    Outcome::Done
                );
            }
            let mut cursor = cluster.sim.trace_len();
            let from = cursor;
            let asked = cluster.sim.now();
            let _ = cluster.fire(FIRST_RANGE, change(&[leader, departing, 4]), leader);
            let victim = cluster.id(departing);
            let (at, made) = cluster
                .until(
                    &mut cursor,
                    Duration::from_micros(100),
                    Duration::from_secs(10),
                    |r| match r.event {
                        TraceEvent::RangeCreated {
                            range: FIRST_RANGE,
                            cause: RangeCause::Snapshot,
                            generation,
                            ..
                        } if r.node == Some(victim) => Some((r.at, generation)),
                        _ => None,
                    },
                )
                .expect("the replica came back");
            cluster.sim.run_for(Duration::from_secs(3));
            assert!(made >= excluded_at, "seed {seed}: {made} against {excluded_at}");
            assert_eq!(verdict(&cluster), None, "seed {seed}");
            refused += refusals(&cluster.sim.trace_from(from)).0;
            slowest = slowest.max(at.duration_since(asked));
            runs += 1;
        }
        eprintln!(
            "FRESH: {runs} runs, {refused} refused streams, slowest return {slowest:?}"
        );
        assert_eq!(refused, 0);
    }

    /// The node crashes at every tenth of a millisecond of the six before the collection's
    /// event and at every half of the thirty before those. What it finds at its start is a whole replica or a remembered removal, never
    /// neither, and the range then comes back at or above the removal.
    #[test]
    fn e_a_crash_anywhere_in_the_collection_forgets_nothing() {
        let mut found: BTreeMap<(bool, bool), usize> = BTreeMap::new();
        let mut runs = 0;
        for seed in seeds().take(4) {
            let clean = gone(seed, DEFAULT_THRESHOLD, RangeVariants::correct());
            let removed = clean
                .cluster
                .sim
                .trace()
                .iter()
                .find(|r| collected(r))
                .expect("it was collected")
                .at;
            drop(clean);
            for back in 0..120u64 {
                let ago = if back < 60 {
                    Duration::from_micros(100 * back)
                } else {
                    Duration::from_micros(6_000 + 500 * (back - 60))
                };
                let Gone {
                    mut cluster,
                    leader,
                    departing,
                    excluded_at,
                    ..
                } = left(seed, DEFAULT_THRESHOLD, RangeVariants::correct());
                let to_go = removed.duration_since(cluster.sim.now());
                cluster
                    .sim
                    .run_for(to_go.saturating_sub(ago));
                let (victim, cfg) =
                    cluster.nodes[usize::try_from(departing).unwrap() - 1].clone();
                let from = cluster.sim.trace_len();
                cluster.sim.crash(victim);
                cluster.sim.restart(victim);
                let env = cluster.sim.env(victim);
                let names: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
                let listed = names.clone();
                env.clone().spawn("restart", async move {
                    let parent = cfg.engine.dir.parent().unwrap().to_path_buf();
                    let found = env.fs().read_dir(&parent).await.unwrap();
                    *listed.lock().unwrap() = found;
                    ananke_shard::server::run(env, cfg).await.unwrap();
                });
                cluster.sim.run_for(Duration::from_millis(100));
                let marked = names
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|name| name.to_string_lossy().contains("-dynamic-r2-g"));
                let whole = cluster
                    .sim
                    .trace_from(from)
                    .iter()
                    .find_map(|r| match &r.event {
                        TraceEvent::RangesRestated { ranges, .. } if r.node == Some(victim) => {
                            Some(ranges.contains(&FIRST_RANGE))
                        }
                        _ => None,
                    })
                    .expect("the node restated its ranges");
                *found.entry((marked, whole)).or_default() += 1;
                assert!(marked || whole, "seed {seed}, {back}: gone and forgotten");
                // A whole replica goes silent again and is collected again.
                cluster.sim.run_for(Duration::from_secs(8));
                let from = cluster.sim.trace_len();
                assert_eq!(
                    cluster.ask(FIRST_RANGE, change(&[leader, departing, 4]), &[leader]),
                    Outcome::Done
                );
                cluster.sim.run_for(Duration::from_secs(3));
                let made = cluster
                    .sim
                    .trace_from(from)
                    .iter()
                    .find_map(|r| match r.event {
                        TraceEvent::RangeCreated {
                            range: FIRST_RANGE,
                            cause: RangeCause::Snapshot,
                            generation,
                            ..
                        } if r.node == Some(victim) => Some(generation),
                        _ => None,
                    })
                    .unwrap_or_else(|| panic!("seed {seed}, {back}: no return"));
                assert!(made >= excluded_at, "seed {seed}, {back}: {made}");
                assert_eq!(verdict(&cluster), None, "seed {seed}, {back}");
                runs += 1;
            }
        }
        eprintln!("CRASH: {runs} runs; (removal remembered, replica whole) at the start: {found:?}");
    }

    /// What the change costs: the same re-add, uncut, with the rule and without it.
    #[test]
    fn g_the_cost_of_the_refused_stream() {
        for (name, variants) in [
            ("without the rule", without_the_rule()),
            ("with the rule", RangeVariants::correct()),
        ] {
            let mut took: Vec<Duration> = Vec::new();
            let mut rounds: BTreeMap<Vec<bool>, usize> = BTreeMap::new();
            let mut folds = BTreeMap::new();
            for seed in seeds() {
                let seen = claim(seed, DEFAULT_THRESHOLD, variants, None);
                assert!(seen.completed, "seed {seed}: {seen:?}");
                assert_eq!(seen.verdict, None, "seed {seed}: {seen:?}");
                took.push(seen.finished.unwrap());
                tally(&mut folds, &seen.layer);
                *rounds.entry(seen.rounds.iter().map(|r| r.3).collect()).or_default() += 1;
            }
            took.sort();
            eprintln!(
                "COST, {name}: {} runs, the change took {:?} at the median, {:?} at most; \
                 learner rounds (whether each ended the catch-up): {rounds:?}; no Raft check \
                 failed; folds that failed: {folds:?}",
                took.len(),
                took[took.len() / 2],
                took[took.len() - 1]
            );
        }
    }

    /// The split form. P's leader holds a checkpoint from before the split. The node leaves
    /// R, collects it and then loses its whole store: P comes back to it from that
    /// checkpoint and replays the split. Hands back the generation of its removal from R,
    /// that of the R the replay made, if it made one, whether P replayed the split, and the
    /// first Raft check that failed.
    fn split_form(
        seed: u64,
        variants: RangeVariants,
    ) -> (u64, Option<u64>, bool, Option<String>, Vec<String>) {
        let mut cluster = Cluster::seeded(
            seed,
            (1..=4).map(|id| {
                let mut cfg = config(id);
                cfg.raft.snapshot_threshold = DEFAULT_THRESHOLD;
                cfg.range_variants = variants;
                cfg
            }),
        );
        cluster.ask(ROOT_RANGE, add(4, server_addr(4)), &[1, 2, 3]);
        for i in 0..8 {
            assert_eq!(cluster.ask(FIRST_RANGE, put(i), &[1, 2, 3]), Outcome::Done);
        }
        let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
        let mut others = (1..=3).filter(|n| *n != leader);
        let (third, departing) = (others.next().unwrap(), others.next().unwrap());
        // The checkpoint of P that stays is taken here.
        assert_eq!(
            cluster.ask(FIRST_RANGE, change(&[leader, departing, 4]), &[leader]),
            Outcome::Done
        );
        cluster.sim.run_for(Duration::from_secs(4));
        let from = cluster.sim.trace_len();
        let split = Command::Split {
            key: Bytes::from_static(b"k1"),
            right: 0,
        };
        assert_eq!(cluster.ask(FIRST_RANGE, split, &[leader]), Outcome::Done);
        cluster.sim.run_for(Duration::from_secs(1));
        let right = cluster
            .sim
            .trace_from(from)
            .iter()
            .find_map(|r| match r.event {
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Split,
                    ..
                } => Some(range),
                _ => None,
            })
            .expect("the split made R");
        let mut cursor = cluster.sim.trace_len();
        assert_eq!(
            cluster.ask(
                right,
                change(&[leader, third, 4]),
                &[leader, departing, 4]
            ),
            Outcome::Done
        );
        let excluded_at = cluster
            .until(
                &mut cursor,
                Duration::from_millis(5),
                Duration::from_secs(5),
                |r| match &r.event {
                    TraceEvent::RangeDescriptor {
                        range,
                        generation,
                        voters,
                        ..
                    } if *range == right && !voters.contains(&departing) => Some(*generation),
                    _ => None,
                },
            )
            .expect("R moved off the node");
        let (victim, cfg) = cluster.nodes[usize::try_from(departing).unwrap() - 1].clone();
        cluster
            .until(
                &mut cursor,
                Duration::from_millis(5),
                Duration::from_secs(20),
                |r| match r.event {
                    TraceEvent::RangeRemoved {
                        range,
                        cause: RangeRemovedCause::Collected,
                        ..
                    } if range == right && r.node == Some(victim) => Some(()),
                    _ => None,
                },
            )
            .expect("R was collected");
        let from = cluster.sim.trace_len();
        cluster.sim.crash(victim);
        cluster.sim.restart(victim);
        let env = cluster.sim.env(victim);
        env.clone().spawn("restart", async move {
            ananke_raft::store::mark_store_lost(&env, &cfg.engine.dir, "lost after collection")
                .await
                .unwrap();
            ananke_shard::server::run(env, cfg).await.unwrap();
        });
        cluster.sim.run_for(Duration::from_secs(10));
        let records = cluster.sim.trace_from(from);
        let again = records.iter().find_map(|r| match r.event {
            TraceEvent::RangeCreated {
                range, generation, ..
            } if range == right && r.node == Some(victim) => Some(generation),
            _ => None,
        });
        let replayed = records.iter().any(|r| {
            r.node == Some(victim)
                && matches!(r.event, TraceEvent::RangeSplit { range: FIRST_RANGE, .. })
        });
        (
            excluded_at,
            again,
            replayed,
            verdict(&cluster),
            layer(&cluster),
        )
    }

    /// What [`split_beside_a_returned_right_half`] saw.
    #[derive(Debug)]
    #[allow(dead_code)]
    struct Beside {
        /// R's generation at the node's removal from it, at its return, and at the install
        /// after the engine was lost.
        excluded_at: u64,
        back_at: Option<u64>,
        fed_at: Option<u64>,
        /// Whether P applied the split again on the node with that R in place.
        replayed_after: bool,
        /// Whether the replay made R a second time.
        made_again: bool,
        /// R's three keys and R's descriptor in the engine: of the node, and of the node that
        /// led R.
        on_the_node: (Vec<Option<Bytes>>, Option<u64>),
        on_the_feeder: (Vec<Option<Bytes>>, Option<u64>),
        raft: Option<String>,
        layer: Vec<String>,
    }

    /// The user keys of R, and the generation of R's descriptor, in the newest engine of a
    /// node that has just been stopped.
    fn in_the_engine(
        cluster: &mut Cluster,
        server: u64,
        right: u64,
        generation: u64,
    ) -> (Vec<Option<Bytes>>, Option<u64>) {
        let (node, cfg) = cluster.nodes[usize::try_from(server).unwrap() - 1].clone();
        cluster.sim.crash(node);
        cluster.sim.restart(node);
        let env = cluster.sim.env(node);
        let found = Arc::new(Mutex::new(None));
        let read = found.clone();
        env.clone().spawn("read the engine", async move {
            let mut engine = cfg.engine.clone();
            engine.dir = ananke_shard::reseed::generation_dir(&cfg.engine.dir, generation);
            let prefix = KeyPrefix::group(right);
            let (store, _) =
                ananke_raft::store::RaftStore::open_dir(env.clone(), engine, prefix.clone())
                    .await
                    .unwrap();
            let mut keys = Vec::new();
            for key in [&b"k1"[..], b"k11", b"k12"] {
                let key = ananke_raft::apply::user_key(key);
                keys.push(store.engine().get(&key).await.unwrap());
            }
            let descriptor = store
                .engine()
                .get(&prefix.descriptor_key())
                .await
                .unwrap()
                .and_then(|bytes| {
                    ananke_shard::descriptor::RangeDescriptor::decode(bytes).ok()
                })
                .map(|descriptor| descriptor.generation);
            *read.lock().unwrap() = Some((keys, descriptor));
        });
        cluster.sim.run_for(Duration::from_secs(2));
        found.lock().unwrap().take().expect("the engine was read")
    }

    /// ATTACK(readd-vote): the node leaves R and collects it, takes R back, and then loses its
    /// engine. P, which configuration names, has no checkpoint: its whole log brings it back,
    /// the split with it. R's leader reaches the node before P's does.
    fn split_beside_a_returned_right_half(seed: u64, variants: RangeVariants) -> Beside {
        let mut cluster = Cluster::seeded(
            seed,
            (1..=4).map(|id| {
                let mut cfg = config(id);
                cfg.raft.snapshot_threshold = DEFAULT_THRESHOLD;
                cfg.range_variants = variants;
                cfg
            }),
        );
        cluster.ask(ROOT_RANGE, add(4, server_addr(4)), &[1, 2, 3]);
        assert_eq!(cluster.ask(FIRST_RANGE, put(1), &[1, 2, 3]), Outcome::Done);
        let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
        let mut others = (1..=3).filter(|n| *n != leader);
        let (third, departing) = (others.next().unwrap(), others.next().unwrap());
        let (victim, cfg) = cluster.nodes[usize::try_from(departing).unwrap() - 1].clone();
        let from = cluster.sim.trace_len();
        let split = Command::Split {
            key: Bytes::from_static(b"k1"),
            right: 0,
        };
        assert_eq!(cluster.ask(FIRST_RANGE, split, &[leader]), Outcome::Done);
        cluster.sim.run_for(Duration::from_secs(1));
        let right = cluster
            .sim
            .trace_from(from)
            .iter()
            .find_map(|r| match r.event {
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Split,
                    ..
                } => Some(range),
                _ => None,
            })
            .expect("the split made R");
        for (at, key) in [&b"k1"[..], b"k11", b"k12"].into_iter().enumerate() {
            let put = Command::Put {
                key: Bytes::copy_from_slice(key),
                value: Bytes::from(vec![u8::try_from(at).unwrap()]),
            };
            assert_eq!(cluster.ask(right, put, &[1, 2, 3]), Outcome::Done);
        }
        // R leaves the node and is collected there.
        let mut cursor = cluster.sim.trace_len();
        let moved = change(&[leader, third, 4]);
        assert_eq!(cluster.ask(right, moved, &[1, 2, 3]), Outcome::Done);
        let excluded_at = cluster
            .until(
                &mut cursor,
                Duration::from_millis(5),
                Duration::from_secs(5),
                |r| match &r.event {
                    TraceEvent::RangeDescriptor {
                        range,
                        generation,
                        voters,
                        ..
                    } if *range == right && !voters.contains(&departing) => Some(*generation),
                    _ => None,
                },
            )
            .expect("R moved off the node");
        cluster
            .until(
                &mut cursor,
                Duration::from_millis(5),
                Duration::from_secs(20),
                |r| match r.event {
                    TraceEvent::RangeRemoved {
                        range,
                        cause: RangeRemovedCause::Collected,
                        ..
                    } if range == right && r.node == Some(victim) => Some(()),
                    _ => None,
                },
            )
            .expect("R was collected");
        // R comes back to it.
        let created = |r: &TraceRecord| match r.event {
            TraceEvent::RangeCreated {
                range, generation, ..
            } if range == right && r.node == Some(victim) => Some(generation),
            _ => None,
        };
        let back = change(&[leader, third, departing]);
        assert_eq!(cluster.ask(right, back, &[1, 2, 3, 4]), Outcome::Done);
        let back_at = cluster.until(
            &mut cursor,
            Duration::from_millis(5),
            Duration::from_secs(10),
            created,
        );
        cluster.sim.run_for(Duration::from_secs(3));
        // `leader` leads P, and `third` leads R.
        for (range, to) in [(FIRST_RANGE, leader), (right, third)] {
            for _ in 0..60 {
                let now = raft::leader_of_range(&cluster.sim, range);
                if now == to {
                    break;
                }
                cluster.try_call(range, Command::Transfer { to }, now);
                cluster.sim.run_for(Duration::from_millis(300));
            }
            assert_eq!(raft::leader_of_range(&cluster.sim, range), to, "seed {seed}");
        }
        // The engine is lost. R's leader reaches the node at first, P's does not.
        cluster.sim.crash(victim);
        let rest = [cluster.id(leader), cluster.id(4)];
        cluster.sim.partition(&[victim], &rest);
        cluster.sim.restart(victim);
        let mut cursor = cluster.sim.trace_len();
        let env = cluster.sim.env(victim);
        env.clone().spawn("restart", async move {
            ananke_raft::store::mark_store_lost(&env, &cfg.engine.dir, "lost with R back")
                .await
                .unwrap();
            ananke_shard::server::run(env, cfg).await.unwrap();
        });
        let fed_at = cluster.until(
            &mut cursor,
            Duration::from_millis(5),
            Duration::from_secs(10),
            created,
        );
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_secs(6));
        let records = cluster.sim.trace_from(cursor);
        let replayed_after = records.iter().any(|r| {
            r.node == Some(victim)
                && matches!(r.event, TraceEvent::RangeSplit { range: FIRST_RANGE, .. })
        });
        let made_again = records.iter().any(|r| created(r).is_some());
        let (raft, layer) = (verdict(&cluster), layer(&cluster));
        Beside {
            excluded_at,
            back_at,
            fed_at,
            replayed_after,
            made_again,
            on_the_node: in_the_engine(&mut cluster, departing, right, 1),
            on_the_feeder: in_the_engine(&mut cluster, third, right, 0),
            raft,
            layer,
        }
    }

    /// ATTACK(readd-vote): with the rule, the replay deletes the keys of the R the node holds.
    /// Without it, the replay makes R a second time.
    #[test]
    fn x_a_split_leaves_a_returned_right_half_as_it_is() {
        let seeds = crate::seeds().min(100);
        for (name, variants) in [
            ("with the rule", RangeVariants::correct()),
            ("without it", without_the_rule()),
        ] {
            let (mut fed, mut replayed, mut lost, mut again) = (0, 0, 0, 0);
            let mut folds: BTreeMap<String, usize> = BTreeMap::new();
            for seed in 0..seeds {
                let seen = split_beside_a_returned_right_half(seed, variants);
                if seed < 3 {
                    println!("ATTACK-NODE {name}, seed {seed}: {seen:?}");
                }
                fed += usize::from(seen.fed_at.is_some());
                replayed += usize::from(seen.replayed_after);
                again += usize::from(seen.made_again);
                lost += usize::from(
                    seen.on_the_node.1.is_some()
                        && seen.on_the_node.0.iter().all(Option::is_none)
                        && seen.on_the_feeder.0.iter().all(Option::is_some),
                );
                tally(&mut folds, &seen.layer);
                if let Some(raft) = seen.raft {
                    *folds.entry(format!("Raft {raft}").chars().take(60).collect()).or_default() += 1;
                }
            }
            println!(
                "ATTACK-NODE {name}: {seeds} seeds, R fed first on {fed}, the split replayed \
                 beside it on {replayed}, R made again on {again}, every key of R gone from the \
                 node that holds R on \
                 {lost}; checks that failed: {folds:?}"
            );
            let all = usize::try_from(seeds).unwrap();
            assert_eq!((fed, replayed, again, lost), (all, all, 0, 0), "{name}");
            if variants.is_correct() {
                assert!(folds.is_empty(), "{name}: {folds:?}");
            }
        }
    }

    #[test]
    fn f_a_replayed_split_does_not_bring_back_a_right_half_the_node_left() {
        let (mut made, mut runs) = (0, 0);
        let (mut folds, mut held) = (BTreeMap::new(), BTreeMap::new());
        for seed in seeds() {
            let (excluded_at, again, replayed, failed, layer) =
                split_form(seed, without_the_rule());
            tally(&mut folds, &layer);
            eprintln!(
                "split, without, seed {seed}: left at {excluded_at}, again at {again:?}, replayed \
                 {replayed}, {failed:?}"
            );
            assert!(replayed, "seed {seed}: P replayed the split");
            made += usize::from(again.is_some_and(|at| at < excluded_at));
            runs += 1;
            let (excluded_at, again, replayed, failed, layer) =
                split_form(seed, RangeVariants::correct());
            tally(&mut held, &layer);
            eprintln!(
                "split, with, seed {seed}: left at {excluded_at}, again at {again:?}, replayed \
                 {replayed}, {failed:?}, {layer:?}"
            );
            assert!(replayed, "seed {seed}: P replayed the split");
            assert!(again.is_none_or(|at| at >= excluded_at), "seed {seed}");
            assert_eq!(failed, None, "seed {seed}");
        }
        eprintln!(
            "SPLIT: without the rule {made} of {runs} replays made R below the node's removal, \
             folds {folds:?}; with it none of {runs}, folds {held:?}"
        );
        assert_eq!(made, runs);
    }

    /// How the answers that let a node delete its replica were confirmed.
    #[test]
    fn h_what_confirmed_the_answers_that_allowed_a_collection() {
        for (name, variants) in [
            ("as the rebuild has it", without_the_rule()),
            ("with the rule", RangeVariants::correct()),
        ] {
            let (mut by_lease, mut by_round) = (0, 0);
            for seed in seeds() {
                let run = gone(seed, DEFAULT_THRESHOLD, variants);
                let records = run.cluster.sim.trace();
                let removed = records
                    .iter()
                    .position(collected)
                    .expect("it was collected");
                let lease = records[..removed]
                    .iter()
                    .rev()
                    .find_map(|r| match &r.event {
                        TraceEvent::RangeCollectionAnswered {
                            range: FIRST_RANGE,
                            asker,
                            lease,
                            voters,
                            ..
                        } if *asker == run.departing && !voters.contains(asker) => Some(*lease),
                        _ => None,
                    })
                    .expect("an answer that left the node out");
                if lease {
                    by_lease += 1;
                } else {
                    by_round += 1;
                }
            }
            eprintln!("ANSWER, {name}: {by_lease} by the lease, {by_round} by a round");
            if variants.is_correct() {
                assert_eq!(by_lease, 0);
            }
        }
    }

    /// The marker is read back: a restart of the node, and a whole-store refusal, between
    /// the collection and the re-add.
    #[test]
    fn d_the_removal_is_remembered_across_a_restart_and_a_whole_store_refusal() {
        for lose_store in [false, true] {
            for seed in seeds() {
                for variants in [without_the_rule(), RangeVariants::correct()] {
                    let Gone {
                        mut cluster,
                        leader,
                        departing,
                        excluded_at,
                        ..
                    } = gone(seed, DEFAULT_THRESHOLD, variants);
                    let (victim, cfg) =
                        cluster.nodes[usize::try_from(departing).unwrap() - 1].clone();
                    cluster.sim.crash(victim);
                    cluster.sim.restart(victim);
                    let env = cluster.sim.env(victim);
                    env.clone().spawn("restart", async move {
                        if lose_store {
                            ananke_raft::store::mark_store_lost(
                                &env,
                                &cfg.engine.dir,
                                "lost after collection",
                            )
                            .await
                            .unwrap();
                        }
                        ananke_shard::server::run(env, cfg).await.unwrap();
                    });
                    cluster.sim.run_for(Duration::from_secs(3));
                    let from = cluster.sim.trace_len();
                    assert_eq!(
                        cluster.ask(FIRST_RANGE, change(&[leader, departing, 4]), &[leader]),
                        Outcome::Done
                    );
                    cluster.sim.run_for(Duration::from_secs(5));
                    let records = cluster.sim.trace_from(from);
                    let made = records.iter().find_map(|r| match &r.event {
                        TraceEvent::RangeCreated {
                            range: FIRST_RANGE,
                            cause: RangeCause::Snapshot,
                            generation,
                            ..
                        } if r.node == Some(victim) => Some(*generation),
                        _ => None,
                    });
                    let made = made.expect("the replica came back");
                    let (refused, retakes) = refusals(&records);
                    eprintln!(
                        "store lost {lose_store}, {variants}, seed {seed}: back at {made}, \
                         removed at {excluded_at}, {refused} refused, {retakes} retakes"
                    );
                    if variants.is_correct() {
                        for line in layer(&cluster) {
                            eprintln!("FOLD d, store lost {lose_store}, seed {seed}: {line}");
                        }
                        assert!(made >= excluded_at);
                        assert_eq!(refused, 1);
                    } else {
                        assert!(made < excluded_at);
                    }
                }
            }
        }
    }
}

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

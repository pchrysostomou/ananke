//! Q8 operator requests through the node's normal socket and Raft apply paths.

use super::fixture::{Cluster, MoveResult, add, config, register, remove, start, start_move};
use super::*;

impl Cluster {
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

    fn installed(&self, node: u64) -> bool {
        self.sim.trace().iter().any(|r| matches!(r.event,
            TraceEvent::RaftSnapshot { server, range: FIRST_RANGE, taken: false, .. } if server == node))
    }

    /// Has range 0 led by the next voter.
    fn next_leads(&mut self) {
        let to = raft::leader_of_range(&self.sim, ROOT_RANGE) % NODES + 1;
        self.call(ROOT_RANGE, Command::Transfer { to });
        self.sim.run_for(Duration::from_secs(1));
        assert_eq!(raft::leader_of_range(&self.sim, ROOT_RANGE), to);
    }

    /// Has range 0 led by the next voter, which then gets a copy of request `seq` that the network
    /// held: the same bytes from the same socket. That leader has not proposed the request, so it
    /// proposes the copy, and its answer is what the apply of that entry says. A copy that is not
    /// proposed has no answer, which fails the run.
    // D-277
    fn late_copy(&mut self, seq: u64, command: Command) -> Reply {
        self.next_leads();
        let last = std::mem::replace(&mut self.seq, seq - 1);
        let answer = self.call(ROOT_RANGE, command);
        self.seq = last;
        answer
    }
}

fn value(bytes: impl ToString) -> Reply {
    Reply::Outcome(Outcome::Value(Some(Bytes::from(bytes.to_string()))))
}

/// `command`, a registration, for a record with `count` changes. `None` is one from before the count.
// D-277
fn made_for(mut command: Command, count: Option<u64>) -> Command {
    if let Command::AddNode { replaces, .. } | Command::RemoveNode { replaces, .. } = &mut command {
        *replaces = count;
    }
    command
}

#[test]
fn the_root_retains_a_draining_nodes_address_across_restart() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let addr = server_addr(4);
    let absent = Reply::Outcome(Outcome::Value(None));
    let active = value(addr);
    let draining = value(format!("draining {addr} 2"));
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
    // No operator can move a replica there any more.
    let key = Bytes::from_static(b"k0");
    let located = cluster.call(META_RANGE, Command::Lookup { key });
    let Reply::Outcome(Outcome::Value(Some(located))) = located else {
        panic!("meta has no descriptor of the first range");
    };
    let located = ananke_shard::descriptor::RangeDescriptor::decode(located).unwrap();
    let refused = start_move(&mut cluster, located, 1, 4);
    cluster.sim.run_for(Duration::from_millis(300));
    assert_eq!(*refused.lock().unwrap(), Some(MoveResult::Ineligible));
    cluster.restart();
    assert_eq!(cluster.call(ROOT_RANGE, lookup), draining);
    assert_eq!(
        cluster.call(ROOT_RANGE, Command::LookupNode { node: 1 }),
        value(server_addr(1))
    );
    let again = made_for(add(4, addr), Some(2));
    let active = value(format!("{addr} 3"));
    assert_eq!(cluster.call(ROOT_RANGE, again), active);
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

/// The network brings a copy of an operator's command after a newer one, to a leader of range 0 that
/// has not seen the first. The copy names a record that was changed since, so it applies as nothing: an
/// `AddNode` does not take back a later `RemoveNode`, nor that one a later `AddNode`.
// D-277
#[test]
fn a_late_copy_of_a_registration_undoes_no_newer_one() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let addr = server_addr(4);
    let absent = Reply::Outcome(Outcome::Value(None));
    let lookup = || Command::LookupNode { node: 4 };
    let draining = value(format!("draining {addr} 2"));
    let active = value(format!("{addr} 3"));
    assert_eq!(cluster.call(ROOT_RANGE, add(4, addr)), value(addr));
    let added = cluster.seq;
    assert_eq!(cluster.call(ROOT_RANGE, remove(4, addr)), draining);
    let removed = cluster.seq;

    let copy = cluster.late_copy(added, add(4, addr));
    assert_eq!(cluster.call(ROOT_RANGE, lookup()), draining, "it is to go");
    assert_eq!(copy, absent, "the copy of the first command is refused");

    let again = made_for(add(4, addr), Some(2));
    assert_eq!(cluster.call(ROOT_RANGE, again), active);
    let copy = cluster.late_copy(removed, remove(4, addr));
    assert_eq!(cluster.call(ROOT_RANGE, lookup()), active, "it is to stay");
    assert_eq!(copy, absent, "the copy of the second command is refused");
}

/// A command that says no count is from before the count. It is taken where the record was changed at
/// most once, and refused where it was changed since, and so is one that names another count.
// D-277
#[test]
fn a_registration_without_a_count_is_refused_where_the_record_was_changed_since() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let addr = server_addr(4);
    let absent = Reply::Outcome(Outcome::Value(None));
    let draining = value(format!("draining {addr} 2"));
    let first = made_for(add(4, addr), None);
    assert_eq!(cluster.call(ROOT_RANGE, first.clone()), value(addr));
    let second = made_for(remove(4, addr), None);
    assert_eq!(cluster.call(ROOT_RANGE, second), draining);
    assert_eq!(cluster.call(ROOT_RANGE, first), absent, "no count");
    for count in [0, 1, 3] {
        let another = made_for(add(4, addr), Some(count));
        assert_eq!(cluster.call(ROOT_RANGE, another), absent, "count {count}");
    }
    let lookup = Command::LookupNode { node: 4 };
    assert_eq!(cluster.call(ROOT_RANGE, lookup), draining);
}

/// The operator's driver names the count that the record has, so it adds a node again that was to go.
// D-277
#[test]
fn the_operator_adds_a_node_again_that_was_to_go() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let addr = server_addr(4);
    for command in [add(4, addr), remove(4, addr)] {
        cluster.call(ROOT_RANGE, command);
    }
    let added = register(&mut cluster, 4);
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(*added.lock().unwrap(), Some(true));
    let lookup = Command::LookupNode { node: 4 };
    assert_eq!(cluster.call(ROOT_RANGE, lookup), value(format!("{addr} 3")));
}

/// An order that names a store goes the whole way of an operator's command: to the leader of range 0,
/// through its log to the apply of each replica, and onto their disks, from which all nodes start twice.
/// Each replica leads at the end, and each has the store on record.
// D-330
#[test]
fn an_order_that_names_a_store_goes_the_whole_way_to_each_replica() {
    let mut cluster = Cluster::new((1..=NODES).map(config));
    let name = "0.0.0.4:0";
    // An `AddNode` of `store`, for a record with `count` changes.
    let order = |store: Option<u64>, count: u64| Command::AddNode {
        node: 4,
        address: Bytes::from(name),
        replaces: Some(count),
        store: store.map(|store| (1, store)),
    };
    let (mine, another) = (Some(0xaa), Some(0xbb));
    let lookup = Command::LookupNode { node: 4 };
    let absent = Reply::Outcome(Outcome::Value(None));
    let added = value("0.0.0.4:0 1 store 00000000000000aa count 1");
    let draining = value("draining 0.0.0.4:0 2 store 00000000000000aa count 1");
    let back = value("0.0.0.4:0 3 store 00000000000000aa count 1");
    // The same store hears its record again. Another one is refused, also where it names the count of that record.
    for (command, answer) in [
        (order(mine, 0), &added),
        (order(mine, 0), &added),
        (order(another, 0), &absent),
        (order(another, 1), &absent),
        (lookup.clone(), &added),
        (remove(4, name), &draining),
    ] {
        let said = cluster.call(ROOT_RANGE, command.clone());
        assert_eq!(said, *answer, "before the first restart: {command:?}");
    }
    cluster.restart();
    // Only the store on record brings the node back, and only by the count that the record has now.
    for (command, answer) in [
        (lookup.clone(), &draining),
        (order(None, 2), &absent),
        (order(another, 2), &absent),
        (order(mine, 0), &absent),
        (order(mine, 2), &back),
    ] {
        let said = cluster.call(ROOT_RANGE, command.clone());
        assert_eq!(said, *answer, "after the first restart: {command:?}");
    }
    cluster.restart();
    for _ in 0..NODES {
        cluster.next_leads();
        let leader = raft::leader_of_range(&cluster.sim, ROOT_RANGE);
        let said = cluster.call(ROOT_RANGE, lookup.clone());
        assert_eq!(said, back, "node {leader} leads");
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
    // D-168: the operator changes voters, so check 15 is asked.
    ananke_shard::invariants::all_for_moves(&trace).unwrap();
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
    // The old voter, still holding its replica, cannot be chosen for a return move yet. An operator
    // that still has the old descriptor is told to read it again: the same move is over (D-234).
    let mut refused = |initial: RangeDescriptor, from, to| {
        let told = start_move(&mut cluster, initial, from, to);
        cluster.sim.run_for(Duration::from_millis(250));
        *told.lock().unwrap()
    };
    let mut older = final_descriptor.clone();
    older.generation = initial.generation;
    let back = refused(final_descriptor, 4, leader);
    assert_eq!(back, Some(MoveResult::Occupied));
    // A split leaves a range's voters as they are, so they alone do not say that a descriptor is new.
    assert_eq!(refused(older, 4, leader), Some(MoveResult::Changed));
    assert_eq!(
        refused(initial.clone(), leader, 4),
        Some(MoveResult::Changed)
    );
    assert_eq!(
        refused(initial.clone(), 4, leader),
        Some(MoveResult::Ineligible)
    );
    let trace = cluster.sim.trace();
    raft::payload_is_well_formed(&trace, &raft::Cluster::Node.hosted()).unwrap();
    // D-168: the operator changes voters, so check 15 is asked.
    ananke_shard::invariants::all_for_moves(&trace).unwrap();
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
    let checker = ananke_raft::invariants::Checker::for_membership(
        NODES as usize,
        config(1).raft.election_ticks.0,
    );
    let checker = crate::answers::judged(checker, &cluster.sim.trace());
    checker.verdict().unwrap();
    // D-216: the retry took node 4 on, whose log check 13 compared.
    assert!(checker.incoming_judged().voters > 0);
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
    let key = Bytes::from_static(b"k0");
    cluster.write_first_range(&key, 8);
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let retained = leader % 3 + 1;
    let (lagging, _) = cluster.node(retained);
    cluster.isolate(lagging);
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
    cluster.write_first_range(&key, 12);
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
    raft::payload_is_well_formed(&records, &raft::Cluster::Node.hosted()).unwrap();
    // D-168: the operator changes voters, so check 15 is asked.
    ananke_shard::invariants::all_for_moves(&records).unwrap();
    let checker = ananke_raft::invariants::Checker::for_membership(
        NODES as usize,
        config(1).raft.election_ticks.0,
    );
    let checker = crate::answers::judged(checker, &records);
    checker.verdict().unwrap();
    // D-216: the change took node 4 on, whose log check 13 compared.
    assert!(checker.incoming_judged().voters > 0);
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
    collect_led_by(None)
}

/// [`collect`], where the range is handed to node `leader` before the heal, if one is named.
fn collect_led_by(leader: Option<u64>) -> Collected {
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
    let first_leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let departing = (1..=3).find(|n| *n != first_leader).unwrap();
    let mut commit_to_collection = None;
    let (victim, cfg) = cluster.node(departing);
    cluster.isolate(victim);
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
    if let Some(to) = leader {
        assert_eq!(
            cluster.call(FIRST_RANGE, Command::Transfer { to }),
            Reply::Outcome(Outcome::Done)
        );
        cluster.sim.run_for(Duration::from_secs(1));
        assert_eq!(raft::leader_of_range(&cluster.sim, FIRST_RANGE), to);
    }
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
    // D-168: the operator changes voters, so check 15 is asked.
    ananke_shard::invariants::all_for_moves(&cluster.sim.trace()).unwrap();
}

/// A collector asks a voter where a frame to it would go: at the address in the node's
/// configuration, or else at the one that range 0 registered (D-159). Node 4 joined later, so
/// no configuration names it, and here it leads the range. The dropped node's first read goes
/// to the other two voters, which prove nothing, and asks range 0 for node 4's address. Its
/// second one reaches node 4. A collector that knew its configuration alone would keep the
/// replica for as long as node 4 leads.
// D-166: a collection read takes the route of every other frame.
#[test]
fn a_dropped_node_collects_on_the_read_of_a_leader_that_only_range_0_knows() {
    use ananke_shard::client::CollectionRead;
    let Collected {
        cluster, departing, ..
    } = collect_led_by(Some(4));
    let configured = &cluster.nodes[departing as usize - 1].1.servers;
    assert!(configured.iter().all(|(id, _)| *id != ServerId(4)));
    let trace = cluster.sim.trace();
    let mut reads: BTreeMap<u64, BTreeSet<_>> = BTreeMap::new();
    let mut answered = BTreeSet::new();
    for record in &trace {
        match &record.event {
            TraceEvent::MessageSent { to, payload, .. } => {
                if let Ok(read) = CollectionRead::decode(payload.bytes().clone())
                    && read.proving() == Some(ServerId(departing))
                {
                    reads.entry(read.request.seq).or_default().insert(*to);
                }
            }
            TraceEvent::RangeCollectionAnswered {
                server,
                range: FIRST_RANGE,
                asker,
                ..
            } if *asker == departing => {
                answered.insert(*server);
            }
            _ => {}
        }
    }
    let others = (1..=3).filter(|node| *node != departing).map(server_addr);
    let configured: BTreeSet<_> = others.collect();
    let mut all = configured.clone();
    all.insert(server_addr(4));
    assert_eq!(
        reads.into_values().collect::<Vec<_>>(),
        [configured, all],
        "the first read had no address of node 4, and the second had"
    );
    assert_eq!(answered, BTreeSet::from([4]), "node 4 alone answered");
    // D-168: the operator changes voters, so check 15 is asked.
    ananke_shard::invariants::all_for_moves(&trace).unwrap();
}

/// A node that has left a range and finds its engine's directory empty is fresh again (#43), and
/// it writes its initial state from configuration. The range that it left is not in it. Written
/// there, a descriptor of the first generation would lie in the engine without a replica at this
/// start, and the next one would find it and open a voter from before the removal. So the node
/// starts twice here, and holds the range after neither. What the configuration says of the other
/// ranges it holds after both.
// D-211
#[test]
fn a_first_start_on_an_emptied_engine_places_no_range_its_node_has_left() {
    let Collected {
        mut cluster,
        victim,
        cfg,
        ..
    } = collect();
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    let emptied = Arc::new(Mutex::new(0));
    let env = cluster.sim.env(victim);
    env.clone().spawn("empties the engine's directory", {
        let (emptied, cfg) = (emptied.clone(), cfg.clone());
        async move {
            let dir = &cfg.engine.dir;
            // Every file of the engine. The directories of old checkpoints beside them stay.
            for name in env.fs().read_dir(dir).await.expect("the directory") {
                if env.fs().remove_file(&dir.join(name)).await.is_ok() {
                    *emptied.lock().unwrap() += 1;
                }
            }
            env.fs().sync_dir(dir).await.expect("the directory");
            ananke_shard::server::run(env, cfg).await.unwrap();
        }
    });
    let mut cursor = cluster.sim.trace_len();
    for again in [false, true] {
        if again {
            cluster.sim.crash(victim);
            cluster.sim.restart(victim);
            cursor = cluster.sim.trace_len();
            start(&cluster.sim, victim, cfg.clone());
        }
        cluster.sim.run_for(Duration::from_millis(500));
        let started: Vec<_> = cluster
            .sim
            .trace_from(cursor)
            .into_iter()
            .filter(|record| record.node == Some(victim))
            .filter_map(|record| match record.event {
                TraceEvent::RangesRestated {
                    ranges, departed, ..
                } => Some((ranges, departed)),
                _ => None,
            })
            .collect();
        let others: Vec<u64> = raft::Cluster::Node
            .hosted()
            .into_iter()
            .filter(|range| *range != FIRST_RANGE)
            .collect();
        assert_eq!(
            started,
            [(others, vec![(FIRST_RANGE, FIRST_GENERATION + 1)])],
            "started again: {again}"
        );
    }
    assert!(*emptied.lock().unwrap() > 0, "the engine had files");
}

/// A node that finds a mark which it cannot read does not start. It left a range, and it does not
/// know at which generation, so it could refuse no state of it. It says which file that is.
// D-211
#[test]
fn a_node_that_cannot_read_what_it_left_does_not_start() {
    use ananke_env::OpenOptions;
    let Collected {
        mut cluster,
        departing,
        victim,
        cfg,
        ..
    } = collect();
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    let from = cluster.sim.trace_len();
    let stopped = Arc::new(Mutex::new(None));
    let env = cluster.sim.env(victim);
    env.clone().spawn("starts beside a mark it cannot read", {
        let stopped = stopped.clone();
        async move {
            // A mark that says the range and none of its numbers.
            let mut mark = cfg.engine.dir.clone().into_os_string();
            mark.push("-dynamic-r3");
            let options = OpenOptions::new().write(true).create(true);
            let file = env.fs().open(mark.as_ref(), options).await;
            file.expect("a file beside the engine");
            let ended = ananke_shard::server::run(env, cfg).await;
            *stopped.lock().unwrap() = Some(ended.map_err(|why| why.to_string()));
        }
    });
    cluster.sim.run_for(Duration::from_millis(500));
    let why = stopped.lock().unwrap().take().expect("the node stopped");
    let why = why.expect_err("it stopped for the mark");
    assert!(
        why.contains("-dynamic-r3") && why.contains("cannot be read"),
        "{why}"
    );
    let said: Vec<_> = cluster
        .sim
        .trace_from(from)
        .into_iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftServerFailed { server, reason } => Some((server, reason)),
            // It came to nothing that it holds.
            TraceEvent::RangesRestated { .. } if record.node == Some(victim) => {
                Some((departing, "it restated its ranges".to_owned()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(said, [(departing, why)]);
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
    // D-168: the operator changes voters, so check 15 is asked.
    let checker = ananke_shard::invariants::folded_for_moves(&records);
    checker
        .verdict_of(ananke_shard::invariants::Fold::RemovalProof)
        .unwrap();
    checker
        .verdict_of(ananke_shard::invariants::Fold::RemovalDurability)
        .unwrap();
    checker.readd_window().verdict().unwrap();
    checker.ended().unwrap();
    // D-212: one of the two runs takes the node's store.
    let raft = ananke_raft::invariants::Checker::for_membership(
        NODES as usize,
        config(1).raft.election_ticks.0,
    );
    let raft = crate::answers::judged(raft, &records);
    raft.verdict().unwrap();
    ananke_raft::invariants::settled_once(crate::traced(&records)).unwrap();
    ananke_raft::invariants::no_vote_after_a_loss(crate::traced(&records)).unwrap();
    assert_eq!(
        cluster.call(FIRST_RANGE, Command::Get { key }),
        Reply::Outcome(Outcome::Value(Some(Bytes::from_static(&[7]))))
    );
}

/// A node that has lost its store once is given the range back and leaves it again. The mark of
/// that second removal has to be found at its next start, though the node runs on the engine that
/// its re-seed built.
// D-211
#[test]
fn a_mark_made_since_a_re_seed_is_found_at_the_next_start() {
    use ananke_env::RebalancePhase;
    use ananke_shard::descriptor::RangeDescriptor;
    let Collected {
        mut cluster,
        key,
        departing,
        victim,
        cfg,
        current,
        ..
    } = collect();
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    let env = cluster.sim.env(victim);
    env.clone().spawn("restart-after-loss", {
        let cfg = cfg.clone();
        async move {
            ananke_raft::store::mark_store_lost(&env, &cfg.engine.dir, "lost after collection")
                .await
                .unwrap();
            ananke_shard::server::run(env, cfg).await.unwrap();
        }
    });
    cluster.sim.run_for(Duration::from_secs(1));
    let back = start_move(&mut cluster, current, 4, departing);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *back.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done))
    );
    let locate = Command::Lookup { key };
    let Reply::Outcome(Outcome::Value(Some(bytes))) = cluster.call(META_RANGE, locate) else {
        panic!("no placement")
    };
    let there = RangeDescriptor::decode(bytes).unwrap();
    assert!(
        there.voters.iter().any(|voter| voter.0 == departing),
        "{there:?}"
    );
    let again = start_move(&mut cluster, there, departing, 4);
    cluster.sim.run_for(Duration::from_secs(14));
    assert_eq!(
        *again.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done))
    );
    let left: Vec<u64> = cluster
        .sim
        .trace()
        .into_iter()
        .filter(|record| record.node == Some(victim))
        .filter_map(|record| match record.event {
            TraceEvent::RangeRemoved {
                range: FIRST_RANGE,
                kept: Some(kept),
                ..
            } => Some(kept.excluded_at),
            _ => None,
        })
        .collect();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(left[0] < left[1], "{left:?}");
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    let cursor = cluster.sim.trace_len();
    start(&cluster.sim, victim, cfg);
    cluster.sim.run_for(Duration::from_millis(500));
    let records = cluster.sim.trace();
    let started: Vec<_> = records[cursor..]
        .iter()
        .filter(|record| record.node == Some(victim))
        .filter_map(|record| match &record.event {
            TraceEvent::RangesRestated { departed, .. } => Some(departed.clone()),
            _ => None,
        })
        .collect();
    let checker = ananke_shard::invariants::folded_for_moves(&records);
    assert_eq!(started, [vec![(FIRST_RANGE, left[1])]]);
    checker
        .verdict_of(ananke_shard::invariants::Fold::ReturnAfterRemoval)
        .unwrap();
}

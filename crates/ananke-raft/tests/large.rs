//! Large commands on three servers of one group, with the frames and the bounds of the product: 16 MiB for a frame,
//! 1 MiB for an append (RAFT.md §1).
// D-329

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Clock, Either, Environment, Network, NodeId, Socket, TraceEvent, race};
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{MAX_COMMAND_LEN, Variant, Variants};
use ananke_raft::{NodeConfig, RaftConfig, ServerId, invariants, run};
use ananke_storage::EngineConfig;
use bytes::Bytes;

/// How many runs the writes at one moment have. One takes seconds, and `sim/large.rs` has the many seeds.
const RUNS: u64 = 1;
/// How many clients write at the same moment, and the length of each value: 64 of them are 18.8 MiB.
const CLIENTS: u64 = 90;
const VALUE: usize = 300 << 10;

fn addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, n as u8], 7000))
}

/// Three servers with the product's settings, and a node for the clients.
fn group(seed: u64, variants: Variants) -> (Sim, Vec<NodeId>, NodeId) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let nodes: Vec<NodeId> = (1..=3).map(|_| sim.add_node()).collect();
    for (id, &node) in (1..).zip(&nodes) {
        let env = sim.env(node);
        let raft = RaftConfig {
            variants,
            // An election waits for one to two seconds, as in the program.
            tick_nanos: 100_000_000,
            ..RaftConfig::default()
        };
        let config = NodeConfig {
            id: ServerId(id),
            listen: addr(id),
            servers: (1..=3).map(|s| (ServerId(s), addr(s))).collect(),
            initial_voters: (1..=3).map(ServerId).collect(),
            raft,
            engine: EngineConfig::new(PathBuf::from("/raft")),
            inbox_capacity: 64,
            lease_reads: true,
        };
        let inner = env.clone();
        env.spawn("raft", async move {
            let _ = run(inner, config).await;
        });
    }
    let client = sim.add_node();
    sim.run_for(Duration::from_secs(5));
    (sim, nodes, client)
}

type Replies = Arc<Mutex<Vec<(u64, Reply)>>>;

/// Sends `commands` to `leader` at once, each from a client of its own, and again under a new number until each has an
/// answer other than that the server does not lead.
fn ask(sim: &Sim, client: NodeId, leader: u64, commands: Vec<Command>) -> Replies {
    let replies = Replies::default();
    let (env, heard) = (sim.env(client), replies.clone());
    let inner = env.clone();
    env.spawn("clients", async move {
        let sock = inner.net().bind(addr(9)).await.expect("an address");
        let mut open: BTreeSet<u64> = (0..commands.len() as u64).collect();
        let (mut target, mut seq) = (leader, 0);
        while !open.is_empty() {
            seq += 1;
            for &client in &open {
                let command = commands[client as usize].clone();
                let request = Request {
                    client,
                    seq,
                    command,
                };
                let _ = sock.send(addr(target), request.encode()).await;
            }
            let deadline = inner.clock().now() + Duration::from_secs(2);
            let mut next = 1 + target % 3;
            while !open.is_empty() {
                let (recv, timer) = (pin!(sock.recv()), pin!(inner.clock().sleep_until(deadline)));
                let Either::Left(Ok((_, bytes))) = race(&inner, recv, timer).await else {
                    break;
                };
                let response = Response::decode(bytes).expect("an answer");
                match response.reply {
                    Reply::NotLeader {
                        leader: Some(leader),
                    } => {
                        next = leader.0;
                        break;
                    }
                    Reply::NotLeader { .. } => {}
                    reply => {
                        if open.remove(&response.client) {
                            heard.lock().unwrap().push((response.client, reply));
                            next = target;
                        }
                    }
                }
            }
            target = next;
        }
    });
    replies
}

/// The servers for which a message was made that fits no frame.
fn never_sent(sim: &Sim) -> BTreeSet<u64> {
    let of = |event: &TraceEvent| match event {
        TraceEvent::RaftMessageTooLarge { to, .. } => Some(*to),
        _ => None,
    };
    sim.trace()
        .iter()
        .filter_map(|record| of(&record.event))
        .collect()
}

fn holds(sim: &Sim) -> Result<(), String> {
    invariants::all(sim.trace().iter().map(|record| &record.event))
}

/// The longest command goes into the log, reaches every server in an append of its own and is read back. One
/// byte more is refused with its reason, and so is a change to more servers than an entry can name.
#[test]
fn the_longest_command_reaches_every_server_and_one_byte_more_is_refused() {
    let (mut sim, _, client) = group(1, Variants::correct());
    let key = Bytes::from_static(b"k");
    let put = |len: usize| Command::Put {
        key: key.clone(),
        value: Bytes::from(vec![7; len]),
    };
    let most = MAX_COMMAND_LEN - put(0).encode().len();
    let mut answer = |command: Command| {
        let replies = ask(&sim, client, 1, vec![command]);
        for _ in 0..200 {
            sim.run_for(Duration::from_millis(50));
            if let Some((_, reply)) = replies.lock().unwrap().pop() {
                sim.run_for(Duration::from_millis(500));
                return reply;
            }
        }
        panic!("no answer")
    };
    let too_large = Reply::Outcome(Outcome::Refused(SplitRefusal::TooLarge));
    assert_eq!(answer(put(most + 1)), too_large, "one byte more");
    let voters = (1..=20_000).collect();
    assert_eq!(
        answer(Command::Change { voters }),
        too_large,
        "too many servers"
    );
    assert_eq!(
        answer(put(most)),
        Reply::Outcome(Outcome::Done),
        "the longest"
    );
    let read = answer(Command::Get { key: key.clone() });
    let value = Bytes::from(vec![7; most]);
    assert!(
        read == Reply::Outcome(Outcome::Value(Some(value))),
        "read back whole"
    );
    let applied = |server: u64| {
        let of = |event: &TraceEvent| match event {
            TraceEvent::RaftApply {
                server: at, index, ..
            } if *at == server => Some(*index),
            _ => None,
        };
        sim.trace()
            .iter()
            .filter_map(|record| of(&record.event))
            .max()
    };
    assert!(applied(1).is_some() && applied(1) == applied(2) && applied(2) == applied(3));
    assert_eq!(never_sent(&sim), BTreeSet::new());
    holds(&sim).expect("the invariants");
}

/// Many clients write values of 300 KiB at the moment in which the leader is cut off from both followers, for 600 ms.
/// It stays the leader, and then both lack them at once. Every write is answered. A leader that cuts an append by its entries alone makes one that no frame holds for both
/// followers, and then no write is answered any more.
#[test]
fn large_values_at_one_moment_are_all_answered_and_a_cut_by_entries_alone_is_caught() {
    let run = |seed: u64, variants: Variants| {
        let (mut sim, nodes, client) = group(seed, variants);
        let put = |client: u64| Command::Put {
            key: Bytes::from(format!("k{client}")),
            value: Bytes::from(vec![client as u8; VALUE]),
        };
        let leads = |event: &TraceEvent| match event {
            TraceEvent::RaftLeader { server, .. } => Some(*server),
            _ => None,
        };
        let records = sim.trace();
        let leader = records.iter().rev().find_map(|record| leads(&record.event));
        let leader = leader.expect("a leader");
        let replies = ask(&sim, client, leader, (0..CLIENTS).map(put).collect());
        let first = nodes[leader as usize - 1];
        let others: Vec<NodeId> = nodes
            .iter()
            .copied()
            .filter(|&node| node != first)
            .collect();
        sim.partition(&[first], &others);
        sim.run_for(Duration::from_millis(600));
        sim.heal();
        let mut waited = Duration::ZERO;
        while replies.lock().unwrap().len() < CLIENTS as usize && waited < Duration::from_secs(6) {
            sim.run_for(Duration::from_millis(50));
            waited += Duration::from_millis(50);
        }
        let replies = replies.lock().unwrap();
        let done = |(_, reply): &&(u64, Reply)| *reply == Reply::Outcome(Outcome::Done);
        let done = replies.iter().filter(done).count() as u64;
        println!("{seed} {variants:?}: {done} of {CLIENTS} written in {waited:?}");
        (done, never_sent(&sim), holds(&sim))
    };
    for seed in 0..RUNS {
        let (done, unsent, holds) = run(seed, Variants::correct());
        assert_eq!((done, unsent), (CLIENTS, BTreeSet::new()), "seed {seed}");
        holds.expect("the invariants");

        let (done, unsent, holds) = run(seed, Variant::AppendCutByCount.into());
        assert_eq!(
            unsent.len(),
            2,
            "seed {seed}: for whom an append fits no frame"
        );
        assert!(
            done < CLIENTS,
            "seed {seed}: {done} written though no append arrives"
        );
        let why = holds.expect_err("a message that fits no frame");
        assert!(why.starts_with("every message fits a frame: "), "{why}");
    }
}

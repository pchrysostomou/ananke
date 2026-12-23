//! One server under the simulator, without faults: three servers elect a leader and
//! apply a client's write on every server; and a server whose store lost state runs
//! in re-seed mode (RAFT.md §3): it has no core to step, grants nothing, and asks
//! every AppendEntries to feed it from index 1, the snapshot ask.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::on_node;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Clock, Environment, FileSystem, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::Persist;
use ananke_raft::format::{FORMAT_FILE, STORE_FORMAT, Verdict, check_format, encode_record};
use ananke_raft::message::{Frame, Message};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::store::{KeyPrefix, RaftStore, mark_store_lost, marker_path};
use ananke_raft::types::{Entry, Payload};
use ananke_raft::{NodeConfig, RaftConfig, ServerId, invariants, run};
use ananke_storage::EngineConfig;
use ananke_storage::manifest::sst_path;
use bytes::Bytes;

const DIR: &str = "/raft";

fn addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(n).expect("small")], 7000))
}

fn engine_config() -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from(DIR));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.background_compaction = true;
    config
}

/// Today's one group (PROPOSED D-060).
fn prefix() -> KeyPrefix {
    KeyPrefix::group(SINGLE_GROUP)
}

fn node_config(id: u64, servers: &[u64]) -> NodeConfig {
    NodeConfig {
        id: ServerId(id),
        listen: addr(id),
        servers: servers.iter().map(|&s| (ServerId(s), addr(s))).collect(),
        initial_voters: servers.iter().map(|&s| ServerId(s)).collect(),
        raft: RaftConfig::default(),
        engine: engine_config(),
        inbox_capacity: 64,
    }
}

fn spawn_server(sim: &Sim, node: NodeId, config: NodeConfig) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, config).await;
    });
}

/// The one-group server's side of D-129's refusal: a leader whose two followers' answers
/// echo 0 answers a read `NotLeader` **naming nobody**, as a server that knows no leader
/// does. A client that follows hints retries a named server with no sleep (`sim/raft.rs`,
/// its reader and writer alike), so naming itself would turn each refused read into a
/// flood of them at the one server that will keep refusing. The two followers are written
/// here by hand, since the frames are all this test is about: they grant what they are
/// asked and answer every AppendEntries as a quarantined server does that was told long ago
/// that its loss is settled (D-212). A write in the same state commits through them, which
/// is the asymmetry D-035 decides.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_one_group_leader_answers_a_read_it_can_never_confirm_naming_nobody() {
    let mut sim = Sim::new(SimConfig::new(11));
    let server = sim.add_node();
    let followers: Vec<NodeId> = (0..2).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    spawn_server(&sim, server, node_config(1, &[1, 2, 3]));
    for (at, &node) in followers.iter().enumerate() {
        let id = at as u64 + 2;
        let env = sim.env(node);
        let inner = env.clone();
        env.spawn("quarantined", async move {
            let sock = inner.net().bind(addr(id)).await.unwrap();
            let mut log_end = 0;
            loop {
                let (_, bytes) = sock.recv().await.unwrap();
                let Ok(frame) = Frame::decode(bytes) else {
                    continue;
                };
                let answer = match frame.message {
                    Message::PreVote { term, .. } => Message::PreVoteResponse {
                        term,
                        granted: true,
                    },
                    Message::RequestVote { term, .. } => Message::RequestVoteResponse {
                        term,
                        granted: true,
                    },
                    Message::AppendEntries {
                        term,
                        prev_index,
                        entries,
                        ..
                    } => {
                        log_end = (prev_index + entries.len() as u64).max(log_end);
                        Message::AppendEntriesResponse {
                            term,
                            success: true,
                            prev_index,
                            match_index: prev_index + entries.len() as u64,
                            hint: 0,
                            echo: 0,
                            local: 1,
                            incarnation: 2,
                            refused: false,
                            reseeded: false,
                        }
                    }
                    _ => continue,
                };
                let frame = Frame {
                    from: ServerId(id),
                    message: answer,
                };
                let _ = sock.send(addr(1), frame.encode()).await;
            }
        });
    }
    sim.run_for(Duration::from_millis(500));
    let replies = on_node(&mut sim, client, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            let mut replies = Vec::new();
            for (seq, command) in [
                Command::Get {
                    key: Bytes::from_static(b"k"),
                },
                Command::Put {
                    key: Bytes::from_static(b"k"),
                    value: Bytes::from_static(b"v"),
                },
                Command::Get {
                    key: Bytes::from_static(b"k"),
                },
            ]
            .into_iter()
            .enumerate()
            {
                let request = Request {
                    client: 1,
                    seq: seq as u64,
                    command,
                };
                sock.send(addr(1), request.encode()).await.unwrap();
                loop {
                    let (_, bytes) = sock.recv().await.unwrap();
                    let response = Response::decode(bytes).unwrap();
                    if response.seq == seq as u64 {
                        replies.push(response.reply);
                        break;
                    }
                }
            }
            replies
        })
    });
    assert_eq!(
        replies,
        vec![
            Reply::NotLeader { leader: None },
            Reply::Outcome(Outcome::Done),
            Reply::NotLeader { leader: None },
        ],
        "both reads refused naming nobody, the write between them committed"
    );
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|r| r.event).collect();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, TraceEvent::RaftReadRefused { server: 1, .. }))
            .count(),
        2
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            TraceEvent::RaftReadsConfirmable {
                server: 1,
                confirmable: false,
                ..
            }
        )),
        "the state is traced"
    );
}

#[test]
fn three_servers_elect_a_leader_and_a_clients_write_is_applied_on_every_server() {
    let mut sim = Sim::new(SimConfig::new(3));
    let servers: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    for (i, &node) in servers.iter().enumerate() {
        spawn_server(&sim, node, node_config(i as u64 + 1, &[1, 2, 3]));
    }
    let client = sim.add_node();
    sim.run_for(Duration::from_millis(500));
    let leaders = sim
        .trace()
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::RaftLeader { .. }))
        .count();
    assert!(leaders > 0, "no leader after 500ms");

    // A client puts then gets, following NotLeader hints.
    let replies = on_node(&mut sim, client, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            let commands = [
                Command::Put {
                    key: Bytes::from_static(b"k"),
                    value: Bytes::from_static(b"v"),
                },
                Command::Get {
                    key: Bytes::from_static(b"k"),
                },
            ];
            let mut target = ServerId(1);
            let mut replies = Vec::new();
            for (seq, command) in commands.into_iter().enumerate() {
                loop {
                    let request = Request {
                        client: 1,
                        seq: seq as u64,
                        command: command.clone(),
                    };
                    sock.send(addr(target.0), request.encode()).await.unwrap();
                    let (_, bytes) = sock.recv().await.unwrap();
                    let response = Response::decode(bytes).unwrap();
                    if response.seq != seq as u64 {
                        continue;
                    }
                    match response.reply {
                        Reply::NotLeader { leader: Some(l) } => target = l,
                        Reply::NotLeader { leader: None } => {
                            env.clock().sleep(Duration::from_millis(20)).await;
                            target = ServerId(target.0 % 3 + 1);
                        }
                        Reply::Outcome(outcome) => {
                            replies.push(outcome);
                            break;
                        }
                        // A one-group server never answers this (SHARD.md §3).
                        Reply::RangeMismatch { .. } => {
                            panic!("a one-group server answered RangeMismatch")
                        }
                    }
                }
            }
            replies
        })
    });
    assert_eq!(
        replies,
        vec![
            Outcome::Done,
            Outcome::Value(Some(Bytes::from_static(b"v")))
        ]
    );
    sim.run_for(Duration::from_millis(200));
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|r| r.event).collect();
    invariants::all(&events).unwrap();
    invariants::commit_majority(&events, 3).unwrap();
    // Every server applied the no-op and the put, the same index with the same hash
    // on all three; the get was served by a lease or a heartbeat round, not the log.
    let applied_by = |server: u64| -> Vec<(u64, u64)> {
        events
            .iter()
            .filter_map(|e| match e {
                TraceEvent::RaftApply {
                    server: s,
                    index,
                    hash,
                    ..
                } if *s == server => Some((*index, *hash)),
                _ => None,
            })
            .collect()
    };
    let first = applied_by(1);
    assert!(first.len() >= 2, "server 1 applied {first:?}");
    for server in [2, 3] {
        let other = applied_by(server);
        assert!(
            other.len() >= first.len().min(2),
            "server {server} applied {other:?}"
        );
        for (a, b) in first.iter().zip(other.iter()) {
            assert_eq!(a, b, "servers 1 and {server} applied differently");
        }
    }
}

/// A store with a table flushed, then that table removed from the disk: the next
/// open drops it and the store is refused.
///
/// A server whose store lost state runs in re-seed mode (RAFT.md §3): it traces
/// the refusal and steps no core — no term, no vote, no append. It stays
/// reachable, ignores vote and pre-vote requests altogether, and answers an
/// AppendEntries only with the re-seed ask: a rejection whose hint is 1 and whose
/// echo is 0, so no lease promise is ever measured from it.
///
/// The store's format record rides through all of it untouched (PROPOSED D-060):
/// the loss is in the engine, the record is a file of its own, and a store whose
/// engine lost writes re-seeds exactly as it did before the record existed — it
/// is never refused for its format, and the server never stops.
#[test]
fn a_server_whose_store_lost_state_asks_to_be_reseeded_and_grants_nothing() {
    let mut sim = Sim::new(SimConfig::new(5));
    let node = sim.add_node();
    let peer = sim.add_node();
    // A log big enough to flush a table.
    let table = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config(), prefix())
                .await
                .unwrap();
            let engine = store.engine().clone();
            let mut entries = Vec::new();
            for index in 1..=200u64 {
                entries.push(Entry {
                    term: 1,
                    index,
                    payload: Payload::Command(Bytes::from(vec![b'x'; 100])),
                });
            }
            store
                .persist(&Persist {
                    term: 1,
                    vote: Some(ServerId(1)),
                    truncate_from: None,
                    append: entries,
                    config: None,
                    compact_to: None,
                    settled: false,
                })
                .await
                .unwrap();
            while engine.ssts() == 0 {
                env.clock().sleep(Duration::from_millis(1)).await;
            }
            engine.levels().concat()[0].number
        })
    });
    // The disk loses the table.
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let fs = env.fs();
            fs.remove_file(&sst_path(Path::new(DIR), table))
                .await
                .unwrap();
            fs.sync_dir(Path::new(DIR)).await.unwrap();
        })
    });
    // Before the server starts, the store's format is this build's and whole.
    let gated = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            matches!(
                check_format(&env, Path::new(DIR)).await.unwrap(),
                Verdict::Recorded { whole: true, .. }
            )
        })
    });
    assert!(gated, "the store records this build's format, whole");
    let record_before = sim
        .durable_contents(node, &Path::new(DIR).join(FORMAT_FILE))
        .expect("the store carries its format record");
    assert_eq!(record_before, encode_record(STORE_FORMAT));
    // The server refuses the store and waits in re-seed mode; run never returns.
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, node_config(1, &[1, 2, 3])).await;
    });
    sim.run_for(Duration::from_millis(50));
    assert!(sim.trace().iter().any(|r| matches!(&r.event,
        TraceEvent::RaftRefused { server: 1, reason } if reason.contains("dropped tables"))));
    // The refusal is the engine's loss, not the format's: the record is the
    // bytes it was, the server never stopped, and the re-seed goes ahead.
    assert_eq!(
        sim.durable_contents(node, &Path::new(DIR).join(FORMAT_FILE)),
        Some(record_before.clone()),
        "the refusal rewrote the format record"
    );
    assert!(
        !sim.trace()
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RaftServerFailed { .. })),
        "a lost-state refusal stopped the server"
    );
    // A peer asks for a pre-vote, a vote, and sends an append.
    let answers = on_node(&mut sim, peer, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(2)).await.unwrap();
            for message in [
                Message::PreVote {
                    term: 5,
                    last_index: 0,
                    last_term: 0,
                },
                Message::RequestVote {
                    term: 5,
                    last_index: 0,
                    last_term: 0,
                    transfer: false,
                },
                Message::AppendEntries {
                    term: 5,
                    prev_index: 7,
                    prev_term: 1,
                    entries: Vec::new(),
                    commit: 0,
                    sent: 123,
                    settled: false,
                },
            ] {
                let frame = Frame {
                    from: ServerId(2),
                    message,
                };
                sock.send(addr(1), frame.encode()).await.unwrap();
            }
            let deadline = env.clock().now() + Duration::from_millis(200);
            let mut answers = Vec::new();
            loop {
                let recv = std::pin::pin!(sock.recv());
                let timer = std::pin::pin!(env.clock().sleep_until(deadline));
                match ananke_env::race(&env, recv, timer).await {
                    ananke_env::Either::Left(Ok((_, bytes))) => {
                        if let Ok(frame) = Frame::decode(bytes) {
                            answers.push(frame.message);
                        }
                    }
                    _ => break,
                }
            }
            answers
        })
    });
    // Exactly one answer: the re-seed ask for the append; the votes got nothing.
    assert_eq!(answers.len(), 1, "answers: {answers:?}");
    match &answers[0] {
        Message::AppendEntriesResponse {
            term,
            success,
            prev_index,
            hint,
            echo,
            refused,
            reseeded,
            ..
        } => {
            assert_eq!(
                (*term, *success, *prev_index, *hint, *echo),
                (5, false, 7, 1, 0),
                "the re-seed ask"
            );
            // It holds nothing of the log (D-049), and the store it lost may have voted
            // (D-212).
            assert!(*refused && *reseeded, "both marks of the loss");
        }
        other => panic!("expected the re-seed rejection, got {other:?}"),
    }
    let raft_events_of_one = sim
        .trace()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                TraceEvent::RaftTerm { server: 1, .. }
                    | TraceEvent::RaftVote { server: 1, .. }
                    | TraceEvent::RaftAppend { server: 1, .. }
            )
        })
        .count();
    assert_eq!(raft_events_of_one, 0, "the refused server stepped its core");
}

/// A refusal is durable and the refused engine does no work (D-044).
/// The same store as above — two hundred entries, a table flushed, the table
/// then lost — and the server that refuses it records the loss in the store's
/// marker before it traces the refusal, writes nothing over it afterwards, and
/// is refused again at the next start on the mark alone. Without the mark the
/// engine's own flush of the memtable the recovery replayed would rewrite the
/// manifest without the dropped table and delete the log segments that held its
/// records, and the next start would find a store that looks whole (the
/// thousand-seed premerge, seed 687).
#[test]
fn a_refusal_is_durable_and_the_refused_engine_does_no_work() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    // A log big enough to flush a table, and more records past it in the log.
    let table = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config(), prefix())
                .await
                .unwrap();
            let engine = store.engine().clone();
            let append = |from: u64, to: u64| {
                (from..=to)
                    .map(|index| Entry {
                        term: 1,
                        index,
                        payload: Payload::Command(Bytes::from(vec![b'x'; 100])),
                    })
                    .collect::<Vec<_>>()
            };
            store
                .persist(&Persist {
                    term: 1,
                    vote: Some(ServerId(1)),
                    truncate_from: None,
                    append: append(1, 200),
                    config: None,
                    compact_to: None,
                    settled: false,
                })
                .await
                .unwrap();
            while engine.ssts() == 0 {
                env.clock().sleep(Duration::from_millis(1)).await;
            }
            let table = engine.levels().concat()[0].number;
            // Past the flush: these are in the log alone, and are what the
            // refused engine would flush over the loss with.
            store
                .persist(&Persist {
                    term: 1,
                    vote: Some(ServerId(1)),
                    truncate_from: None,
                    append: append(201, 260),
                    config: None,
                    compact_to: None,
                    settled: false,
                })
                .await
                .unwrap();
            table
        })
    });
    // The disk loses the table.
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let fs = env.fs();
            fs.remove_file(&sst_path(Path::new(DIR), table))
                .await
                .unwrap();
            fs.sync_dir(Path::new(DIR)).await.unwrap();
        })
    });
    let from = sim.trace().len();
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, node_config(1, &[1, 2, 3])).await;
    });
    sim.run_for(Duration::from_millis(200));
    let records = sim.trace();
    assert!(
        records[from..]
            .iter()
            .any(|r| matches!(&r.event, TraceEvent::RaftRefused { server: 1, .. })),
        "the store is refused for the dropped table"
    );
    // The mark is durable, and it was written before the refusal was traced.
    let marker = sim
        .durable_contents(node, &marker_path(Path::new(DIR)))
        .expect("the store carries a marker");
    let marker = String::from_utf8(marker).expect("the marker is text");
    assert!(
        marker.starts_with("ananke raft store lost\n"),
        "the marker says the store lost state: {marker:?}"
    );
    assert!(
        marker.contains("dropped tables"),
        "the marker carries the refusal's reason: {marker:?}"
    );
    // The refused engine wrote nothing over the loss, before the refusal or
    // after it: no table, no manifest, no switch, no segment deleted.
    let wrote = records[from..]
        .iter()
        .filter(|r| {
            matches!(
                r.event,
                TraceEvent::SstWritten { .. }
                    | TraceEvent::ManifestWritten { .. }
                    | TraceEvent::CurrentSwitched { .. }
                    | TraceEvent::WalSegmentDeleted { .. }
            )
        })
        .count();
    assert_eq!(wrote, 0, "the refused engine wrote over the loss");
    assert!(
        records[from..]
            .iter()
            .any(|r| matches!(r.event, TraceEvent::EngineQuiesced { .. })),
        "the engine was quiesced"
    );
    // The next start is refused on the mark alone, whatever is on disk: the
    // store's own files are all there and the engine would open them.
    sim.crash(node);
    sim.restart(node);
    let from = sim.trace().len();
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, node_config(1, &[1, 2, 3])).await;
    });
    sim.run_for(Duration::from_millis(200));
    let records = sim.trace();
    let reason = records[from..]
        .iter()
        .find_map(|r| match &r.event {
            TraceEvent::RaftRefused { server: 1, reason } => Some(reason.clone()),
            _ => None,
        })
        .expect("the marked store is refused at the next start too");
    assert!(
        reason.contains("marker says this store lost state"),
        "refused on the mark: {reason}"
    );
    assert!(
        reason.contains("dropped tables"),
        "carrying the reason the first refusal recorded: {reason}"
    );
}

/// Writes `count` commands through `leader`, one after another, numbered from `first`.
fn puts(sim: &mut Sim, client: NodeId, leader: u64, first: u64, count: u64) {
    on_node(sim, client, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            for seq in first..first + count {
                let request = Request {
                    client: 1,
                    seq,
                    command: Command::Put {
                        key: Bytes::from(format!("k{}", seq % 8)),
                        value: Bytes::from_static(b"v"),
                    },
                };
                sock.send(addr(leader), request.encode()).await.unwrap();
                loop {
                    let (_, bytes) = sock.recv().await.unwrap();
                    let response = Response::decode(bytes).unwrap();
                    if response.seq == seq {
                        assert_eq!(response.reply, Reply::Outcome(Outcome::Done));
                        break;
                    }
                }
            }
        })
    });
}

/// The word that a loss is settled belongs to one store (D-212). The one-group server takes
/// it once for the store that its re-seed built. It keeps the word over a restart, and over
/// an install into that store. When it loses that store too, the next one starts without the
/// word and is told anew.
// D-212: a re-seeded follower counts behind a fence.
#[test]
fn a_reseeded_server_is_told_once_for_each_store_it_loses() {
    let mut sim = Sim::new(SimConfig::new(5));
    let servers: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    // Short logs, so that the leader feeds a follower that fell behind a snapshot.
    let config = |id| {
        let mut config = node_config(id, &[1, 2, 3]);
        config.raft.snapshot_threshold = 16;
        config
    };
    for (id, &node) in (1..).zip(&servers) {
        spawn_server(&sim, node, config(id));
    }
    sim.run_for(Duration::from_millis(500));
    let leader = sim
        .trace()
        .iter()
        .rev()
        .find_map(|r| match r.event {
            TraceEvent::RaftLeader { server, .. } => Some(server),
            _ => None,
        })
        .expect("a leader after 500 ms");
    let (victim, node) = (1..)
        .zip(servers.iter().copied())
        .find(|&(id, _)| id != leader)
        .expect("a follower");
    // How often the victim was told, and how many snapshots it installed. A store that opens
    // states its snapshot again, right after the end of its log, and that is no install.
    let seen = |sim: &Sim| {
        let trace = sim.trace();
        let told = trace
            .iter()
            .filter(|r| {
                matches!(r.event,
                    TraceEvent::RaftReseedSettled { server, .. } if server == victim)
            })
            .count();
        let installed = trace
            .windows(2)
            .filter(|pair| {
                let snapshot = matches!(pair[1].event,
                    TraceEvent::RaftSnapshot { server, taken: false, .. } if server == victim);
                let stated_again = matches!(pair[0].event,
                    TraceEvent::RaftTruncate { server, .. } if server == victim);
                snapshot && !stated_again
            })
            .count();
        (told, installed)
    };
    // One step of the test: how often the victim was told by now, and whether it installed a
    // snapshot since the step before. How many it took is the leader's affair.
    let mut before = 0;
    let mut step = |sim: &Sim, told: usize, installs: bool, what: &str| {
        let (said, installed) = seen(sim);
        assert_eq!((said, installed > before), (told, installs), "{what}");
        before = installed;
    };
    let lose = |sim: &mut Sim| {
        sim.crash(node);
        sim.restart(node);
        on_node(sim, node, |env| {
            Box::pin(async move {
                mark_store_lost(&env, Path::new(DIR), "its disk lost writes")
                    .await
                    .unwrap();
            })
        });
        spawn_server(sim, node, config(victim));
        sim.run_for(Duration::from_secs(1));
    };
    puts(&mut sim, client, leader, 0, 40);
    step(&sim, 0, false, "nothing was lost yet");
    lose(&mut sim);
    step(&sim, 1, true, "the rebuilt store is told");
    // A restart on the same store.
    sim.crash(node);
    sim.restart(node);
    spawn_server(&sim, node, config(victim));
    sim.run_for(Duration::from_secs(1));
    step(&sim, 1, false, "the word is on the disk");
    // An install into the same store.
    let others: Vec<NodeId> = servers
        .iter()
        .copied()
        .filter(|&other| other != node)
        .chain([client])
        .collect();
    sim.partition(&[node], &others);
    puts(&mut sim, client, leader, 40, 80);
    sim.heal();
    sim.run_for(Duration::from_secs(1));
    step(&sim, 1, true, "an install keeps the word");
    lose(&mut sim);
    step(&sim, 2, true, "the next store is told anew");
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|r| r.event).collect();
    invariants::all(&events).unwrap();
    invariants::commit_majority(&events, 3).unwrap();
    invariants::no_vote_after_a_loss(&events).unwrap();
    invariants::settled_once(&events).unwrap();
}

/// The other shape of a format-2 store whose engine lost writes (PROPOSED
/// D-060): a rotted record in the middle of the log. The engine refuses the
/// damage, the server marks the store lost and re-seeds, and the format record
/// beside it is the bytes it was — the loss is never read as another format, and
/// the server never stops for one.
#[test]
fn a_store_whose_log_record_rotted_reseeds_and_keeps_its_record() {
    let mut sim = Sim::new(SimConfig::new(11));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config(), prefix())
                .await
                .unwrap();
            store
                .persist(&Persist {
                    term: 1,
                    vote: Some(ServerId(1)),
                    truncate_from: None,
                    append: (1..=8u64)
                        .map(|index| Entry {
                            term: 1,
                            index,
                            payload: Payload::Command(Bytes::from(vec![b'x'; 40])),
                        })
                        .collect(),
                    config: None,
                    compact_to: None,
                    settled: false,
                })
                .await
                .unwrap();
        })
    });
    // One bit of the first log record's payload, with records after it: a hole
    // in the middle of the state, not a torn tail.
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let path = Path::new(DIR).join("000001.wal");
            let file = env
                .fs()
                .open(&path, ananke_env::OpenOptions::new().read(true).write(true))
                .await
                .unwrap();
            let byte = ananke_env::File::read_at(&file, 24, 1).await.unwrap();
            ananke_env::File::write_at(&file, 24, Bytes::from(vec![byte[0] ^ 0x20]))
                .await
                .unwrap();
            ananke_env::File::sync(&file).await.unwrap();
        })
    });
    let record_before = sim
        .durable_contents(node, &Path::new(DIR).join(FORMAT_FILE))
        .expect("the store carries its format record");
    let from = sim.trace().len();
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, node_config(1, &[1, 2, 3])).await;
    });
    sim.run_for(Duration::from_millis(100));
    let records = sim.trace();
    assert!(
        records[from..]
            .iter()
            .any(|r| matches!(&r.event, TraceEvent::RaftRefused { server: 1, .. })),
        "the rotted log refuses the store"
    );
    assert!(
        !records[from..]
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RaftServerFailed { .. })),
        "a lost-state refusal stopped the server"
    );
    assert_eq!(
        sim.durable_contents(node, &Path::new(DIR).join(FORMAT_FILE)),
        Some(record_before),
        "the refusal rewrote the format record"
    );
}

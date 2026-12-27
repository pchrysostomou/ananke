//! One server under the simulator, without faults: three servers elect a leader and
//! apply a client's write on every server; and a server whose store lost state runs
//! in re-seed mode (RAFT.md §3): it has no core to step, grants nothing, and asks
//! every AppendEntries to feed it from index 1, the snapshot ask.

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::on_node;

use ananke_env::sim::{Refused, Sim, SimConfig, TraceRecord};
use ananke_env::{Clock, Environment, FileSystem, Instant, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{Persist, Variant, Variants};
use ananke_raft::format::{FORMAT_FILE, STORE_FORMAT, Verdict, check_format, encode_record};
use ananke_raft::message::{Frame, Message};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::snapshot;
use ananke_raft::store::{
    KeyPrefix, Marker, RaftStore, mark_store, mark_store_lost, marker, marker_path,
};
use ananke_raft::types::{Entry, Payload};
use ananke_raft::{NodeConfig, RaftConfig, ServerId, invariants, run};
use ananke_storage::manifest::sst_path;
use ananke_storage::{EngineConfig, wal};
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

/// A follower that is written by hand, for a test that is about the frames alone: it grants what
/// it is asked, and takes every append. A quarantined one's answers echo 0.
fn spawn_follower(sim: &Sim, node: NodeId, id: u64, quarantined: bool) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("follower", async move {
        let sock = inner.net().bind(addr(id)).await.unwrap();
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
                    sent,
                    ..
                } => Message::AppendEntriesResponse {
                    term,
                    success: true,
                    prev_index,
                    match_index: prev_index + entries.len() as u64,
                    hint: 0,
                    echo: if quarantined { 0 } else { sent },
                    local: 1,
                    incarnation: if quarantined { 2 } else { 1 },
                    refused: false,
                    reseeded: false,
                },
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

/// A peer that is written by hand too, and says these things to server 1 at these times, whatever
/// it hears.
fn spawn_script(sim: &Sim, node: NodeId, id: u64, script: Vec<(Duration, Message)>) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("script", async move {
        let sock = inner.net().bind(addr(id)).await.unwrap();
        for (at, message) in script {
            inner.clock().sleep_until(Instant::ZERO + at).await;
            let frame = Frame {
                from: ServerId(id),
                message,
            };
            sock.send(addr(1), frame.encode()).await.unwrap();
        }
        std::future::pending::<()>().await;
    });
}

/// An append of the leader of `term` behind the entry at `prev`, which is of term 1 if there is
/// one, with one entry more or with none.
fn append(term: u64, prev: u64, entry: bool) -> Message {
    let next = entry.then(|| Entry {
        term,
        index: prev + 1,
        payload: Payload::Command(Bytes::from_static(b"x")),
    });
    Message::AppendEntries {
        term,
        prev_index: prev,
        prev_term: prev.min(1),
        entries: next.into_iter().collect(),
        commit: 0,
        sent: 1,
        settled: false,
    }
}

/// What server `id` sends, if that is what the event tells.
fn sent_by(id: u64, event: &TraceEvent) -> Option<Message> {
    let TraceEvent::MessageSent { from, payload, .. } = event else {
        return None;
    };
    let frame = Frame::decode(payload.bytes().clone()).ok()?;
    (*from == addr(id)).then_some(frame.message)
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
    for (id, &node) in (2..).zip(&followers) {
        spawn_follower(&sim, node, id, true);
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

/// A server of one group hosts no range, so it has none that could merge. It refuses each
/// command of a merge at receipt, as it does every other command about a range, and puts none
/// of them in its log: a leader that did not would apply it as nothing and answer `Done`.
// D-240
#[test]
fn a_one_group_leader_refuses_every_command_of_a_merge_and_appends_none() {
    let mut sim = Sim::new(SimConfig::new(3));
    let server = sim.add_node();
    spawn_server(&sim, server, node_config(1, &[1]));
    let client = sim.add_node();
    sim.run_for(Duration::from_millis(500));
    let commands = [
        Command::MergeBegin {
            right: 3,
            right_generation: 1,
            boundary: Bytes::from_static(b"k"),
            voters: vec![1],
        },
        Command::Subsume {
            into: 2,
            into_start: Bytes::from_static(b"a"),
            begun: 4,
            right_generation: 1,
            voters: vec![1],
        },
        Command::Merge {
            right: Bytes::from_static(b"d"),
            begun: 4,
            right_index: 5,
        },
        Command::MergeAbort { right: 3, begun: 4 },
        Command::Unfreeze {
            from: 2,
            begun: 4,
            index: 5,
        },
        Command::RequestMerge { right: 3 },
        Command::MergeStatus { left: 2, begun: 4 },
        // Last, so that the server is known to lead and to propose.
        Command::Put {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
        },
    ];
    let replies = on_node(&mut sim, client, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            let mut replies = Vec::new();
            for (seq, command) in (0..).zip(commands) {
                let request = Request {
                    client: 1,
                    seq,
                    command,
                };
                sock.send(addr(1), request.encode()).await.unwrap();
                let (_, bytes) = sock.recv().await.unwrap();
                let response = Response::decode(bytes).unwrap();
                assert_eq!((response.client, response.seq), (1, seq));
                replies.push(response.reply);
            }
            replies
        })
    });
    let refused = Reply::RangeMismatch {
        descriptors: Vec::new(),
    };
    let mut expected = vec![refused; 7];
    expected.push(Reply::Outcome(Outcome::Done));
    assert_eq!(replies, expected);
    let proposed = sim
        .trace()
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RaftProposed { .. }))
        .count();
    assert_eq!(proposed, 1, "only the put is an entry");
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

/// What each command of [`spawn_client`]'s was answered, by the command's number.
type Answers = Arc<Mutex<BTreeMap<u64, Outcome>>>;

/// Client `id` on `node`: asks one command after the other of whoever leads, and leaves each
/// answer in `answers`.
// D-NNN
fn spawn_client(
    sim: &Sim,
    node: NodeId,
    id: u64,
    commands: impl Iterator<Item = (u64, Command)> + Send + 'static,
    answers: Answers,
) {
    let env = sim.env(node);
    env.clone().spawn("client", async move {
        let port = u16::try_from(id).expect("small");
        let sock = env.net().bind((addr(9).ip(), port).into()).await.unwrap();
        let mut target = 1;
        for (seq, command) in commands {
            let request = Request {
                client: id,
                seq,
                command,
            };
            loop {
                sock.send(addr(target), request.encode()).await.unwrap();
                // An answer to the client that had this port in an earlier life can still come.
                let reply = loop {
                    let (_, bytes) = sock.recv().await.unwrap();
                    let response = Response::decode(bytes).unwrap();
                    if (response.client, response.seq) == (id, seq) {
                        break response.reply;
                    }
                };
                match reply {
                    Reply::NotLeader { leader: Some(l) } => target = l.0,
                    Reply::NotLeader { leader: None } => target = target % 3 + 1,
                    Reply::Outcome(outcome) => {
                        answers.lock().unwrap().insert(seq, outcome);
                        break;
                    }
                    reply @ Reply::RangeMismatch { .. } => panic!("{reply:?}"),
                }
                env.clock().sleep(Duration::from_millis(5)).await;
            }
        }
    });
}

/// Runs on until `node` has written something into the newest segment of its log that no sync has
/// covered yet: a server that ends now leaves a tail there.
// D-NNN
fn run_until_its_log_has_a_tail(sim: &mut Sim, node: NodeId) {
    for _ in 0..100_000 {
        let names = sim.durable_names(node, Path::new(DIR));
        let newest = names.iter().filter_map(|name| wal::segment_of(name)).max();
        let newest = newest.map(|n| wal::segment_path(Path::new(DIR), n));
        if newest.is_some_and(|path| sim.unsynced(node, &path) > 0) {
            return;
        }
        sim.run_steps(1);
    }
    panic!("no moment at which the log of {node} had a tail");
}

/// The writes that three servers of one group acknowledged and do not have at the end, and how
/// many they acknowledged. Under load each server in turn is killed four times, at a moment at
/// which it has not synced its last write to its log, and starts again on what its machine's
/// memory holds. Then all three machines lose power together, and a client asks for every write.
///
/// The loss of power leaves such a last write whole in one case of two. So a server whose starts
/// all go by what they read, without a sync of it, keeps its log in one case of sixteen.
// D-NNN
fn lost_after_kills_and_a_loss_of_power(seed: u64, log: wal::Variant) -> (Vec<u64>, usize) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let servers: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    let clients = sim.add_node();
    for &node in &servers {
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(3));
    }
    let start = |sim: &Sim, server: usize| {
        let id = u64::try_from(server).expect("small") + 1;
        let mut config = node_config(id, &[1, 2, 3]);
        config.engine.wal_variant = log;
        // One segment for each life of a server, and no table.
        config.engine.memtable_bytes = 1 << 20;
        config.engine.segment_bytes = 1 << 20;
        spawn_server(sim, servers[server], config);
    };
    let answers = Answers::default();
    let key = |n: u64| Bytes::from(format!("k{n}"));
    (0..3).for_each(|server| start(&sim, server));
    for kills in 0..=12 {
        // A client does not ask twice, so new ones come with each kill.
        for client in 1..=3 {
            let puts = (0..).map(move |n| {
                let n = 100_000 * kills + 1_000 * client + n;
                let (key, value) = (key(n), key(n));
                (n, Command::Put { key, value })
            });
            spawn_client(&sim, clients, client, puts, answers.clone());
        }
        sim.run_for(Duration::from_micros(500_000 + 370 * seed));
        if kills < 12 {
            let server = usize::try_from(kills % 3).expect("small");
            run_until_its_log_has_a_tail(&mut sim, servers[server]);
            sim.kill(servers[server]);
            sim.restart(servers[server]);
            start(&sim, server);
        }
        sim.crash(clients);
        sim.restart(clients);
    }
    for &node in &servers {
        sim.crash(node);
        sim.restart(node);
    }
    (0..3).for_each(|server| start(&sim, server));
    let written: Vec<u64> = answers.lock().unwrap().keys().copied().collect();
    let read = Answers::default();
    for _ in 0..60 {
        // Each second a new client asks for what has no answer yet.
        let answered = |n: &u64| read.lock().unwrap().contains_key(n);
        let left: Vec<u64> = written.iter().filter(|n| !answered(n)).copied().collect();
        if left.is_empty() {
            break;
        }
        let gets = left
            .into_iter()
            .map(move |n| (n, Command::Get { key: key(n) }));
        spawn_client(&sim, clients, 1, gets, read.clone());
        sim.run_for(Duration::from_secs(1));
        sim.crash(clients);
        sim.restart(clients);
    }
    let read = read.lock().unwrap();
    assert_eq!(read.len(), written.len(), "seed {seed}: answers to reads");
    let there = |n: &u64| read.get(n) == Some(&Outcome::Value(Some(key(*n))));
    let lost = written.iter().filter(|n| !there(n)).copied().collect();
    (lost, written.len())
}

/// A group whose servers are killed, start again, acknowledge writes and then lose power together
/// still has every write that it acknowledged. With a log whose open does not sync what it has
/// read, the loss of power tears an older segment of a server, whose next start throws the newer
/// ones away with what was acknowledged in them.
// D-NNN
#[test]
fn a_group_that_is_killed_and_then_loses_power_keeps_what_it_acknowledged() {
    let runs = |log| {
        let run = move |seed| (seed, lost_after_kills_and_a_loss_of_power(seed, log));
        (0..16).map(run).collect::<Vec<_>>()
    };
    for (seed, (lost, written)) in runs(wal::Variant::Correct) {
        assert!(written > 100, "seed {seed}: {written} writes");
        assert!(
            lost.is_empty(),
            "seed {seed}: {lost:?} of {written} are gone"
        );
    }
    let without = runs(wal::Variant::OpenTrustsTheMemory);
    let gone = without.iter().filter(|(_, (lost, _))| !lost.is_empty());
    let gone: Vec<_> = gone.map(|(seed, (lost, _))| (seed, lost.len())).collect();
    println!(
        "without the sync writes are gone on {} of 16 seeds: {gone:?}",
        gone.len()
    );
    assert!(gone.len() > 8, "more than half of the seeds: {gone:?}");
}

/// A server that is its group's only one runs under load on a disk that refuses it `refused`, once,
/// in its log. Its process ends, by a kill or with a loss of `power`. It starts again, acknowledges
/// more, loses power, starts once more, and is asked for every write that it acknowledged. The
/// errors with which [`run`] returned, how many writes were acknowledged, and which are gone.
// D-NNN
fn after_a_refusal(
    seed: u64,
    refused: Refused,
    power: bool,
    log: wal::Variant,
) -> (Vec<String>, usize, Vec<u64>) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let (server, clients) = (sim.add_node(), sim.add_node());
    sim.set_disk_delay(server, Duration::from_millis(1), Duration::from_millis(3));
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let start = |sim: &mut Sim| {
        let mut config = node_config(1, &[1]);
        config.engine.wal_variant = log;
        let (env, errors) = (sim.env(server), errors.clone());
        env.clone().spawn("raft", async move {
            let error = run(env, config).await.expect_err("its socket stays open");
            errors.lock().unwrap().push(error.to_string());
        });
        // It elects itself.
        sim.run_for(Duration::from_secs(1));
    };
    let key = |n: u64| Bytes::from(format!("k{n}"));
    let answers = Answers::default();
    let writes = |sim: &Sim, client: u64| {
        let puts = (1_000 * client..).map(move |n| {
            let (key, value) = (key(n), key(n));
            (n, Command::Put { key, value })
        });
        spawn_client(sim, clients, client, puts, answers.clone());
    };
    start(&mut sim);
    writes(&sim, 1);
    writes(&sim, 2);
    sim.run_for(Duration::from_micros(200_000 + 370 * seed));
    let disk = sim.env(server);
    disk.fs()
        .refuse_next(refused, |path| path.extension() == Some("wal".as_ref()));
    sim.run_for(Duration::from_millis(100));
    // Where the refused write was that of an apply, the two clients wait for ever, and the server
    // hears of its log with the next command.
    writes(&sim, 3);
    sim.run_for(Duration::from_millis(100));
    assert!(!disk.fs().refusal_is_due());
    if power {
        sim.crash(server);
    } else {
        sim.kill(server);
    }
    sim.restart(server);
    let before = answers.lock().unwrap().len();
    start(&mut sim);
    writes(&sim, 4);
    sim.run_for(Duration::from_millis(200));
    let written: Vec<u64> = answers.lock().unwrap().keys().copied().collect();
    assert!(
        log != wal::Variant::Correct || written.len() > before + 10,
        "seed {seed}: the next process acknowledges"
    );
    sim.crash(server);
    sim.restart(server);
    start(&mut sim);
    let read = Answers::default();
    let gets = written.clone().into_iter();
    let gets = gets.map(move |n| (n, Command::Get { key: key(n) }));
    spawn_client(&sim, clients, 5, gets, read.clone());
    sim.run_for(Duration::from_secs(10));
    let read = read.lock().unwrap();
    let there = |n: &u64| read.get(n) == Some(&Outcome::Value(Some(key(*n))));
    let gone = written.iter().filter(|n| !there(n)).copied().collect();
    let errors = errors.lock().unwrap().clone();
    (errors, written.len(), gone)
}

/// A server whose disk refuses its log a write, or a sync, stops with that error. It starts again
/// and has every write that it acknowledged, also after a loss of power. A log that goes on after
/// a failure loses some, where the refused write was that of an apply: the server goes on then.
// D-NNN
#[test]
fn a_server_whose_disk_refuses_a_write_of_its_log_stops_and_keeps_what_it_acknowledged() {
    let mut gone_with_the_old_log = Vec::new();
    for seed in 0..16 {
        for (refused, what) in [
            (Refused::Write { kept: 0 }, "write"),
            (Refused::Write { kept: 30 }, "write"),
            (Refused::Sync { kept: 0 }, "sync"),
            (Refused::Sync { kept: 1 }, "sync"),
        ] {
            for power in [false, true] {
                let of = format!("seed {seed}, {refused:?}, power lost: {power}");
                let (errors, written, gone) =
                    after_a_refusal(seed, refused, power, wal::Variant::Correct);
                assert_eq!(errors, [format!("the disk refused the {what}")], "{of}");
                assert!(gone.is_empty(), "{of}: {gone:?} of {written} are gone");
                let old = wal::Variant::GoesOnAfterAFailure;
                let (_, written, gone) = after_a_refusal(seed, refused, power, old);
                if !gone.is_empty() {
                    gone_with_the_old_log.push((of, gone.len(), written));
                }
            }
        }
    }
    println!(
        "with the old log writes are gone in {} of 128 runs: {gone_with_the_old_log:?}",
        gone_with_the_old_log.len()
    );
    assert!(gone_with_the_old_log.len() > 12, "one run in ten");
}

/// The marker of a store is written in place, so a process that is killed before its sync leaves
/// one that reads whole and is not on the disk. Whoever reads it has it on the disk, name and
/// content: a loss of power later does not turn the store into a lost one.
// D-NNN
#[test]
fn a_marker_that_was_read_stays_after_a_loss_of_power() {
    let whole = |sim: &mut Sim, node| {
        let read = on_node(sim, node, |env| async move {
            marker(&env, Path::new(DIR)).await
        });
        read.unwrap() == Marker::Whole
    };
    let mut met = 0;
    for (seed, steps) in (0..8).flat_map(|seed| (1..24).map(move |steps| (seed, steps))) {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(1));
        let env = sim.env(node);
        env.clone().spawn("marks", async move {
            env.fs().create_dir_all(Path::new(DIR)).await.unwrap();
            mark_store(&env, Path::new(DIR)).await.unwrap();
        });
        sim.run_steps(steps);
        sim.kill(node);
        sim.restart(node);
        let on_disk = sim.durable_contents(node, &marker_path(Path::new(DIR)));
        if on_disk.is_none_or(|bytes| Marker::of(Some(&bytes)) != Marker::Whole)
            && whole(&mut sim, node)
        {
            met += 1;
            sim.crash(node);
            sim.restart(node);
            assert!(
                whole(&mut sim, node),
                "seed {seed}, killed after {steps} steps"
            );
        }
    }
    assert!(
        met >= 8,
        "a marker that was not on the disk read whole {met} times"
    );
}

/// A server that loses its power inside the first open of its store, at whatever step before it
/// begins to mark that store as its own, comes up as one that starts for the first time: it takes
/// the half-made store neither for a lost one nor for one that it knew. It has told nobody
/// anything by then: it speaks once its store is open and marked.
// D-NNN
#[test]
fn a_server_that_loses_power_in_its_first_open_starts_for_the_first_time() {
    let mut unmarked_without_current = 0;
    for seed in 0..8 {
        for steps in 1.. {
            let mut sim = Sim::new(SimConfig::new(seed));
            let node = sim.add_node();
            sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(1));
            spawn_server(&sim, node, node_config(1, &[1]));
            sim.run_steps(steps);
            let marker = marker_path(Path::new(DIR));
            sim.crash(node);
            sim.restart(node);
            // Its open is over.
            if sim.durable_contents(node, &marker).is_some() {
                break;
            }
            let names = sim.durable_names(node, Path::new(DIR));
            let has = |name: &str| names.iter().any(|n| n == Path::new(name));
            unmarked_without_current += u32::from(has("MANIFEST-000001") && !has("CURRENT"));
            let crashed = sim.trace_len();
            spawn_server(&sim, node, node_config(1, &[1]));
            sim.run_for(Duration::from_secs(2));
            let after = sim.trace_from(crashed);
            let refused = after.iter().find(|record| {
                matches!(
                    record.event,
                    TraceEvent::RaftRefused { .. } | TraceEvent::RaftServerFailed { .. }
                )
            });
            assert!(refused.is_none(), "seed {seed}, {steps} steps: {refused:?}");
            let leads = |event: &TraceEvent| matches!(event, TraceEvent::RaftLeader { .. });
            let on_disk = sim.durable_contents(node, &marker);
            assert!(
                on_disk.is_some_and(|bytes| Marker::of(Some(&bytes)) == Marker::Whole)
                    && after.iter().any(|record| leads(&record.event)),
                "seed {seed}, {steps} steps: the server did not come up"
            );
        }
    }
    println!("a first manifest without a CURRENT: {unmarked_without_current} times");
    assert!(unmarked_without_current >= 8);
}

/// A leader whose own disk is slow is late too. Meanwhile ticks fall due, and the answers that
/// keep it in office wait in its inbox. Check quorum counts its window in ticks, so if they all
/// went first the leader would give up its office with the answers of a majority at hand. But an
/// answer does not wait for the ticks of a late loop. It has its turn by lot, as in a loop that is
/// on time, and on none of these seeds do ten ticks win the lot one after another.
///
/// An append of the former leader can lie in front of the answers. The server refuses it whatever
/// comes first. So it does not wait either, and the answers do not wait behind it. They have their
/// turn after it, each by lot. Ten ticks come before the first answer on 12 of 2,048 such draws, so
/// one such leader in a hundred and seventy gives up its office. If the append waited all would.
// D-215: an append of the core's own term or of a later one waits for the ticks of a late loop,
// and nothing else does.
#[test]
fn a_leader_that_was_slow_to_write_takes_the_answers_that_waited() {
    let ms = Duration::from_millis;
    // From the last tick of one window of check quorum until past the last tick of the next.
    let late = ms(115);
    let heartbeat = |event: &TraceEvent| {
        matches!(sent_by(1, event), Some(Message::AppendEntries { entries, .. })
            if entries.is_empty())
    };
    let refuses = |event: &TraceEvent| {
        sent_by(1, event).is_some_and(|message| message.answers_an_earlier_term())
    };
    // Whether the leader gives up its office, with such an append in front of the answers or without.
    let gives_up = |seed, former: bool| {
        let mut sim = Sim::new(SimConfig::new(seed));
        let server = sim.add_node();
        let followers: Vec<NodeId> = (0..2).map(|_| sim.add_node()).collect();
        let client = sim.add_node();
        // Server 2 led in term 5, and server 1 will lead in term 6.
        on_node(&mut sim, server, |env| {
            Box::pin(async move {
                let (store, _) = RaftStore::open_dir(env.clone(), engine_config(), prefix())
                    .await
                    .unwrap();
                let persist = Persist {
                    term: 5,
                    vote: Some(ServerId(2)),
                    truncate_from: None,
                    append: Vec::new(),
                    config: None,
                    compact_to: None,
                    settled: false,
                };
                store.persist(&persist).await.unwrap();
            })
        });
        spawn_server(&sim, server, node_config(1, &[1, 2, 3]));
        for (id, &node) in (2..).zip(&followers) {
            spawn_follower(&sim, node, id, false);
        }
        sim.run_for(ms(300));
        // Its first heartbeat leaves at the second tick of its office, and every tenth ends a
        // window.
        let records = sim.trace();
        let first = records.iter().find(|record| heartbeat(&record.event));
        let first = first.expect("server 1 leads by now").at;
        let ends = first + ms(80 + 200);
        // A write comes just after that, and before the answers to that tick's heartbeats. So
        // does the old append.
        sim.run_for(ends.duration_since(sim.now()) - Duration::from_micros(500));
        let env = sim.env(client);
        env.clone().spawn("client", async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            let request = Request {
                client: 1,
                seq: 0,
                command: Command::Put {
                    key: Bytes::from_static(b"k"),
                    value: Bytes::from_static(b"v"),
                },
            };
            sock.send(addr(1), request.encode()).await.unwrap();
            if former {
                env.clock().sleep(Duration::from_micros(500)).await;
                let frame = Frame {
                    from: ServerId(2),
                    message: append(5, 0, false),
                };
                sock.send(addr(1), frame.encode()).await.unwrap();
            }
        });
        sim.run_for(ms(1));
        sim.set_disk_delay(server, late, late);
        sim.run_for(Duration::from_micros(250));
        sim.set_disk_delay(server, Duration::ZERO, Duration::ZERO);
        sim.run_for(late + ms(50));
        let records = sim.trace();
        let next = records
            .iter()
            .find(|record| record.at > ends + ms(1) && heartbeat(&record.event));
        let next = next.expect("it goes on").at;
        assert!(next >= ends + late, "seed {seed}: the loop is late");
        let events = || records.iter().map(|record| &record.event);
        assert_eq!(events().any(refuses), former, "seed {seed}");
        events().any(|event| matches!(event, TraceEvent::RaftQuorumLost { server: 1, .. }))
    };
    let of_20 = |former| (0..20).filter(|&seed| gives_up(seed, former)).count();
    assert_eq!(of_20(false), 0);
    let lost = of_20(true);
    assert!(
        lost <= 2,
        "behind an old append {lost} of 20 leaders give up"
    );
}

/// A follower whose disk is slow is late, and an append can wait for it. It steps the ticks that
/// fell due meanwhile first, all but one, so the promise that it makes with its answer is as long
/// as the leader's lease takes it to be. It refuses a pre-vote that is sent 70 ms after the
/// append, and grants one that comes once the promise is over. So it does for a heartbeat, for an
/// append with an entry, and for a heartbeat of a leader in a later term.
///
/// The pair: `LateTicksAfterMessages` is the server that lets the lot say which comes first. On
/// some seeds it counts the old ticks against the new promise, and grants the first pre-vote
/// while the leader's lease runs.
// D-215: an append of the core's own term or of a later one waits for the ticks of a late loop.
#[test]
fn a_follower_that_was_slow_to_write_steps_its_ticks_before_an_append() {
    let ms = Duration::from_millis;
    let answers = |seed, waiting: &Message, variants: Variants| -> Vec<bool> {
        let mut sim = Sim::new(SimConfig::new(seed));
        let [server, leader, other] = [(); 3].map(|()| sim.add_node());
        let mut config = node_config(1, &[1, 2, 3]);
        config.raft.variants = variants;
        spawn_server(&sim, server, config);
        let appends = vec![(ms(5), append(1, 0, true)), (ms(78), waiting.clone())];
        spawn_script(&sim, leader, 2, appends);
        let question = Message::PreVote {
            term: 3,
            last_index: 2,
            last_term: 1,
        };
        let questions = vec![(ms(148), question.clone()), (ms(185), question)];
        spawn_script(&sim, other, 3, questions);
        // It writes the entry of the first append from 6 ms until 86 ms.
        sim.run_until(Instant::ZERO + Duration::from_micros(5_500));
        sim.set_disk_delay(server, ms(80), ms(80));
        sim.run_for(ms(1));
        sim.set_disk_delay(server, Duration::ZERO, Duration::ZERO);
        sim.run_until(Instant::ZERO + ms(200));
        let records = sim.trace();
        let answers = |event: &TraceEvent| {
            matches!(
                sent_by(1, event),
                Some(Message::AppendEntriesResponse { .. })
            )
        };
        let first = records.iter().find(|record| answers(&record.event));
        let first = first.expect("it takes the append").at;
        assert!(first >= Instant::ZERO + ms(86), "seed {seed}: it is late");
        let votes = records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftVote { granted, pre, .. } => {
                assert!(pre, "nobody asks for a vote");
                Some(granted)
            }
            _ => None,
        });
        votes.collect()
    };
    for waiting in [append(1, 1, false), append(1, 1, true), append(2, 1, false)] {
        let mut broken = 0;
        for seed in 0..20 {
            assert_eq!(
                answers(seed, &waiting, Variants::correct()),
                [false, true],
                "seed {seed}, {waiting:?}"
            );
            let late = answers(seed, &waiting, Variant::LateTicksAfterMessages.into());
            assert!(
                late[1],
                "seed {seed}: the promise is over by then: {late:?}"
            );
            broken += usize::from(late[0]);
        }
        assert!(broken > 0, "the lot never gives it first: {waiting:?}");
    }
}

/// A server reads its clock once for an append, and steps every tick that was due then but the
/// last. A tick can take it longer than a tick is long. This one is the only voter of its group,
/// so once its election timeout is over it elects itself and writes its new term, and here its
/// disk takes 35 ms for that. The ticks that fall due meanwhile are younger than the append and
/// come after it. If they went first too, a server whose ticks are slow would never come to its
/// messages.
///
/// Its timer tells which ticks it has stepped, since it always runs for ten of them. The first
/// append comes at 6 ms and takes until 136 ms to write. The second one waits by then, and twelve
/// ticks go before it. The tenth of them makes the server a leader. The tenth from the last one
/// that was due does it again, at 220 ms.
// D-215: the loop reads its clock once for an append, and no tick is left out.
#[test]
fn a_late_server_steps_the_ticks_that_were_due_when_it_took_an_append() {
    let ms = Duration::from_millis;
    for seed in 0..20 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let [server, peer] = [(); 2].map(|()| sim.add_node());
        let mut config = node_config(1, &[1, 2]);
        config.initial_voters = vec![ServerId(1)];
        config.raft.election_ticks = (10, 11);
        spawn_server(&sim, server, config);
        let appends = vec![(ms(5), append(5, 0, true)), (ms(120), append(9, 0, false))];
        spawn_script(&sim, peer, 2, appends);
        // To write is two operations, one after the other.
        let half = |of: Duration| of / 2;
        sim.run_until(Instant::ZERO + ms(1));
        sim.set_disk_delay(server, half(ms(130)), half(ms(130)));
        sim.run_until(Instant::ZERO + ms(100));
        sim.set_disk_delay(server, half(ms(35)), half(ms(35)));
        sim.run_until(Instant::ZERO + ms(300));
        let trace = sim.trace();
        let offices = trace.iter().filter_map(|record| match record.event {
            TraceEvent::RaftLeader { term, .. } => {
                Some((term, record.decided.as_nanos() / 1_000_000))
            }
            _ => None,
        });
        assert_eq!(
            offices.collect::<Vec<_>>(),
            [(6, 136), (10, 220)],
            "seed {seed}"
        );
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
    let put = |seq: u64| Command::Put {
        key: Bytes::from(format!("k{}", seq % 8)),
        value: Bytes::from_static(b"v"),
    };
    commands(sim, client, leader, first, (first..first + count).map(put));
}

/// Has `leader` do these commands, one after another, numbered from `first`.
fn commands(
    sim: &mut Sim,
    client: NodeId,
    leader: u64,
    first: u64,
    commands: impl IntoIterator<Item = Command>,
) {
    let commands: Vec<Command> = commands.into_iter().collect();
    on_node(sim, client, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            for (seq, command) in (first..).zip(commands) {
                let request = Request {
                    client: 1,
                    seq,
                    command,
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

/// A third server, written by hand, that has nothing: it refuses each append, so the leader
/// streams its snapshot to it. It answers the first chunk as the receiver of another take's
/// stream does that holds the chunk's whole file, and the next one as a receiver that has
/// installed another take. From then on it takes each append. `seen` gets every chunk.
fn spawn_receiver_of_another_take(sim: &Sim, node: NodeId, seen: Arc<Mutex<Vec<Message>>>) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("receiver", async move {
        let sock = inner.net().bind(addr(3)).await.unwrap();
        loop {
            let (_, bytes) = sock.recv().await.unwrap();
            let Ok(frame) = Frame::decode(bytes) else {
                continue;
            };
            let message = match frame.message.clone() {
                Message::AppendEntries {
                    term,
                    prev_index,
                    entries,
                    sent,
                    ..
                } => {
                    let success = seen.lock().unwrap().len() > 1;
                    Message::AppendEntriesResponse {
                        term,
                        success,
                        prev_index,
                        match_index: if success {
                            prev_index + entries.len() as u64
                        } else {
                            0
                        },
                        hint: u64::from(!success),
                        echo: sent,
                        local: 1,
                        incarnation: 1,
                        refused: false,
                        reseeded: false,
                    }
                }
                Message::InstallSnapshot {
                    term,
                    last_index,
                    last_term,
                    take,
                    file,
                    total,
                    ..
                } => {
                    let mut seen = seen.lock().unwrap();
                    seen.push(frame.message);
                    // The take behind this one, or none where the leader names none.
                    let other = (last_index, last_term, if take == 0 { 0 } else { take + 1 });
                    if seen.len() == 1 {
                        snapshot::ack(term, other, file, total)
                    } else {
                        snapshot::installed(term, other)
                    }
                }
                _ => continue,
            };
            let from = ServerId(3);
            let _ = sock.send(addr(1), Frame { from, message }.encode()).await;
        }
    });
}

/// A real leader names the take in every chunk of its stream. An answer to another take's
/// stream says nothing about the place of this one, so the leader sends the same chunk
/// again; that the snapshot is installed ends the stream whichever take brought it. Without
/// the take in the stream the leader goes on behind a file that the receiver never had.
// D-226: a stream is known by its take as well.
#[test]
fn a_real_leader_takes_no_place_from_an_answer_to_another_takes_stream() {
    for variants in [Variants::correct(), Variant::StreamOfNoTake.into()] {
        let mut config = SimConfig::new(381);
        config.net.p_drop = 0.0;
        config.net.p_duplicate = 0.0;
        let mut sim = Sim::new(config);
        let [one, two, three, client] = [(); 4].map(|()| sim.add_node());
        let mut config = node_config(1, &[1, 2, 3]);
        config.raft.snapshot_threshold = 12;
        config.raft.variants = variants;
        spawn_server(&sim, one, config);
        spawn_follower(&sim, two, 2, false);
        let seen = Arc::new(Mutex::new(Vec::new()));
        spawn_receiver_of_another_take(&sim, three, seen.clone());
        sim.run_for(Duration::from_millis(500));
        puts(&mut sim, client, 1, 1, 40);
        sim.run_for(Duration::from_secs(5));
        let seen: Vec<(u32, Bytes, u64)> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|chunk| match chunk {
                Message::InstallSnapshot {
                    take, file, offset, ..
                } => (*take, file.clone(), *offset),
                other => unreachable!("not a chunk: {other:?}"),
            })
            .collect();
        let [first, second] = &seen[..] else {
            panic!("{variants:?}: `Installed` ends the stream at its second chunk: {seen:?}");
        };
        if variants.is_correct() {
            assert_ne!(first.0, 0, "a chunk names its take");
            assert_eq!(first, second, "the same chunk again");
        } else {
            assert_eq!((first.0, second.0), (0, 0), "no chunk names a take");
            assert_ne!(
                first.1, second.1,
                "on behind a file that was never sent whole"
            );
        }
    }
}

/// Has server 3, which has nothing, refuse the first append that it gets, say so once more after
/// 120 ms, and be silent from then on. Returns when it spoke last.
fn speaks_twice(sim: &mut Sim, node: NodeId) -> Instant {
    on_node(sim, node, |env| {
        Box::pin(async move {
            let sock = env.net().bind(addr(3)).await.unwrap();
            let message = loop {
                let (_, bytes) = sock.recv().await.unwrap();
                if let Ok(Frame {
                    message:
                        Message::AppendEntries {
                            term,
                            prev_index,
                            sent,
                            ..
                        },
                    ..
                }) = Frame::decode(bytes)
                {
                    break Message::AppendEntriesResponse {
                        term,
                        success: false,
                        prev_index,
                        match_index: 0,
                        hint: 1,
                        echo: sent,
                        local: 1,
                        incarnation: 1,
                        refused: false,
                        reseeded: false,
                    };
                }
            };
            let from = ServerId(3);
            let frame = Frame { from, message }.encode();
            sock.send(addr(1), frame.clone()).await.unwrap();
            env.clock().sleep(Duration::from_millis(120)).await;
            sock.send(addr(1), frame).await.unwrap();
            env.clock().now()
        })
    })
}

/// A real leader whose core gives a change up ends the stream to the silent server where it
/// stands. No further chunk goes out, and the checkpoint that only this stream still read is
/// deleted then, not at the next take. The leader that waits on is the same run up to that
/// moment. It sends the chunk again, which shows that the stream was under way.
// D-245: a change whose new server is silent is given up.
#[test]
fn a_real_leader_stops_the_stream_of_a_change_that_it_gives_up() {
    /// The chunks that went to server 3: when, and of which checkpoint (its index and take).
    type Chunks = Vec<(Instant, (u64, u32))>;
    let run = |variants: Variants| {
        let mut config = SimConfig::new(317);
        config.net.p_drop = 0.0;
        config.net.p_duplicate = 0.0;
        let mut sim = Sim::new(config);
        let [one, three, client] = [(); 3].map(|()| sim.add_node());
        let mut config = node_config(1, &[1, 3]);
        config.initial_voters = vec![ServerId(1)];
        config.raft.snapshot_threshold = 4;
        config.raft.variants = variants;
        spawn_server(&sim, one, config);
        sim.run_for(Duration::from_millis(500));
        puts(&mut sim, client, 1, 1, 40);
        let voters = vec![1, 3];
        commands(&mut sim, client, 1, 41, [Command::Change { voters }]);
        let spoke = speaks_twice(&mut sim, three);
        // Writes until 100 ms before the end, so that the leader has taken newer checkpoints
        // than the one that the last stream reads, and takes none after it.
        let mut seq = 42;
        while sim.now() < spoke + Duration::from_millis(1_900) {
            puts(&mut sim, client, 1, seq, 1);
            seq += 1;
        }
        let written = sim.now();
        sim.run_for(Duration::from_secs(2));
        let records = sim.trace();
        let chunks: Chunks = records
            .iter()
            .filter_map(|r| match sent_by(1, &r.event) {
                Some(Message::InstallSnapshot {
                    last_index, take, ..
                }) => Some((r.at, (last_index, take))),
                _ => None,
            })
            .collect();
        (records, chunks, spoke, written)
    };
    let (records, chunks, spoke, written) = run(Variants::correct());
    let (held_records, held, ..) = run(Variant::SilentServerHoldsTheChange.into());

    let gives_up = |e: &TraceEvent| matches!(e, TraceEvent::RaftChangeGivenUp { silent: 3, .. });
    let ended = records
        .iter()
        .find(|r| gives_up(&r.event))
        .expect("the change is given up")
        .at;
    // The leader takes the word between two of its ticks, so the 200th behind it comes after 1.99
    // to 2 s, and the word was some milliseconds on its way.
    let silence = ended.duration_since(spoke);
    assert!(
        (1_990..=2_020).contains(&silence.as_millis()),
        "ten timeouts of silence: {silence:?}"
    );
    assert!(written < ended, "the last write came before it");
    assert!(!held_records.iter().any(|r| gives_up(&r.event)));

    let late = chunks.iter().filter(|(at, _)| *at > ended).count();
    assert_eq!(late, 0, "chunks behind the end of the change");
    let before = chunks.len();
    assert_eq!(chunks[..], held[..before], "one run up to there");
    let resend = Duration::from_millis(50);
    let (last, of) = chunks[before - 1];
    assert!(ended <= last + resend, "a chunk is out");
    let (next, next_of) = held[before];
    assert!(
        next_of == of && next <= last + resend + Duration::from_millis(1),
        "the leader that waits on sends it again: {last:?}, {next:?}"
    );

    let deleted = |records: &[TraceRecord]| {
        let of_the_stream = |r: &TraceRecord| {
            matches!(r.event, TraceEvent::RaftSnapshotDeleted { last_index, take, .. }
                if (last_index, take) == (of.0, u64::from(of.1)))
        };
        let at = records.iter().find(|r| of_the_stream(r));
        at.map(|r| r.at)
    };
    let gone = deleted(&records).expect("nothing reads the stream's checkpoint any more");
    assert!(
        ended <= gone && gone <= ended + resend,
        "{ended:?}, {gone:?}"
    );
    assert!(
        deleted(&held_records).is_none_or(|at| at > ended + resend),
        "the leader that waits on still reads it"
    );
}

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
use ananke_raft::message::{Frame, Incarnation, Message};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::snapshot;
use ananke_raft::store::{
    KeyPrefix, Marker, RaftStore, mark_store, mark_store_lost, marker, marker_path,
};
use ananke_raft::types::{Entry, Payload};
use ananke_raft::{NodeConfig, RaftConfig, ServerId, invariants, run};
use ananke_storage::manifest::sst_path;
use ananke_storage::{EngineConfig, engine, wal};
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
        lease_reads: true,
    }
}

/// Which store an answer to a request for a vote names, where the request names this one.
type Names = fn(Option<Incarnation>) -> Option<Incarnation>;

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
    spawn_voter(sim, node, id, quarantined, |_| None);
}

/// [`spawn_follower`], whose yes names the store that `names` gives for the one that asked.
fn spawn_voter(sim: &Sim, node: NodeId, id: u64, quarantined: bool, names: Names) {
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
                Message::RequestVote { term, asker, .. } => Message::RequestVoteResponse {
                    term,
                    granted: true,
                    asker: names(asker),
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

/// The server of one group has both halves of D-312 too: its request for a vote names the store that
/// asks, and a yes that was said to another store, or to none, does not count. The followers of the three
/// runs differ in nothing but the number that they give back.
// D-312: a vote, its answer and the word name the store that they are for.
#[test]
fn a_one_group_server_counts_only_a_yes_for_its_own_store() {
    let run = |names: Names| {
        let mut sim = Sim::new(SimConfig::new(11));
        let mut config = node_config(1, &[1, 2, 3]);
        config.raft.names_stores = true;
        let server = sim.add_node();
        spawn_server(&sim, server, config);
        for id in [2, 3] {
            let node = sim.add_node();
            spawn_voter(&sim, node, id, false, names);
        }
        sim.run_for(Duration::from_secs(3));
        let events: Vec<TraceEvent> = sim.trace().into_iter().map(|r| r.event).collect();
        let asker = |event: &TraceEvent| match sent_by(1, event)? {
            Message::RequestVote { asker, .. } => Some(asker),
            _ => None,
        };
        let leads = |event: &TraceEvent| matches!(event, TraceEvent::RaftLeader { server: 1, .. });
        let askers: Vec<_> = events.iter().filter_map(asker).collect();
        (askers, events.iter().any(leads))
    };
    let (askers, led) = run(|asker| asker);
    let mine = askers.first().copied().flatten();
    assert!(
        mine.is_some_and(|mine| mine != Incarnation(0)) && askers.iter().all(|it| *it == mine),
        "each request names the one store that asks: {askers:?}"
    );
    assert!(led, "a yes for that store counts");
    let another: Names = |asker| asker.map(|Incarnation(store)| Incarnation(store.wrapping_add(1)));
    for (whose, names) in [("another store", another), ("no store", |_| None)] {
        let (askers, led) = run(names);
        assert!(!led, "a yes for {whose} made it the leader");
        assert!(askers.len() > 4, "it goes on asking: {askers:?}");
    }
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

/// What server 1 answers to each of `commands`, which `client` sends one after the other.
fn ask(sim: &mut Sim, client: NodeId, commands: Vec<Command>) -> Vec<Reply> {
    on_node(sim, client, |env| {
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
    })
}

/// A server that is the only voter answers a read whether or not its lease may. Nobody else can
/// lead, and a round would have nobody to ask (RAFT.md §1). The trace says what the answer rested
/// on.
// D-296
#[test]
fn a_voter_that_is_alone_answers_a_read_with_the_lease_off() {
    let asked = |lease_reads| {
        let mut sim = Sim::new(SimConfig::new(3));
        let server = sim.add_node();
        let config = NodeConfig {
            lease_reads,
            ..node_config(1, &[1])
        };
        spawn_server(&sim, server, config);
        let client = sim.add_node();
        sim.run_for(Duration::from_millis(500));
        let key = Bytes::from_static(b"k");
        let put = Command::Put {
            key: key.clone(),
            value: Bytes::from_static(b"v"),
        };
        let replies = ask(&mut sim, client, vec![put, Command::Get { key }]);
        let leases: Vec<bool> = sim
            .trace()
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftRead { lease, .. } => Some(lease),
                _ => None,
            })
            .collect();
        (replies, leases)
    };
    let value = Some(Bytes::from_static(b"v"));
    let replies = [Outcome::Done, Outcome::Value(value)].map(Reply::Outcome);
    assert_eq!(asked(true), (replies.to_vec(), vec![true]));
    assert_eq!(asked(false), (replies.to_vec(), vec![false]));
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
    let replies = ask(&mut sim, client, Vec::from(commands));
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
// D-275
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
// D-275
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
// D-275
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
// D-275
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
// D-275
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
    // A command that comes later finds a server that has stopped, whatever write was refused.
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
/// and has every write that it acknowledged, also after a loss of power. After a log that goes on
/// behind a failure the next start can find a hole, take it for damage and refuse the store.
// D-275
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

/// How many tables at level 0 bring a compaction.
const LEVEL_0: usize = 4;

/// What the disk of a leader refuses, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeaderRefused {
    /// Nothing: the leader loses power, and the others take as long as they take then.
    Crash,
    /// Nothing either: its socket ends.
    Socket,
    /// The write of a table in a flush.
    Flush,
    /// The write of a table in a compaction.
    Compaction,
    /// The creation of `CURRENT.tmp`, with which a flush switches to the manifest that it has
    /// written (#55).
    Switch,
    /// The write of an apply, into the log.
    ApplyWrites,
    /// The read of an apply, from a table: a compare-and-set looks at its key.
    ApplyReads,
}

/// What came of a group of three whose leader's disk refused it one operation.
struct AfterRefusal {
    /// The errors with which `run` returned on that server, and how often it returned without one.
    errors: Vec<String>,
    unsaid: usize,
    /// How many of them came within two seconds of the refusal, before any client asked again.
    early: usize,
    /// How long after the refusal another server led, if one did within two seconds.
    next_leader: Option<Duration>,
    /// How many commands had no answer when the run ended, and how many were asked.
    left: usize,
    asked: usize,
    /// How far each server had applied at the end, the one with that disk first.
    applied: [u64; 3],
    events: Vec<TraceEvent>,
}

/// Runs one step after the other until `node` has traced from `from` on what `seen` looks for.
fn until(sim: &mut Sim, node: NodeId, from: usize, mut seen: impl FnMut(&TraceEvent) -> bool) {
    let mut from = from;
    for _ in 0..20_000_000 {
        for record in sim.trace_from(from) {
            from += 1;
            if record.node == Some(node) && seen(&record.event) {
                return;
            }
        }
        sim.run_steps(1);
    }
    panic!("it was never traced");
}

/// Runs a group of three with one client. The leader's disk refuses `what`, and the client asks
/// nothing more, so that nothing but the refused operation can tell the server that it cannot go
/// on. Two seconds later the first leader's process ends, where `run` had returned, and starts
/// again, and the commands that have no answer yet are asked anew. `old` is the server before
/// D-294.
fn leader_refused(seed: u64, what: LeaderRefused, old: bool) -> AfterRefusal {
    let mut sim = Sim::new(SimConfig::new(seed));
    let nodes: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    let clients = sim.add_node();
    let errors: Arc<Mutex<Vec<(u64, String)>>> = Arc::default();
    let unsaid: Arc<Mutex<usize>> = Arc::default();
    let start = |sim: &Sim, id: u64| {
        let mut config = node_config(id, &[1, 2, 3]);
        config.engine.l0_trigger = LEVEL_0;
        if old {
            let variants = [Variant::ApplyFailsAlone, Variant::SocketEndsUnsaid];
            config.raft.variants = Variants::of(&variants);
            config.engine.variant = engine::Variant::FlusherEndsAlone;
        }
        let (env, errors) = (sim.env(nodes[id as usize - 1]), errors.clone());
        let unsaid = unsaid.clone();
        env.clone().spawn("raft", async move {
            match run(env, config).await {
                Err(error) => errors.lock().unwrap().push((id, error.to_string())),
                Ok(()) => *unsaid.lock().unwrap() += 1,
            }
        });
    };
    for (id, &node) in (1..).zip(&nodes) {
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(3));
        start(&sim, id);
    }
    let leader_since = |sim: &Sim, from: usize, not: u64| {
        let of = |record: &TraceRecord| match record.event {
            TraceEvent::RaftLeader { server, .. } if server != not => Some(server),
            _ => None,
        };
        sim.trace_from(from).iter().rev().find_map(of)
    };
    let command = move |n: u64| {
        let (key, value) = (Bytes::from(format!("k{n}")), Bytes::from(vec![7; 200]));
        match what {
            // Each looks at a key that the first writes have put, and that is in a table by now.
            LeaderRefused::ApplyReads if n >= 60 => Command::Cas {
                key: Bytes::from(format!("k{}", n - 60)),
                expect: Some(value.clone()),
                value,
            },
            _ => Command::Put { key, value },
        }
    };
    let answers = Answers::default();
    let wave = answers.clone();
    spawn_client(&sim, clients, 1, (0..).map(move |n| (n, command(n))), wave);
    while answers.lock().unwrap().len() < 70 {
        sim.run_for(Duration::from_millis(10));
    }
    let leader = leader_since(&sim, 0, 0).expect("it answers");
    let node = nodes[leader as usize - 1];
    let disk = sim.env(node);
    let table: fn(&Path) -> bool = |path| path.extension() == Some("sst".as_ref());
    let refusal = match what {
        LeaderRefused::Crash | LeaderRefused::Socket => None,
        LeaderRefused::Flush | LeaderRefused::Compaction => {
            // A compaction comes right after the flush that makes the fourth table at level 0.
            let (mut tables, compacts) = (0, what == LeaderRefused::Compaction);
            until(&mut sim, node, 0, |event| {
                match event {
                    TraceEvent::SstWritten { level: 0, .. } => tables += 1,
                    TraceEvent::CompactionWritten { level: 0, .. } => tables = 0,
                    _ => {}
                }
                matches!(event, TraceEvent::CurrentSwitched { .. })
                    && tables > 0
                    && compacts == (tables >= LEVEL_0)
            });
            Some((Refused::Write { kept: 0 }, table))
        }
        LeaderRefused::Switch => {
            let switch: fn(&Path) -> bool = |path| path.ends_with("CURRENT.tmp");
            Some((Refused::Create, switch))
        }
        LeaderRefused::ApplyWrites | LeaderRefused::ApplyReads => {
            // The refusal waits for the moment between the commit of an entry and its apply. The
            // client asks one command at a time, so nothing else is on its way then.
            let from = sim.trace_len();
            let commits = |event: &TraceEvent| matches!(event, TraceEvent::RaftCommit { .. });
            until(&mut sim, node, from, commits);
            if what == LeaderRefused::ApplyReads {
                Some((Refused::Read, table))
            } else {
                let log: fn(&Path) -> bool = |path| path.extension() == Some("wal".as_ref());
                Some((Refused::Write { kept: 0 }, log))
            }
        }
    };
    if let Some((refused, means)) = refusal {
        disk.fs().refuse_next(refused, means);
        for _ in 0..50_000 {
            if !disk.fs().refusal_is_due() {
                break;
            }
            sim.run_for(Duration::from_micros(100));
        }
        assert!(
            !disk.fs().refusal_is_due(),
            "seed {seed}, {what:?}: it was not met"
        );
    } else if what == LeaderRefused::Socket {
        sim.close_sockets(node);
    } else {
        sim.crash(node);
    }
    sim.crash(clients);
    sim.restart(clients);
    let (refused, met) = (sim.trace_len(), sim.now());
    let mut next_leader = None;
    while sim.now() < met + Duration::from_secs(2) {
        sim.run_for(Duration::from_millis(1));
        if next_leader.is_none() && leader_since(&sim, refused, leader).is_some() {
            next_leader = Some(sim.now() - met);
        }
    }
    let early = errors
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, _)| *id == leader)
        .count();
    if early > 0 || what == LeaderRefused::Crash {
        if what != LeaderRefused::Crash {
            sim.kill(node);
        }
        sim.restart(node);
        start(&sim, leader);
        sim.run_for(Duration::from_secs(1));
    }
    let asked = answers.lock().unwrap().len() as u64 + 1;
    for client in 2..5 {
        let answered = answers.lock().unwrap();
        let left: Vec<u64> = (0..asked).filter(|n| !answered.contains_key(n)).collect();
        drop(answered);
        let again = left.into_iter().map(move |n| (n, command(n)));
        spawn_client(&sim, clients, client, again, answers.clone());
        sim.run_for(Duration::from_secs(1));
    }
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|record| record.event).collect();
    let applied_by = |id: u64| {
        let of = |event: &TraceEvent| match event {
            TraceEvent::RaftApply { server, index, .. } if *server == id => Some(*index),
            _ => None,
        };
        events.iter().filter_map(of).max().unwrap_or(0)
    };
    let others = [leader % 3 + 1, (leader + 1) % 3 + 1];
    let unsaid = *unsaid.lock().unwrap();
    let errors = errors.lock().unwrap();
    let mine = errors.iter().filter(|(id, _)| *id == leader);
    AfterRefusal {
        errors: mine.map(|(_, error)| error.clone()).collect(),
        unsaid,
        early,
        next_leader,
        left: asked as usize - answers.lock().unwrap().len(),
        asked: asked as usize,
        applied: [leader, others[0], others[1]].map(applied_by),
        events,
    }
}

/// A leader whose disk refuses what its flusher or an apply needs stops with that error, though no
/// client asks it for anything more. Another server leads within the second that a loss of power is
/// given too, and each command gets its answer. After its next start the first server has applied
/// all that the others have (#432, #455, #55).
///
/// The pair is the server as it was, `ApplyFailsAlone` with an engine under `FlusherEndsAlone`. On
/// the same seeds it goes on leading. After an error of the flusher it has an engine that makes no
/// table any more. After an apply that failed it answers nobody, for as long as nobody asks for
/// more: a refused write has ended its log, so the next command stops it, and after a refused read
/// not even that does. After an error of its socket it stops too, and `run` returns no error, as
/// though somebody had asked it to end.
// D-294: an error of the flusher or of an apply ends the server.
#[test]
fn a_leader_whose_apply_or_flusher_fails_stops_and_another_leads() {
    let failed = |event: &TraceEvent| matches!(event, TraceEvent::FlusherFailed { .. });
    for (what, says) in [
        (LeaderRefused::Crash, None),
        (LeaderRefused::Socket, Some("socket closed")),
        (LeaderRefused::Flush, Some("the disk refused the write")),
        (
            LeaderRefused::Compaction,
            Some("the disk refused the write"),
        ),
        (LeaderRefused::Switch, Some("the disk refused the creation")),
        (
            LeaderRefused::ApplyWrites,
            Some("the disk refused the write"),
        ),
        (LeaderRefused::ApplyReads, Some("the disk refused the read")),
    ] {
        let applies = matches!(what, LeaderRefused::ApplyWrites | LeaderRefused::ApplyReads);
        let (mut longest, mut asked, mut unanswered) = (Duration::ZERO, 0, 0);
        for seed in 0..20 {
            let of = format!("seed {seed}, {what:?}");
            let right = leader_refused(seed, what, false);
            assert_eq!(right.errors, Vec::from_iter(says), "{of}");
            let next = right.next_leader.expect("another server leads");
            assert!(next < Duration::from_secs(1), "{of}: after {next:?}");
            (longest, asked) = (longest.max(next), asked + right.asked);
            assert_eq!(right.left, 0, "{of}: of {} commands", right.asked);
            let [first, second, third] = right.applied;
            assert!(
                first == second && second == third,
                "{of}: {:?}",
                right.applied
            );
            let flusher = right.events.iter().any(failed);
            let disk = !matches!(what, LeaderRefused::Crash | LeaderRefused::Socket);
            assert_eq!(flusher, disk && !applies, "{of}");
            invariants::all(&right.events).unwrap();
            if what == LeaderRefused::Crash {
                continue;
            }

            let old = leader_refused(seed, what, true);
            assert_eq!(right.unsaid, 0, "{of}");
            if what == LeaderRefused::Socket {
                assert_eq!((old.errors.len(), old.unsaid), (0, 1), "{of}");
                assert!(old.next_leader.is_some(), "{of}: it has stopped too");
                continue;
            }
            assert_eq!((old.early, old.next_leader), (0, None), "{of}");
            // The next command ends the server whose log has ended (D-275), and the others go on.
            let later = usize::from(what == LeaderRefused::ApplyWrites);
            assert_eq!(old.errors.len(), later, "{of}");
            // The engine without a flusher still takes writes, and the server that applies nothing
            // answers nobody. Where a command has ended that server, the others do, and how many
            // answers come before the run ends is the seed's.
            let reads = what == LeaderRefused::ApplyReads;
            assert!(later > 0 || (old.left > 0) == reads, "{of}: {}", old.left);
            unanswered += usize::from(old.left > 0);
        }
        println!(
            "{what:?}: another server led after {longest:?} at the latest, {asked} commands; the \
             server as it was left commands without an answer on {unanswered} of 20 seeds"
        );
    }
}

/// The marker of a store is written in place, so a process that is killed before its sync leaves
/// one that reads whole and is not on the disk. Whoever reads it has it on the disk, name and
/// content: a loss of power later does not turn the store into a lost one.
// D-275
#[test]
fn a_marker_that_was_read_stays_after_a_loss_of_power() {
    let whole = |sim: &mut Sim, node| {
        let read = on_node(sim, node, |env| async move {
            marker(&env, Path::new(DIR)).await
        });
        read.unwrap() == Marker::Whole(None)
    };
    let mut met = 0;
    for (seed, steps) in (0..8).flat_map(|seed| (1..24).map(move |steps| (seed, steps))) {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(1));
        let env = sim.env(node);
        env.clone().spawn("marks", async move {
            env.fs().create_dir_all(Path::new(DIR)).await.unwrap();
            mark_store(&env, Path::new(DIR), None).await.unwrap();
        });
        sim.run_steps(steps);
        sim.kill(node);
        sim.restart(node);
        let on_disk = sim.durable_contents(node, &marker_path(Path::new(DIR)));
        if on_disk.is_none_or(|bytes| Marker::of(Some(&bytes)) != Marker::Whole(None))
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
// D-275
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
                on_disk.is_some_and(|bytes| Marker::of(Some(&bytes)) == Marker::Whole(None))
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
                    votes_again: None,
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

/// When the last tick of the third window of check quorum of [`waited_behind`]'s leader is due, and
/// what its trace says from the time on at which its loop goes on.
struct LateLeader {
    ends: Instant,
    after: Vec<TraceRecord>,
}

impl LateLeader {
    /// When check quorum ended its office, if it did.
    fn lost(&self) -> Option<Instant> {
        let lost = |event: &TraceEvent| matches!(event, TraceEvent::RaftQuorumLost { .. });
        let lost = self.after.iter().find(|record| lost(&record.event));
        lost.map(|record| record.decided)
    }
}

/// Server 1 leads three. Both followers fall silent as the third window of its check quorum
/// begins. From 20 ms before the end of that window on its loop waits 120 ms for its disk, and
/// meanwhile `waiting` comes to its inbox. A window is 140 ms here, so no other one ends in that
/// time. The last tick of the window is the second one that is owed when the loop goes on.
fn waited_behind(seed: u64, waiting: &[Message], variants: Variants) -> LateLeader {
    let ms = Duration::from_millis;
    let late = ms(120);
    let mut sim = Sim::new(SimConfig::new(seed));
    let server = sim.add_node();
    let followers: Vec<NodeId> = (0..2).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let mut config = node_config(1, &[1, 2, 3]);
    config.raft.election_ticks = (14, 28);
    config.raft.variants = variants;
    spawn_server(&sim, server, config);
    for (id, &node) in (2..).zip(&followers) {
        spawn_follower(&sim, node, id, false);
    }
    // Its first heartbeat leaves at the second tick of its office.
    let first = loop {
        sim.run_for(ms(1));
        assert!(
            sim.now() < Instant::ZERO + ms(1_000),
            "seed {seed}: no office"
        );
        let mut records = sim.trace().into_iter();
        if let Some(record) = records.find(|record| {
            matches!(sent_by(1, &record.event), Some(Message::AppendEntries { entries, .. })
                if entries.is_empty())
        }) {
            break record.at;
        }
    };
    let ends = first + ms(400);
    let half = Duration::from_micros(500);
    sim.run_until(ends - ms(140) - half);
    for &follower in &followers {
        sim.block(follower, server);
    }
    sim.run_until(ends - ms(20) - half);
    let (env, waiting) = (sim.env(client), waiting.to_vec());
    env.clone().spawn("client", async move {
        let sock = env.net().bind(addr(9)).await.unwrap();
        let command = Command::Put {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
        };
        let request = Request {
            client: 1,
            seq: 0,
            command,
        };
        sock.send(addr(1), request.encode()).await.unwrap();
        for message in waiting {
            env.clock().sleep(ms(5)).await;
            let frame = Frame {
                from: ServerId(2),
                message,
            };
            sock.send(addr(1), frame.encode()).await.unwrap();
        }
    });
    sim.run_for(ms(1));
    sim.set_disk_delay(server, late, late);
    sim.run_for(Duration::from_micros(250));
    sim.set_disk_delay(server, Duration::ZERO, Duration::ZERO);
    sim.run_until(ends + ms(90));
    let before = sim.trace().len();
    let heartbeats = |record: &TraceRecord| {
        record.at > ends - ms(19)
            && matches!(
                sent_by(1, &record.event),
                Some(Message::AppendEntries { .. })
            )
    };
    assert!(
        !sim.trace().iter().any(heartbeats),
        "seed {seed}: the loop waits"
    );
    sim.run_until(ends + ms(135));
    LateLeader {
        ends,
        after: sim.trace().split_off(before),
    }
}

/// The answer of server 2 to an append of the leader of `term`.
fn answer(term: u64, success: bool, hint: u64, refused: bool) -> Message {
    Message::AppendEntriesResponse {
        term,
        success,
        prev_index: 1,
        match_index: u64::from(success),
        hint,
        echo: 1,
        local: 1,
        incarnation: 1,
        refused,
        reseeded: false,
    }
}

/// A leader's loop is late, and the last tick of a window of check quorum is among those that it
/// owes. If one follower of two has answered meanwhile the leader keeps its office: before that
/// tick the answer counts, although it lies in the inbox. The pair: `WaitingAnswersDoNotCount` is
/// the server as built, where the lot says which goes first, and on some seeds the tick does.
///
/// Nothing else keeps the office. A leader that is cut off loses it at that tick, and so does one
/// whose inbox holds an answer of an earlier term, one to an append of an earlier term, or the one
/// of a refused server whose stream stands still. The server as built loses it at the same tick.
// D-279: the answers that wait count before an office ends.
#[test]
fn a_late_leader_counts_the_answers_that_wait_before_its_office_ends() {
    let as_built = || Variants::from(Variant::WaitingAnswersDoNotCount);
    let mut broken = 0;
    for seed in 0..20 {
        let good = [answer(1, true, 0, false)];
        let kept = waited_behind(seed, &good, Variants::correct());
        assert_eq!(kept.lost(), None, "seed {seed}: it gives up its office");
        broken += usize::from(waited_behind(seed, &good, as_built()).lost().is_some());
        for (what, waiting) in [
            ("nothing", None),
            (
                "an answer of an earlier term",
                Some(answer(0, true, 0, false)),
            ),
            (
                "one to an append of an earlier term",
                Some(answer(1, false, 0, false)),
            ),
            ("a refused server's", Some(answer(1, false, 1, true))),
        ] {
            let waiting: Vec<Message> = waiting.into_iter().collect();
            let late = waited_behind(seed, &waiting, Variants::correct());
            let lost = late.lost().unwrap_or_else(|| {
                panic!("seed {seed}: it keeps its office, and what waits is {what}")
            });
            assert!(
                lost >= late.ends + Duration::from_millis(99),
                "seed {seed}: {what}"
            );
            let as_built = waited_behind(seed, &waiting, as_built()).lost();
            assert_eq!(as_built, Some(lost), "seed {seed}: {what}, as built");
        }
    }
    println!("as built {broken} of 20 leaders give up with an answer in the inbox");
    assert!(broken > 0, "the lot never gives it to the tick");
}

/// An append that waits beside the answers waits for its ticks still. It is of a later term, so it
/// ends the office when it is stepped. The answer behind it goes before the tick that would end
/// the office, and eleven of the twelve ticks that are owed go before the append.
// D-279, D-215: only answers to an office are taken before their turn.
#[test]
fn an_append_beside_the_answers_that_wait_still_waits_for_its_ticks() {
    for seed in 0..20 {
        let waiting = [append(9, 0, false), answer(1, true, 0, false)];
        let late = waited_behind(seed, &waiting, Variants::correct());
        assert_eq!(
            late.lost(),
            None,
            "seed {seed}: it gives up its office first"
        );
        let follows = late
            .after
            .iter()
            .position(|record| matches!(record.event, TraceEvent::RaftTerm { term: 9, .. }));
        let follows = follows.expect("the append is stepped");
        let heartbeats = late.after[..follows].iter().filter(|record| {
            matches!(&record.event, TraceEvent::MessageSent { to, .. } if *to == addr(2))
                && matches!(
                    sent_by(1, &record.event),
                    Some(Message::AppendEntries { .. })
                )
        });
        let heartbeats = heartbeats.count();
        assert!(
            heartbeats >= 5,
            "seed {seed}: {heartbeats} heartbeats before the append"
        );
    }
}

/// What server 1 did in a row of reads, in the order of its trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Did {
    /// It stepped a tick: it sends a heartbeat at each.
    Tick,
    /// It has served a read, by its lease or after a round.
    Served { lease: bool },
    /// Check quorum has ended its office.
    Deposed,
}

/// A row of reads at server 1, which leads three (D-279).
struct RowOfReads {
    /// When the core confirmed the first read. Every tick that was due by then is stepped.
    began: Instant,
    /// When each read was confirmed.
    confirmed: Vec<Instant>,
    /// What the server did after `began`.
    did: Vec<(Instant, Did)>,
    /// What the client heard.
    replies: Vec<Reply>,
}

impl RowOfReads {
    /// A client asks server 1 at once for a value that lies in a table on its disk, `reads` times.
    /// The disk takes 2 ms for whatever it is asked, and a read asks it twice. One event confirms
    /// them all (`at_once`) if the office is so young that no lease holds: no follower is heard
    /// until every read is there, and the first answer then is behind the round of each. Later the
    /// lease confirms each as its request is stepped, and each request is an event of its own.
    fn run(seed: u64, reads: u64, at_once: bool, variants: Variants) -> Self {
        let ms = Duration::from_millis;
        let mut sim = Sim::new(SimConfig::new(seed));
        let [server, second, third, client] = [(); 4].map(|()| sim.add_node());
        for (id, node) in (1..).zip([server, second, third]) {
            let mut config = node_config(id, &[1, 2, 3]);
            config.raft.variants = variants;
            config.raft.heartbeat_ticks = 1;
            if id > 1 {
                config.raft.election_ticks = (40, 50);
            }
            spawn_server(&sim, node, config);
        }
        sim.run_until(Instant::ZERO + ms(250));
        // The other puts fill the memtable several times over, so the first value is on the disk.
        let put = |n: u64| Command::Put {
            key: Bytes::from(format!("k{n}")),
            value: Bytes::from(vec![b'v'; 600]),
        };
        commands(&mut sim, client, 1, 0, (0..16).map(put));
        if !at_once {
            // A lease counts on a follower's clock once it was watched for two windows of 400 ms.
            sim.run_until(Instant::ZERO + ms(1_500));
        }
        for from in [second, third] {
            if at_once {
                sim.block(from, server);
            }
        }
        let before = sim.trace().len();
        let replies = Arc::new(Mutex::new(Vec::new()));
        let (env, heard) = (sim.env(client), replies.clone());
        env.clone().spawn("reader", async move {
            let sock = env.net().bind(addr(9)).await.unwrap();
            for seq in 0..reads {
                let command = Command::Get {
                    key: Bytes::from_static(b"k0"),
                };
                let request = Request {
                    client: 2,
                    seq,
                    command,
                };
                sock.send(addr(1), request.encode()).await.unwrap();
            }
            loop {
                let (_, bytes) = sock.recv().await.unwrap();
                let response = Response::decode(bytes).unwrap();
                heard.lock().unwrap().push(response.reply);
            }
        });
        sim.set_disk_delay(server, ms(2), ms(2));
        if at_once {
            sim.run_for(ms(5));
            sim.heal();
        }
        sim.run_for(ms(200) + ms(10) * u32::try_from(reads).unwrap());
        let trace = sim.trace();
        let row = &trace[before..];
        let confirmed: Vec<Instant> = row
            .iter()
            .filter(|record| matches!(record.event, TraceEvent::RaftRead { server: 1, .. }))
            .map(|record| record.decided)
            .collect();
        let began = *confirmed.first().expect("a read is served");
        let did = |record: &TraceRecord| match &record.event {
            TraceEvent::RaftRead {
                server: 1, lease, ..
            } => Some(Did::Served { lease: *lease }),
            TraceEvent::RaftQuorumLost { server: 1, .. } => Some(Did::Deposed),
            event @ TraceEvent::MessageSent { to, .. } if *to == addr(2) => {
                let sent = sent_by(1, event);
                matches!(sent, Some(Message::AppendEntries { .. })).then_some(Did::Tick)
            }
            _ => None,
        };
        let after = row.iter().filter(|record| record.at > began);
        Self {
            began,
            confirmed,
            did: after
                .filter_map(|record| Some((record.at, did(record)?)))
                .collect(),
            replies: Arc::try_unwrap(replies).map_or_else(
                |shared| shared.lock().unwrap().clone(),
                |alone| alone.into_inner().unwrap(),
            ),
        }
    }

    /// How many reads were served, and how many of them began while a tick that was due had not
    /// been stepped. One read begins as the one before it ends, and the ticks between the two take
    /// no time. The server started with the run, so its ticks are due at every tenth millisecond.
    fn served(&self) -> (usize, usize) {
        let due_by = |at: Instant| at.duration_since(Instant::ZERO).as_millis() / 10;
        let (mut stepped, mut served, mut owing) = (due_by(self.began), 0, 0);
        let mut turn = self.began;
        for &(at, did) in &self.did {
            match did {
                Did::Tick => stepped += 1,
                Did::Served { .. } => {
                    owing += usize::from(stepped < due_by(turn));
                    served += 1;
                    turn = at;
                }
                Did::Deposed => {}
            }
        }
        (served, owing)
    }
}

/// While a row of reads goes on, the server steps every tick before the first read that begins
/// after it fell due, whether one event has confirmed the reads or each came by itself. The pair:
/// `ReadsBeforeADueTick` is the server as built. It steps no tick within a row that one event has
/// confirmed. Where each read is an event of its own the lot says which goes first.
// D-279: a tick that is due goes before the next read.
#[test]
fn a_server_steps_the_ticks_that_are_due_before_each_read_of_a_row() {
    for at_once in [true, false] {
        let mut as_built = 0;
        for seed in 0..20 {
            let row = RowOfReads::run(seed, 12, at_once, Variants::correct());
            assert_eq!(row.served(), (12, 0), "seed {seed}: {:?}", row.did);
            let one_event = row.confirmed.iter().all(|&at| at == row.began);
            assert_eq!(one_event, at_once, "seed {seed}: {:?}", row.confirmed);
            let last = |did: &(Instant, Did)| did.1 == Did::Served { lease: !at_once };
            let last = row.did.iter().rposition(last).expect("a read of that kind");
            let ticks = row.did[..last].iter().filter(|did| did.1 == Did::Tick);
            let ticks = ticks.count();
            assert!(ticks >= 3, "seed {seed}: {ticks} ticks within the row");
            let buggy = RowOfReads::run(seed, 12, at_once, Variant::ReadsBeforeADueTick.into());
            let (served, owing) = buggy.served();
            assert_eq!(served, 12, "seed {seed}: served as built");
            as_built += usize::from(owing > 0);
        }
        println!("at once {at_once}: a read went before a due tick as built on {as_built} seeds");
        let wanted = if at_once { 20 } else { 1 };
        assert!(as_built >= wanted, "as built on {as_built} of 20 seeds");
    }
}

/// A tick between two reads that one event has confirmed ends the office. The followers answer
/// every heartbeat, but their answers wait behind the row, and this row is longer than two
/// windows of check quorum: sixty reads of 4 ms each. The leader here is the one that does not
/// count the answers that wait (`WaitingAnswersDoNotCount`), since the correct one keeps its office
/// through such a row. The reads whose turn comes after that tick
/// are given up: the server answers them as it does those that its core still holds when an office
/// ends, and serves none. The server as built steps no tick within the row, so it serves them all.
// D-279: a read is checked again when its turn comes.
#[test]
fn a_server_gives_up_the_reads_whose_turn_comes_after_its_office_ended() {
    for seed in 0..20 {
        let row = RowOfReads::run(seed, 60, true, Variant::WaitingAnswersDoNotCount.into());
        let ended = row.did.iter().position(|did| did.1 == Did::Deposed);
        let ended = ended.expect("check quorum ends the office");
        let served = |did: &&(Instant, Did)| matches!(did.1, Did::Served { .. });
        let before = row.did[..ended].iter().filter(served).count();
        let after = row.did[ended..].iter().filter(served).count();
        assert!(before > 0, "seed {seed}: the row begins in its office");
        assert_eq!(after, 0, "seed {seed}: served after its office ended");
        assert_eq!(row.served(), (before, 0), "seed {seed}: {:?}", row.did);
        let dropped = Reply::NotLeader { leader: None };
        let dropped = row.replies.iter().filter(|&reply| *reply == dropped);
        assert_eq!(dropped.count(), 60 - before, "seed {seed}: the rest");
        assert_eq!(row.replies.len(), 60, "seed {seed}: each is answered");
        let as_built = Variants::from(Variant::ReadsBeforeADueTick);
        let as_built = as_built.with(Variant::WaitingAnswersDoNotCount);
        let buggy = RowOfReads::run(seed, 60, true, as_built);
        assert_eq!(buggy.served().0, 60, "seed {seed}: served as built");
    }
}

/// The same row does not end the office of a leader that counts the answers that wait: before each
/// tick that would end it one answer of a follower is taken from behind the row. All sixty reads
/// are served, whether one event has confirmed them or each came by itself, and no tick that is
/// due waits for more than one of them.
// D-279: the answers that wait count before an office ends.
#[test]
fn a_leader_keeps_its_office_through_a_long_row_of_reads() {
    for at_once in [true, false] {
        for seed in 0..20 {
            let row = RowOfReads::run(seed, 60, at_once, Variants::correct());
            let ended = row.did.iter().any(|did| did.1 == Did::Deposed);
            assert!(
                !ended,
                "seed {seed}, at once {at_once}: the row ends the office"
            );
            assert_eq!(row.served(), (60, 0), "seed {seed}, at once {at_once}");
            let value = |reply: &&Reply| !matches!(reply, Reply::NotLeader { .. });
            assert_eq!(row.replies.iter().filter(value).count(), 60, "seed {seed}");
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
                    votes_again: None,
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
                    asker: None,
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
                    votes_again: None,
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
                    votes_again: None,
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

/// The server whose office the trace has last.
fn last_leader(sim: &Sim) -> u64 {
    let leads = |r: &TraceRecord| match r.event {
        TraceEvent::RaftLeader { server, .. } => Some(server),
        _ => None,
    };
    sim.trace().iter().rev().find_map(leads).expect("a leader")
}

/// Where a store votes again (D-315), the one-group server keeps the word that gave it the vote: over a start, and over an
/// install into that store with a start behind it. Each time the leader goes in the same moment, and of the three servers
/// only the other follower is left beside it. So the vote that elects the next leader comes from the store's own disk.
// D-315: a store that was built after a loss votes again.
#[test]
fn a_rebuilt_store_of_a_one_group_server_votes_after_a_start_and_after_an_install() {
    let mut sim = Sim::new(SimConfig::new(5));
    let servers: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let node_of = |id: u64| servers[usize::try_from(id - 1).unwrap()];
    // Short logs, so that the leader feeds a follower that fell behind a snapshot.
    let config = |id| {
        let mut config = node_config(id, &[1, 2, 3]);
        config.raft.snapshot_threshold = 16;
        config.raft.names_stores = true;
        config.raft.rebuilt_stores_vote = true;
        config
    };
    for id in 1..=3 {
        spawn_server(&sim, node_of(id), config(id));
    }
    sim.run_for(Duration::from_millis(500));
    let mut leader = last_leader(&sim);
    let victim = (1..=3).find(|&id| id != leader).expect("a follower");
    let told = |sim: &Sim| {
        let gives = |r: &&TraceRecord| matches!(r.event, TraceEvent::RaftVotesAgain { server, restored: false, .. } if server == victim);
        sim.trace().iter().filter(gives).count()
    };
    puts(&mut sim, client, leader, 0, 40);
    sim.crash(node_of(victim));
    sim.restart(node_of(victim));
    on_node(&mut sim, node_of(victim), |env| {
        Box::pin(async move {
            let lost = mark_store_lost(&env, Path::new(DIR), "its disk lost writes");
            lost.await.unwrap();
        })
    });
    spawn_server(&sim, node_of(victim), config(victim));
    sim.run_for(Duration::from_secs(1));
    assert_eq!(told(&sim), 1, "the rebuilt store is told");
    for (after, installs_first) in [("a start", false), ("an install and a start", true)] {
        // The store votes, so it can lead as well. It starts until another one does.
        for _ in 0..10 {
            if leader == victim {
                sim.crash(node_of(victim));
                sim.restart(node_of(victim));
                spawn_server(&sim, node_of(victim), config(victim));
                sim.run_for(Duration::from_secs(1));
                leader = last_leader(&sim);
            }
        }
        assert_ne!(leader, victim, "another server leads");
        if installs_first {
            // Behind the partition the store falls so far back that it is sent a snapshot.
            let rest = (1..=3).filter(|&id| id != victim).map(node_of);
            let rest: Vec<NodeId> = rest.chain([client]).collect();
            sim.partition(&[node_of(victim)], &rest);
            puts(&mut sim, client, leader, 40, 80);
            sim.heal();
            let from = sim.trace().len();
            sim.run_for(Duration::from_secs(1));
            let installs = |r: &TraceRecord| {
                matches!(r.event,
                    TraceEvent::RaftSnapshot { server, taken: false, .. } if server == victim)
            };
            assert!(sim.trace()[from..].iter().any(installs), "no install came");
        }
        // The leader goes, and the store starts again without having heard anybody.
        let gone = leader;
        sim.crash(node_of(gone));
        sim.crash(node_of(victim));
        sim.restart(node_of(victim));
        let from = sim.trace().len();
        spawn_server(&sim, node_of(victim), config(victim));
        sim.run_for(Duration::from_secs(2));
        leader = last_leader(&sim);
        let reads = |r: &TraceRecord| matches!(r.event, TraceEvent::RaftVotesAgain { server, restored: true, .. } if server == victim);
        assert!(
            sim.trace()[from..].iter().any(reads),
            "the start does not say the word after {after}"
        );
        assert_ne!(
            leader, gone,
            "nobody is elected after {after}: the store has no vote"
        );
        assert_eq!(told(&sim), 1, "the store was told anew after {after}");
        sim.restart(node_of(gone));
        spawn_server(&sim, node_of(gone), config(gone));
        sim.run_for(Duration::from_secs(1));
        leader = last_leader(&sim);
    }
    puts(&mut sim, client, leader, 120, 8);
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|r| r.event).collect();
    invariants::all(&events).unwrap();
    invariants::commit_majority(&events, 3).unwrap();
    invariants::no_vote_after_a_loss(&events).unwrap();
    invariants::votes_again_behind_a_fence(&events).unwrap();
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
                    votes_again: None,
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

/// A crash can come between the word on the disk and its line in the trace. Then the store votes after its next start, and
/// nothing in the trace has told it that it may, unless the start says the word that it read.
// D-316
#[test]
fn a_start_says_the_word_that_a_crash_cut_from_the_trace() {
    struct Ran {
        victim: u64,
        trace: Vec<TraceRecord>,
        /// The first record after the crash.
        after: usize,
    }
    // The rebuilt server crashes at `at` and starts again, and the leader goes for good. The disk takes its time, or the
    // word would be on it and in the trace at one instant.
    let run = |seed: u64, at: Option<Instant>| {
        let mut slow = SimConfig::new(seed);
        slow.fs.latency_min = Duration::from_micros(100);
        slow.fs.latency_max = Duration::from_millis(2);
        let mut sim = Sim::new(slow);
        let servers: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
        let node_of = |id: u64| servers[usize::try_from(id - 1).unwrap()];
        let config = |id| {
            let mut config = node_config(id, &[1, 2, 3]);
            config.raft.names_stores = true;
            config.raft.rebuilt_stores_vote = true;
            config
        };
        for id in 1..=3 {
            spawn_server(&sim, node_of(id), config(id));
        }
        sim.run_for(Duration::from_millis(500));
        let leader = last_leader(&sim);
        let victim = (1..=3).find(|&id| id != leader).expect("a follower");
        sim.crash(node_of(victim));
        sim.restart(node_of(victim));
        on_node(&mut sim, node_of(victim), |env| {
            Box::pin(async move {
                let lost = mark_store_lost(&env, Path::new(DIR), "its disk lost writes");
                lost.await.unwrap();
            })
        });
        spawn_server(&sim, node_of(victim), config(victim));
        let left = at.map(|at| at.duration_since(sim.now()));
        sim.run_for(left.unwrap_or(Duration::from_secs(2)));
        let after = sim.trace().len();
        if at.is_some() {
            sim.crash(node_of(leader));
            sim.crash(node_of(victim));
            sim.restart(node_of(victim));
            spawn_server(&sim, node_of(victim), config(victim));
            sim.run_for(Duration::from_secs(2));
        }
        let trace = sim.trace();
        Ran {
            victim,
            trace,
            after,
        }
    };
    let says = |ran: &Ran, read: bool| {
        let word = |r: &&TraceRecord| matches!(r.event, TraceEvent::RaftVotesAgain { server, restored, .. } if server == ran.victim && restored == read);
        ran.trace.iter().find(word).cloned()
    };
    // The leader is gone, so whoever is elected has the vote of the rebuilt store. It has it by a word that is not in the
    // trace. A crash keeps what was written and not yet synced, or loses it, and does the same at each instant of a seed.
    let led = |r: &TraceRecord| matches!(r.event, TraceEvent::RaftLeader { .. });
    let found = (5..25).find_map(|seed| {
        let whole = run(seed, None);
        let said = says(&whole, false)?.at;
        let mut earlier = (1..=20).map(|n| run(seed, Some(said - Duration::from_micros(100) * n)));
        let cut = earlier
            .find(|ran| says(ran, false).is_none() && ran.trace[ran.after..].iter().any(led))?;
        println!("seed {seed}: a crash cut the word that a leader said at {said:?}");
        Some((whole, cut))
    });
    let (whole, cut) = found.expect("no crash came between the word on the disk and its line");
    let events: Vec<TraceEvent> = cut.trace.iter().map(|r| r.event.clone()).collect();
    invariants::no_vote_after_a_loss(&events).unwrap();
    invariants::votes_again_behind_a_fence(&events).unwrap();
    invariants::settled_once(&events).unwrap();
    // The index is the one that the leader's word would have named.
    let index = |record: Option<TraceRecord>| match record.map(|record| record.event) {
        Some(TraceEvent::RaftVotesAgain { last_index, .. }) => Some(last_index),
        _ => None,
    };
    assert_eq!(index(says(&cut, true)), index(says(&whole, false)));
}

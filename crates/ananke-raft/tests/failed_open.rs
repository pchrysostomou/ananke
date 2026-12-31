//! A start that meets an error of the disk ends with it, and says nothing of the store: the next start
//! has all that was acknowledged (D-304, ananke#467). Only damage that the store or its engine
//! recognises is lost state.
//!
//! The simulated disk refuses one operation of a start, each in turn, whatever it is
//! ([`SimFs::refuse_after`](ananke_env::sim::SimFs::refuse_after)). `FailedOpenIsLoss` is the server as
//! it was: it takes the same error for the loss of the store, and gives it up for good.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv};
use ananke_env::{
    Clock, Either, Environment, File, FileSystem, Network, NodeId, OpenOptions, Socket, TraceEvent,
    race,
};
use ananke_raft::apply::{Command, Outcome, apply_command, user_key};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{Persist, Variant, Variants};
use ananke_raft::node::{SINGLE_GROUP, Start, StartOrder, start_store};
use ananke_raft::store::{
    KeyPrefix, LostState, Marker, PURPOSE_CONFIG, PURPOSE_LOG, PURPOSE_SNAPSHOT, RaftStore,
    mark_store, mark_store_lost, marker, marker_path,
};
use ananke_raft::types::{Entry, Payload, ServerId};
use ananke_raft::{NodeConfig, RaftConfig, run};
use ananke_storage::{EngineConfig, manifest};
use bytes::Bytes;
use support::on_node;

const DIR: &str = "/server";
/// Entries of the store, and how many of them it has applied.
const ENTRIES: u64 = 90;
const APPLIED: u64 = 80;
/// The kinds that the errors of the disk have in turn. A disk that gives `InvalidData` is there because
/// damage has that kind too: a start that goes by the kind takes this error for damage.
const KINDS: [io::ErrorKind; 3] = [
    io::ErrorKind::Other,
    io::ErrorKind::PermissionDenied,
    io::ErrorKind::InvalidData,
];

fn config() -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from(DIR));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.allow_head_gap = false;
    config.allow_manifest_fallback = false;
    config.refuse_log_damage = true;
    config.quiesce_on_loss = true;
    config
}

async fn start(env: &SimEnv, variants: Variants) -> Start<SimEnv> {
    let prefix = KeyPrefix::group(SINGLE_GROUP);
    let order = StartOrder::Correct;
    start_store(env, 1, &config(), variants, &prefix, order).await
}

/// The value of `k{n}`.
fn value(n: u64) -> Bytes {
    Bytes::from(vec![b'a' + (n % 26) as u8; 120])
}

/// All that the server has acknowledged by its store.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Held {
    term: u64,
    vote: Option<ServerId>,
    applied: u64,
    log: Vec<Entry>,
    values: Vec<Option<Bytes>>,
}

async fn held(store: &RaftStore<SimEnv>, log: Vec<Entry>) -> Held {
    let mut values = Vec::new();
    for index in 1..=APPLIED {
        let key = user_key(format!("k{index}").as_bytes());
        values.push(store.engine().get(&key).await.unwrap());
    }
    Held {
        term: store.term(),
        vote: store.vote(),
        applied: store.applied(),
        log,
        values,
    }
}

/// A server's store with tables, a log of several segments and a marker.
async fn build(env: &SimEnv) -> Held {
    let Start::Opened { store, .. } = start(env, Variants::correct()).await else {
        panic!("the first start opens");
    };
    mark_store(env, Path::new(DIR), None).await.unwrap();
    let mut log = Vec::new();
    for index in 1..=ENTRIES {
        let command = Command::Put {
            key: Bytes::from(format!("k{index}")),
            value: value(index),
        };
        let entry = Entry {
            term: 3,
            index,
            payload: Payload::Command(command.encode()),
        };
        log.push(entry.clone());
        let persist = Persist {
            term: 3,
            vote: Some(ServerId(2)),
            truncate_from: None,
            append: vec![entry],
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        store.persist(&persist).await.unwrap();
        if index <= APPLIED {
            let applied = apply_command(&store, index, Some(&command)).await;
            applied.unwrap();
        }
    }
    held(&store, log).await
}

/// A machine with a store, whose process has ended.
fn machine(seed: u64) -> (Sim, NodeId, Held) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    let held = on_node(&mut sim, node, |env| {
        Box::pin(async move { build(&env).await })
    });
    sim.kill(node);
    sim.restart(node);
    (sim, node, held)
}

/// How one start ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ended {
    Opened(Held),
    Refused(String),
    Failed(String),
}

/// One start as a server makes it: a refusal marks the store lost before anything else. With `refuse` the
/// disk refuses the operation behind so many others. Says what that was, how the start ended, and what
/// the marker says then.
fn one_start(
    sim: &mut Sim,
    node: NodeId,
    variants: Variants,
    refuse: Option<(u64, io::ErrorKind)>,
) -> (Option<String>, Ended, Marker) {
    on_node(sim, node, move |env| {
        Box::pin(async move {
            if let Some((skip, kind)) = refuse {
                env.fs().refuse_after(skip, kind);
            }
            let started = start(&env, variants).await;
            let refused = env.fs().refused();
            let ended = match started {
                Start::Opened {
                    store, recovered, ..
                } => Ended::Opened(held(&store, recovered.log).await),
                Start::Refused(error) => {
                    let reason = error.to_string();
                    mark_store_lost(&env, Path::new(DIR), &reason)
                        .await
                        .unwrap();
                    Ended::Refused(reason)
                }
                Start::Failed(error) => Ended::Failed(error.to_string()),
            };
            let says = marker(&env, Path::new(DIR)).await.unwrap();
            (refused, ended, says)
        })
    })
}

/// What the trace says, from the record `from` on, of an engine that was put to rest.
fn put_to_rest(sim: &Sim, from: usize) -> Vec<&'static str> {
    let trace = sim.trace_from(from);
    let of = |event: &TraceEvent| match event {
        TraceEvent::EngineQuiesced { reason, .. } => Some(*reason),
        _ => None,
    };
    trace
        .iter()
        .filter_map(|record| of(&record.event))
        .collect()
}

/// Each operation of a start, refused once. The right server ends with the disk's error, its marker still
/// says that the store is whole, and the next start has everything, also where the machine lost power
/// in between. An engine that was open by then does no more work. The server as it was gives up the
/// whole store.
#[test]
fn an_error_of_the_disk_at_a_start_costs_the_start_and_not_the_store() {
    let mut refused = BTreeSet::new();
    let mut given_up: BTreeMap<String, String> = BTreeMap::new();
    let mut failed_as_it_was = BTreeSet::new();
    let mut open_engines = 0;
    let mut skip = 0;
    loop {
        let refuse = Some((skip, KINDS[skip as usize % KINDS.len()]));
        let (mut sim, node, whole) = machine(30_400);
        let begin = sim.trace_len();
        let (what, ended, says) = one_start(&mut sim, node, Variants::correct(), refuse);
        let Some(what) = what else {
            assert_eq!(ended, Ended::Opened(whole), "a start without a refusal");
            break;
        };
        let Ended::Failed(reason) = &ended else {
            panic!("operation {skip}, the {what}: {ended:?}");
        };
        assert!(reason.contains("the disk refused the"), "{what}: {reason}");
        assert_eq!(says, Marker::Whole(None), "operation {skip}, the {what}");
        let rests = put_to_rest(&sim, begin);
        if reason.starts_with("opening the store: ") {
            assert_eq!(rests, ["the store did not open"], "{skip}, the {what}");
            open_engines += 1;
        } else {
            assert!(rests.is_empty(), "{skip}, the {what}: {rests:?}");
        }
        if skip % 2 == 0 {
            sim.kill(node);
        } else {
            sim.crash(node);
        }
        sim.restart(node);
        let (_, next, _) = one_start(&mut sim, node, Variants::correct(), None);
        assert_eq!(next, Ended::Opened(whole), "after the {what}");

        // The server as it was, at the same operation of the same store.
        let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
        let (mut sim, node, whole) = machine(30_400);
        let (same, ended, _) = one_start(&mut sim, node, as_it_was, refuse);
        assert_eq!(same.as_ref(), Some(&what), "the same operation");
        sim.kill(node);
        sim.restart(node);
        let (_, next, says) = one_start(&mut sim, node, as_it_was, None);
        match ended {
            Ended::Refused(reason) => {
                assert!(matches!(&next, Ended::Refused(_)), "{what}: {next:?}");
                assert!(matches!(says, Marker::Lost(_)), "{what}: {says:?}");
                given_up.insert(what.clone(), reason);
            }
            Ended::Failed(_) => {
                assert_eq!(next, Ended::Opened(whole), "after the {what}");
                failed_as_it_was.insert(what.clone());
            }
            Ended::Opened(_) => panic!("the start as it was went on after the {what}"),
        }
        refused.insert(what);
        skip += 1;
    }
    println!("{skip} operations of a start, each refused once, {open_engines} with an open engine");
    assert!(open_engines > 0, "the store reads its keys from tables");
    for (what, reason) in &given_up {
        println!("gave up its store as it was: the {what}: {reason}");
    }
    println!("ended as it was: {failed_as_it_was:?}");
    let some = |ending: &str| refused.iter().filter(|what| what.ends_with(ending)).count();
    for file in ["RAFT-FORMAT", "RAFT-STORE", "CURRENT"] {
        assert!(some(file) >= 2, "{file} is opened and read: {refused:?}");
        assert!(refused.contains(&format!("read of {DIR}/{file}")));
    }
    assert!(some(".sst") >= 6, "two tables at least: {refused:?}");
    assert!(
        some(".wal") >= 4,
        "the log and its new segment: {refused:?}"
    );
    assert!(given_up.keys().any(|what| what.ends_with(".sst")));
    assert!(given_up.keys().any(|what| what.ends_with(".wal")));
    assert!(given_up.contains_key(&format!("read of {DIR}/CURRENT")));
    assert!(given_up.contains_key(&format!("read of {DIR}/RAFT-STORE")));
}

/// What is done to a store by hand, so that it is damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Harm {
    /// A byte in the middle of the file is another one.
    Flipped,
    /// The file is not there.
    Gone,
}

/// Damage of each kind that the store and its engine know is lost state, as before.
#[test]
fn a_store_that_is_damaged_is_still_refused() {
    let numbered = |ending: &'static str| {
        move |names: &[PathBuf]| {
            let mut found: Vec<PathBuf> = names.to_vec();
            found.retain(|name| name.extension().is_some_and(|have| have == ending));
            found.sort();
            found.into_iter().next().expect("one at least")
        }
    };
    // Not the first segment, whose damage is a hole at the log's head.
    let second_log = |names: &[PathBuf]| {
        let mut logs: Vec<PathBuf> = names.to_vec();
        logs.retain(|name| name.extension().is_some_and(|have| have == "wal"));
        logs.sort();
        logs.into_iter().nth(1).expect("two at least")
    };
    type Picks = Box<dyn Fn(&[PathBuf]) -> PathBuf + Send>;
    let in_force = |names: &[PathBuf]| {
        let number = names.iter().filter_map(|n| manifest::manifest_of(n)).max();
        let path = manifest::manifest_path(Path::new(""), number.expect("a manifest"));
        PathBuf::from(path.file_name().expect("a name"))
    };
    let cases: Vec<(&str, Harm, Picks)> = vec![
        ("CURRENT", Harm::Flipped, Box::new(|_| "CURRENT".into())),
        ("CURRENT", Harm::Gone, Box::new(|_| "CURRENT".into())),
        ("manifest", Harm::Flipped, Box::new(in_force)),
        ("manifest", Harm::Gone, Box::new(in_force)),
        ("table", Harm::Flipped, Box::new(numbered("sst"))),
        ("table", Harm::Gone, Box::new(numbered("sst"))),
        ("log", Harm::Flipped, Box::new(numbered("wal"))),
        ("log", Harm::Gone, Box::new(numbered("wal"))),
        ("second log", Harm::Flipped, Box::new(second_log)),
        ("marker", Harm::Flipped, Box::new(|_| "RAFT-STORE".into())),
    ];
    let mut reasons = Vec::new();
    for (what, harm, picks) in cases {
        let (mut sim, node, _) = machine(30_401);
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
                let path = Path::new(DIR).join(picks(&names));
                if harm == Harm::Gone {
                    env.fs().remove_file(&path).await.unwrap();
                    return;
                }
                let options = OpenOptions::new().read(true).write(true);
                let file = env.fs().open(&path, options).await.unwrap();
                let middle = file.size().await.unwrap() / 2;
                let byte = file.read_at(middle, 1).await.unwrap()[0];
                let other = Bytes::from(vec![byte ^ 1]);
                file.write_at(middle, other).await.unwrap();
                file.sync().await.unwrap();
            })
        });
        for time in ["at once", "at the next start"] {
            let (_, ended, says) = one_start(&mut sim, node, Variants::correct(), None);
            println!("{what}, {harm:?}, {time}: {ended:?}");
            assert!(
                matches!(ended, Ended::Refused(_)),
                "{what} {harm:?}, {time}"
            );
            assert!(matches!(says, Marker::Lost(_)), "{what} {harm:?}, {time}");
            if let Ended::Refused(reason) = ended {
                reasons.push(reason);
            }
            sim.kill(node);
            sim.restart(node);
        }
    }
    // Each kind of damage that the engine tells has come: a manifest, a table, the log's head and the log
    // behind it.
    for says in [
        "which CURRENT names, cannot be read",
        "dropped tables",
        "the log's head is missing",
        "the log is damaged",
    ] {
        let told = reasons.iter().any(|reason: &String| reason.contains(says));
        assert!(told, "{says}: {reasons:?}");
    }
}

/// A value of the store that is not one is damage that the store itself recognises, also where only the
/// payload in it is none: an entry's, and those of the two records of a configuration.
#[test]
fn a_value_that_is_none_is_lost_state() {
    let prefix = KeyPrefix::group(SINGLE_GROUP);
    let seventh = prefix.key(PURPOSE_LOG, &7u64.to_be_bytes());
    let (seven, term) = (7u64.to_le_bytes(), 3u64.to_le_bytes());
    let no_payload = b"\xffnone";
    let entry = [&term[..], no_payload].concat();
    let config = [&seven[..], no_payload].concat();
    // Not taken, of take 0, and without a directory.
    let snapshot = [&seven[..], &term, &[0u8; 13], no_payload].concat();
    for (says, key, none) in [
        ("log value", seventh.clone(), b"none".to_vec()),
        ("payload malformed", seventh, entry),
        (
            "payload malformed",
            prefix.key(PURPOSE_CONFIG, b"config"),
            config,
        ),
        (
            "payload malformed",
            prefix.key(PURPOSE_SNAPSHOT, b"snapshot"),
            snapshot,
        ),
    ] {
        let what = format!("{none:?} under {key:?}");
        let (mut sim, node, _) = machine(30_402);
        on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let Start::Opened { store, .. } = start(&env, Variants::correct()).await else {
                    panic!("opens");
                };
                store.engine().put(key, Bytes::from(none)).await.unwrap();
            })
        });
        sim.kill(node);
        sim.restart(node);
        let (_, ended, mark) = one_start(&mut sim, node, Variants::correct(), None);
        let Ended::Refused(reason) = &ended else {
            panic!("{what}: {ended:?}");
        };
        assert!(reason.contains(says), "{what}: {reason}");
        assert!(matches!(mark, Marker::Lost(_)), "{what}: {mark:?}");
    }
}

/// The mark by which somebody gives a store up that does not open: what `mark_store_lost` is for beside
/// the server's own use. It needs nothing of the store but its directory.
#[test]
fn a_store_that_never_opens_can_be_given_up_by_hand() {
    let (mut sim, node, _) = machine(30_403);
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            mark_store_lost(&env, Path::new(DIR), "its disk cannot be read")
                .await
                .unwrap();
            assert_eq!(marker_path(Path::new(DIR)), Path::new("/server/RAFT-STORE"));
            let Start::Refused(error) = start(&env, Variants::correct()).await else {
                panic!("a store that was given up is refused");
            };
            let lost = LostState::from_io(&error).expect("lost state");
            assert_eq!(lost.lost_mark.as_deref(), Some("its disk cannot be read"));
        })
    });
}

fn addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(n).expect("small")], 7000))
}

/// Starts server `id` of `servers` on the store in [`DIR`], as a program does.
fn serve(sim: &Sim, node: NodeId, id: u64, servers: &[u64], variants: Variants) {
    let config = NodeConfig {
        id: ServerId(id),
        listen: addr(id),
        servers: servers.iter().map(|&s| (ServerId(s), addr(s))).collect(),
        initial_voters: servers.iter().map(|&s| ServerId(s)).collect(),
        raft: RaftConfig {
            variants,
            ..RaftConfig::default()
        },
        lease_reads: true,
        engine: config(),
        inbox_capacity: 64,
    };
    let env = sim.env(node);
    env.clone().spawn("raft", async move {
        let error = run(env, config).await.expect_err("its socket stays open");
        println!("server {id} ended: {error}");
    });
}

/// How the start of a server ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Began {
    /// It serves its store.
    Serves,
    /// It refuses its store and waits for another one.
    Refuses(String),
    /// It ended with an error.
    Ends(String),
}

/// Runs on until the server on `node`, which was started when the trace was `from` long, says how its
/// start ended.
fn began(sim: &mut Sim, node: NodeId, from: usize) -> Began {
    let mut from = from;
    for _ in 0..10_000_000 {
        for record in sim.trace_from(from) {
            from += 1;
            if record.node != Some(node) {
                continue;
            }
            match record.event {
                TraceEvent::RaftRecovered { .. } => return Began::Serves,
                TraceEvent::RaftRefused { reason, .. } => return Began::Refuses(reason),
                TraceEvent::RaftServerFailed { reason, .. } => return Began::Ends(reason),
                _ => {}
            }
        }
        sim.run_steps(1);
    }
    panic!("the start does not end");
}

/// Ends the process on `node`, with a loss of `power` or without.
fn end(sim: &mut Sim, node: NodeId, power: bool) {
    if power {
        sim.crash(node);
    } else {
        sim.kill(node);
    }
    sim.restart(node);
}

/// What the servers answer to `commands`, each by its place. A client asks all of `servers` for one
/// command after the other, again every 50 ms until one of them has done it, for `most` at most.
fn answers(
    sim: &mut Sim,
    clients: NodeId,
    servers: &'static [u64],
    commands: Vec<Command>,
    most: Duration,
) -> BTreeMap<u64, Outcome> {
    let answers: Arc<Mutex<BTreeMap<u64, Outcome>>> = Arc::default();
    let (env, taken, all) = (sim.env(clients), answers.clone(), commands.len());
    env.clone().spawn("client", async move {
        let sock = env.net().bind(addr(9)).await.unwrap();
        for (seq, command) in (0..).zip(commands) {
            let request = Request {
                client: 9,
                seq,
                command,
            };
            'asked: loop {
                for &server in servers {
                    sock.send(addr(server), request.encode()).await.unwrap();
                }
                let again = env.clock().now() + Duration::from_millis(50);
                loop {
                    let recv = std::pin::pin!(sock.recv());
                    let timer = std::pin::pin!(env.clock().sleep_until(again));
                    let Either::Left(got) = race(&env, recv, timer).await else {
                        break;
                    };
                    let response = Response::decode(got.unwrap().1).unwrap();
                    if response.seq != seq {
                        continue;
                    }
                    if let Reply::Outcome(outcome) = response.reply {
                        taken.lock().unwrap().insert(seq, outcome);
                        break 'asked;
                    }
                }
            }
        }
    });
    let until = sim.now() + most;
    while answers.lock().unwrap().len() < all && sim.now() < until {
        sim.run_for(Duration::from_millis(10));
    }
    sim.crash(clients);
    sim.restart(clients);
    let answers = answers.lock().unwrap();
    answers.clone()
}

/// Writes of `k{n}` for each `n`. Says how many are acknowledged.
fn put(
    sim: &mut Sim,
    clients: NodeId,
    servers: &'static [u64],
    all: impl Iterator<Item = u64> + Clone,
    most: Duration,
) -> usize {
    let puts = all.map(|n| Command::Put {
        key: Bytes::from(format!("k{n}")),
        value: value(n),
    });
    let done = answers(sim, clients, servers, puts.collect(), most);
    assert!(done.values().all(|outcome| *outcome == Outcome::Done));
    done.len()
}

/// Reads of `k{n}` for each `n`. Says how many come back with their value.
fn get(
    sim: &mut Sim,
    clients: NodeId,
    servers: &'static [u64],
    all: impl Iterator<Item = u64> + Clone,
    most: Duration,
) -> usize {
    let gets = all.clone().map(|n| Command::Get {
        key: Bytes::from(format!("k{n}")),
    });
    let read = answers(sim, clients, servers, gets.collect(), most);
    let there = |(place, n): &(u64, u64)| read.get(place) == Some(&Outcome::Value(Some(value(*n))));
    (0..).zip(all).filter(there).count()
}

/// What the marker says on the disk of `node`, whatever the machine's memory holds.
fn says(sim: &Sim, node: NodeId) -> Marker {
    let bytes = sim.durable_contents(node, &marker_path(Path::new(DIR)));
    Marker::of(bytes.as_deref())
}

/// How long a client waits for all its answers, at most.
const MOST: Duration = Duration::from_secs(20);

/// The same where the only server began so: one that refuses its store has no answer to give.
fn time(began: &Began) -> Duration {
    if *began == Began::Serves {
        MOST
    } else {
        MOST / 20
    }
}

/// Whether the start `first` went on though the disk had refused it `what`. The sweep of old checkpoint
/// versions alone does so. It is the last of a start, and where it fails it leaves them for the next
/// sweep (D-043): it lists the directory and reads the store's record of its snapshot. `so_far` has what
/// it was refused before.
fn sweep_only(first: &Began, what: &str, so_far: &mut Vec<String>) -> bool {
    if *first != Began::Serves {
        assert!(so_far.is_empty(), "{first:?}: {so_far:?}, then the {what}");
        return false;
    }
    let sweeps = if so_far.is_empty() {
        what == format!("listing of {DIR}")
    } else {
        what.starts_with("read of") && what.ends_with(".sst")
    };
    assert!(sweeps, "the start went on after the {what}: {so_far:?}");
    so_far.push(what.to_owned());
    true
}

/// The first test here, on a server whole: [`run`] ends with the disk's error, whichever operation of
/// its start that was, and says nothing of the store. The next `run` serves all of it. The server as it
/// was refuses its store then, and at the next start too.
#[test]
fn a_server_whose_start_meets_an_error_of_the_disk_ends_and_serves_at_the_next() {
    let one = |variants: Variants, skip: u64| {
        let (mut sim, node, _) = machine(30_405);
        let clients = sim.add_node();
        let kind = KINDS[skip as usize % KINDS.len()];
        sim.env(node).fs().refuse_after(skip, kind);
        let from = sim.trace_len();
        serve(&sim, node, 1, &[1], variants);
        let first = began(&mut sim, node, from);
        let refused = sim.env(node).fs().refused();
        sim.run_for(Duration::from_millis(100));
        let marker = says(&sim, node);
        end(&mut sim, node, skip % 2 == 1);
        let from = sim.trace_len();
        serve(&sim, node, 1, &[1], variants);
        let next = began(&mut sim, node, from);
        let read = get(&mut sim, clients, &[1], 1..=ENTRIES, time(&next));
        (refused, first, marker, next, read)
    };
    let mut given_up = 0;
    let mut ended_as_it_was = BTreeSet::new();
    let mut swept = Vec::new();
    let mut skip = 0;
    loop {
        let (refused, first, marker, next, read) = one(Variants::correct(), skip);
        assert_eq!((next, read), (Began::Serves, ENTRIES as usize), "{skip}");
        assert_eq!(marker, Marker::Whole(None), "operation {skip}: {refused:?}");
        let Some(what) = refused else {
            assert_eq!(first, Began::Serves, "a start without a refusal");
            break;
        };
        if sweep_only(&first, &what, &mut swept) {
            skip += 1;
            continue;
        }
        let Began::Ends(reason) = &first else {
            panic!("operation {skip}, the {what}: {first:?}");
        };
        assert!(reason.contains("the disk refused the"), "{what}: {reason}");

        let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
        let (same, first, marker, next, read) = one(as_it_was, skip);
        assert_eq!(same.as_ref(), Some(&what), "the same operation");
        if matches!(first, Began::Refuses(_)) {
            assert!(matches!(marker, Marker::Lost(_)), "{what}: {marker:?}");
            assert!(matches!(next, Began::Refuses(_)), "{what}: {next:?}");
            assert_eq!(read, 0, "{what}");
            given_up += 1;
        } else {
            assert_eq!((next, read), (Began::Serves, ENTRIES as usize), "{what}");
            ended_as_it_was.insert(what);
        }
        skip += 1;
    }
    println!("{skip} operations of a server's start, {given_up} of them cost the server as it was");
    println!("its store; the others ended its start: {ended_as_it_was:?}");
    println!("the start goes on without: {swept:?}");
    assert!(!swept.is_empty());
    assert!(given_up >= 40, "{given_up} of {skip}");
}

/// A file that a start reads.
type Means = fn(&Path) -> bool;
const READ: [(&str, Means); 5] = [
    ("the marker", |path| path.ends_with("RAFT-STORE")),
    ("CURRENT", |path| path.ends_with("CURRENT")),
    ("the manifest", |path| {
        let name = path.file_name().expect("a name");
        name.to_string_lossy().starts_with("MANIFEST-")
    }),
    ("a table", |path| path.extension() == Some("sst".as_ref())),
    ("the log", |path| path.extension() == Some("wal".as_ref())),
];

/// Three servers acknowledge writes and stop together. At their start the disk of each refuses one read,
/// each time another file's. Then all three start once more, on disks that refuse nothing.
struct Group {
    /// How many writes were acknowledged, and how many of them a client reads at the end.
    written: usize,
    read: usize,
    /// How the start with the refused read ended on each server, how the next one ended, and what the
    /// marker says then.
    starts: Vec<(&'static str, Began, Began, Marker)>,
}

fn three_servers(seed: u64, variants: Variants) -> Group {
    const ALL: [u64; 3] = [1, 2, 3];
    const WRITES: u64 = 80;
    let mut sim = Sim::new(SimConfig::new(seed));
    let servers = ALL.map(|id| (id, sim.add_node()));
    let clients = sim.add_node();
    for (id, node) in servers {
        serve(&sim, node, id, &ALL, variants);
    }
    let written = put(&mut sim, clients, &ALL, 0..WRITES, MOST);
    for (_, node) in servers {
        end(&mut sim, node, seed % 2 == 1);
    }
    let from = sim.trace_len();
    let mut starts = Vec::new();
    for (id, node) in servers {
        let (file, means) = READ[(seed + id) as usize % READ.len()];
        sim.env(node).fs().refuse_next(Refused::Read, means);
        serve(&sim, node, id, &ALL, variants);
        starts.push(file);
    }
    let first = servers.map(|(_, node)| began(&mut sim, node, from));
    sim.run_for(Duration::from_millis(100));
    for (_, node) in servers {
        assert!(!sim.env(node).fs().refusal_is_due(), "seed {seed}");
        end(&mut sim, node, false);
    }
    let from = sim.trace_len();
    for (id, node) in servers {
        serve(&sim, node, id, &ALL, variants);
    }
    let next = servers.map(|(_, node)| began(&mut sim, node, from));
    let read = get(&mut sim, clients, &ALL, 0..WRITES, MOST);
    let marks = servers.map(|(_, node)| says(&sim, node));
    let starts = starts.into_iter().zip(first).zip(next).zip(marks);
    Group {
        written,
        read,
        starts: starts
            .map(|(((file, first), next), mark)| (file, first, next, mark))
            .collect(),
    }
}

/// What it cost: three servers whose starts meet one refused read each, as after a loss of power of all
/// three or under a limit that is too low. As they were each gives up its store, so nobody has a copy to
/// give, and every write that was acknowledged is gone. The right ones have them all.
#[test]
fn three_servers_that_each_may_not_read_one_file_once_have_all_that_they_acknowledged() {
    for seed in 0..20 {
        let right = three_servers(seed, Variants::correct());
        assert_eq!((right.written, right.read), (80, 80), "seed {seed}");
        for (file, first, next, mark) in right.starts {
            let Began::Ends(reason) = &first else {
                panic!("seed {seed}, {file}: {first:?}");
            };
            assert!(reason.contains("the disk refused the read"), "{reason}");
            assert_eq!(
                (next, mark),
                (Began::Serves, Marker::Whole(None)),
                "seed {seed}"
            );
        }
        let as_it_was = three_servers(seed, Variants::of(&[Variant::FailedOpenIsLoss]));
        println!(
            "seed {seed}, as it was: {} written, {} there at the end; {:?}",
            as_it_was.written, as_it_was.read, as_it_was.starts
        );
        assert_eq!((as_it_was.written, as_it_was.read), (80, 0), "seed {seed}");
        for (file, first, next, mark) in as_it_was.starts {
            assert!(matches!(first, Began::Refuses(_)), "{file}: {first:?}");
            assert!(matches!(next, Began::Refuses(_)), "{file}: {next:?}");
            assert!(matches!(mark, Marker::Lost(_)), "{file}: {mark:?}");
        }
    }
}

/// The first start of all, in an empty directory. Whatever the disk refuses it, the next one begins
/// anew, and a loss of power later on takes nothing. The marker is the last that a first start writes, in
/// place: one that is cut short reads as a lost store's. The server as it was leaves it so.
#[test]
fn a_first_start_that_meets_an_error_of_the_disk_leaves_no_store_that_counts_as_lost() {
    let one = |seed: u64, variants: Variants, skip: u64, power: bool| {
        let mut sim = Sim::new(SimConfig::new(seed));
        let (node, clients) = (sim.add_node(), sim.add_node());
        let kind = KINDS[skip as usize % KINDS.len()];
        sim.env(node).fs().refuse_after(skip, kind);
        let from = sim.trace_len();
        serve(&sim, node, 1, &[1], variants);
        let first = began(&mut sim, node, from);
        let refused = sim.env(node).fs().refused();
        sim.run_for(Duration::from_millis(100));
        end(&mut sim, node, power);
        let from = sim.trace_len();
        serve(&sim, node, 1, &[1], variants);
        let next = began(&mut sim, node, from);
        let written = put(&mut sim, clients, &[1], 0..5, time(&next));
        end(&mut sim, node, true);
        let from = sim.trace_len();
        serve(&sim, node, 1, &[1], variants);
        let last = began(&mut sim, node, from);
        let read = get(&mut sim, clients, &[1], 0..5, time(&last));
        (refused, first, next, written, last, read)
    };
    // A loss of power keeps a drawn part of the names that no sync has covered, so it has ten seeds.
    for (power, seeds) in [(false, 1), (true, 10)] {
        let mut lost_as_it_was = BTreeMap::new();
        let mut operations = 0;
        for seed in 30_406..30_406 + seeds {
            let mut swept = Vec::new();
            let mut skip = 0;
            loop {
                let (refused, first, next, written, last, read) =
                    one(seed, Variants::correct(), skip, power);
                let at =
                    format!("seed {seed}, power {power}, operation {skip}, {refused:?}: {first:?}");
                assert_eq!((next, written), (Began::Serves, 5), "{at}");
                assert_eq!((last, read), (Began::Serves, 5), "{at}");
                let Some(what) = refused else {
                    assert_eq!(first, Began::Serves, "a start without a refusal");
                    break;
                };
                if sweep_only(&first, &what, &mut swept) {
                    skip += 1;
                    continue;
                }
                assert!(matches!(&first, Began::Ends(_)), "{at}");

                let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
                let (same, first, next, written, last, read) = one(seed, as_it_was, skip, power);
                assert_eq!(same.as_ref(), Some(&what), "the same operation");
                if (written, read) != (5, 5) {
                    lost_as_it_was.insert(what, (first, next, written, last, read));
                }
                skip += 1;
            }
            operations = skip;
        }
        println!("power {power}: {operations} operations of a first start; as it was:");
        for (what, course) in &lost_as_it_was {
            println!("  the {what}: {course:?}");
        }
        // Where only the marker is at stake, for the start had ended with the error as it was too.
        let marker =
            |what: &str| lost_as_it_was.contains_key(&format!("{what} of {DIR}/RAFT-STORE"));
        assert!(marker("write"), "power {power}");
        // Where the process alone ends, a sync that was refused costs nothing: the next start reads the
        // marker whole and puts it on the disk again (D-275).
        assert_eq!(marker("sync"), power, "power {power}");
    }
}

/// The mark of a loss is never taken away. An adoption writes the marker over it (D-044), and where the
/// disk refuses that, the directory must not look like one that never was a store (D-041). It says that
/// the store is lost, or that it is whole where the write itself was done.
#[test]
fn a_mark_of_a_loss_outlives_a_write_of_the_marker_that_fails() {
    for power in [false, true] {
        let mut refused = Vec::new();
        for skip in 0.. {
            let (mut sim, node, whole) = machine(30_407);
            let what = on_node(&mut sim, node, move |env| {
                Box::pin(async move {
                    let dir = Path::new(DIR);
                    mark_store_lost(&env, dir, "a hole").await.unwrap();
                    env.fs()
                        .refuse_after(skip, KINDS[skip as usize % KINDS.len()]);
                    let marked = mark_store(&env, dir, None).await;
                    let what = env.fs().refused();
                    assert_eq!(marked.is_err(), what.is_some(), "{what:?}: {marked:?}");
                    what
                })
            });
            let Some(what) = what else { break };
            end(&mut sim, node, power);
            let found = on_node(&mut sim, node, |env| {
                Box::pin(async move { marker(&env, Path::new(DIR)).await.unwrap() })
            });
            println!("power {power}, the {what}: {found:?}");
            assert_ne!(found, Marker::Absent, "power {power}, the {what}");
            let (_, next, _) = one_start(&mut sim, node, Variants::correct(), None);
            match found {
                Marker::Whole(None) => assert_eq!(next, Ended::Opened(whole), "the {what}"),
                _ => assert!(matches!(next, Ended::Refused(_)), "the {what}: {next:?}"),
            }
            refused.push(what);
        }
        for what in ["opening", "write", "sync"] {
            let of_it = format!("{what} of {DIR}/RAFT-STORE");
            assert!(refused.contains(&of_it), "{refused:?}");
        }
    }
}

/// Where the marker of a first start can neither be written nor be taken away again, its store counts as
/// a lost one, and not as a fresh one.
#[test]
fn a_marker_that_can_neither_be_written_nor_removed_is_that_of_a_lost_store() {
    let mut sim = Sim::new(SimConfig::new(30_408));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let Start::Opened { .. } = start(&env, Variants::correct()).await else {
                panic!("the first start opens");
            };
            let its = |path: &Path| path.ends_with("RAFT-STORE");
            env.fs().refuse_next(Refused::Remove, its);
            // Behind the question whether there is one, and its creation.
            env.fs().refuse_after(2, io::ErrorKind::Other);
            mark_store(&env, Path::new(DIR), None).await.unwrap_err();
            let what = env.fs().refused();
            assert_eq!(what.as_deref(), Some("write of /server/RAFT-STORE"));
            assert!(!env.fs().refusal_is_due(), "the removal is refused too");
        })
    });
    for time in ["at once", "at the next start"] {
        end(&mut sim, node, false);
        let (_, ended, says) = one_start(&mut sim, node, Variants::correct(), None);
        assert!(matches!(ended, Ended::Refused(_)), "{time}: {ended:?}");
        assert!(matches!(says, Marker::Lost(_)), "{time}: {says:?}");
    }
}

//! Two takes of a snapshot at one index and term, and a receiver that holds a part of the
//! first when the stream of the second begins (RAFT.md §1, D-NNN).
//!
//! A leader takes its snapshot anew at the same index when nothing was applied since, and
//! its engine may have flushed and compacted meanwhile. Then the two takes hold other
//! files, and one name can stand for two contents: a checkpoint numbers the table of the
//! memtables with the next free number, and a compaction that was waiting at the take
//! gives that number to its own output. The tests put a receiver at every place of the
//! first take that a chunk can end at, feed it the second one, and open what it installs.

mod support;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, FileSystem};
use ananke_raft::apply::{Command, apply_command, user_key};
use ananke_raft::core::{Persist, Variants};
use ananke_raft::format::{Verdict, check_format, record_format};
use ananke_raft::message::Message;
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::snapshot::{Assembler, Feed, Repair, Sender, adopt_staged, take_version};
use ananke_raft::store::{KeyPrefix, RaftStore};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_storage::EngineConfig;
use bytes::Bytes;
use support::on_node;

/// The index that every take is at, and its term.
const AT: (Index, Term) = (40, 2);
/// The leader's term while it streams.
const TERM: Term = 4;
/// The bytes of a chunk: small beside a table, so a receiver can stop inside one.
const CHUNK: usize = 1024;
/// More rounds than any stream here has chunks. One that goes on longer never ends.
const ROUNDS: usize = 400;

fn prefix() -> KeyPrefix {
    KeyPrefix::group(SINGLE_GROUP)
}

fn engine_config(dir: &Path) -> EngineConfig {
    let mut config = EngineConfig::new(dir.to_path_buf());
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.allow_manifest_fallback = false;
    config.allow_head_gap = false;
    config.refuse_log_damage = true;
    config.background_compaction = true;
    config
}

fn persist(term: Term, append: Vec<Entry>, compact_to: Option<Index>) -> Persist {
    Persist {
        term,
        vote: Some(ServerId(1)),
        truncate_from: None,
        append,
        config: None,
        compact_to,
        settled: false,
    }
}

fn entry(term: Term, index: Index, bytes: usize) -> Entry {
    Entry {
        term,
        index,
        payload: Payload::Command(Bytes::from("x".repeat(bytes))),
    }
}

/// A leader whose commit index stands still at [`AT`]: it wrote eight keys over and over up
/// to there, let go of its log, and now only its log grows. Its takes, one behind each
/// append, are all at that index and term.
async fn takes(env: &SimEnv) -> Vec<PathBuf> {
    let dir = Path::new("/leader");
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config(dir), prefix())
        .await
        .unwrap();
    let store = Arc::new(store);
    for index in 1..=AT.0 {
        let append = vec![entry(AT.1, index, 200)];
        store.persist(&persist(AT.1, append, None)).await.unwrap();
        let put = Command::Put {
            key: Bytes::from(format!("k{}", index % 8)),
            value: Bytes::from(format!("v{index}")),
        };
        apply_command(&store, index, Some(&put)).await.unwrap();
    }
    let compact = persist(TERM, Vec::new(), Some(AT.0));
    store.persist(&compact).await.unwrap();
    let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    let mut takes = Vec::new();
    for index in AT.0 + 1..=AT.0 + 60 {
        let append = vec![entry(TERM, index, 300)];
        store.persist(&persist(TERM, append, None)).await.unwrap();
        takes.push(
            take_version(env, &store, dir, AT.0, AT.1, &voters)
                .await
                .unwrap(),
        );
        env.clock().sleep(Duration::from_millis(5)).await;
    }
    takes
}

/// The files of a take, each with its size, in the order of the directory.
async fn files(env: &SimEnv, dir: &Path) -> Vec<(String, u64)> {
    let mut files = Vec::new();
    for name in env.fs().read_dir(dir).await.unwrap() {
        let path = dir.join(&name);
        let file = ananke_env::OpenOptions::new().read(true);
        let file = env.fs().open(&path, file).await.unwrap();
        let size = ananke_env::File::size(&file).await.unwrap();
        files.push((name.to_str().unwrap().to_owned(), size));
    }
    files
}

/// How a stream ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The receiver installed it, and the store it opened holds the state at [`AT`].
    Installed,
    /// The receiver installed it, and the store it opened lacks a key of that state.
    KeysLost,
    /// It was still going after [`ROUNDS`] chunks.
    Never,
}

/// The receiver under test: its directory and its assembler.
struct Receiver {
    dir: PathBuf,
    assembler: Assembler<SimEnv>,
}

/// Sends `sender`'s chunks to the receiver, each answer moving the sender as the
/// `snapshot` task moves it, until `held` chunks were taken or the stream ends.
async fn feed(env: &SimEnv, sender: &mut Sender, to: &mut Receiver, held: usize) -> End {
    for _ in 0..held {
        let Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            file,
            offset,
            total,
            done,
            data,
        } = sender.chunk(env, CHUNK).await.unwrap()
        else {
            unreachable!("a sender's message is a chunk")
        };
        let fed = to
            .assembler
            .on_chunk(
                ServerId(1),
                term,
                last_index,
                last_term,
                file,
                offset,
                total,
                done,
                data,
            )
            .await;
        match fed {
            Ok(Feed::Ack { file, offset }) => {
                sender.on_more(&file, offset);
            }
            Ok(Feed::Staged(staged)) => {
                let repair = Repair {
                    term: TERM,
                    vote: None,
                    tail: Vec::new(),
                    quarantined: true,
                    settled: false,
                    incarnation: 7,
                };
                to.assembler.finish(&staged, &repair).await.unwrap();
                return opened(env, &to.dir).await;
            }
            Ok(Feed::Restart) => sender.restart(),
            Err(_) => {
                to.assembler.abandon().await;
                sender.restart();
            }
        }
    }
    End::Never
}

/// Adopts and opens the store that an install left in `dir`, as the server does at its
/// start, and compares its keys with the state at [`AT`].
async fn opened(env: &SimEnv, dir: &Path) -> End {
    assert!(adopt_staged(env, dir).await.unwrap(), "an install to adopt");
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config(dir), prefix())
        .await
        .expect("no check refuses the store");
    assert_eq!(
        store.applied(),
        AT.0,
        "the store says that it is at the snapshot"
    );
    for index in AT.0 - 7..=AT.0 {
        let key = user_key(format!("k{}", index % 8).as_bytes());
        let value = store.engine().get(&key).await.unwrap();
        if value != Some(Bytes::from(format!("v{index}"))) {
            return End::KeysLost;
        }
    }
    End::Installed
}

/// Every pair of takes whose files differ in more than the last table's content, and every
/// number of chunks that a receiver can have taken of the first before the stream of the
/// second begins: how the second stream ends in each case, with what the receiver held.
fn every_case(variants: Variants) -> Vec<(End, String)> {
    let out = Arc::new(Mutex::new(Vec::new()));
    let cases = out.clone();
    let mut sim = Sim::new(SimConfig::new(381));
    let node = sim.add_node();
    on_node(&mut sim, node, move |env| {
        Box::pin(async move {
            let takes = takes(&env).await;
            for (at, pair) in takes.windows(2).enumerate() {
                let (first, second) = (files(&env, &pair[0]).await, files(&env, &pair[1]).await);
                let names = |of: &[(String, u64)]| -> Vec<String> {
                    of.iter().map(|(name, _)| name.clone()).collect()
                };
                if names(&first)
                    .iter()
                    .all(|name| names(&second).contains(name))
                {
                    continue;
                }
                let chunks: usize = first
                    .iter()
                    .map(|(_, size)| usize::try_from(*size).unwrap().div_ceil(CHUNK).max(1))
                    .sum();
                for held in 1..chunks {
                    let dir = PathBuf::from(format!("/follower-{at}-{held}"));
                    env.fs().create_dir_all(&dir).await.unwrap();
                    let Ok(Verdict::Fresh(fresh)) = check_format(&env, &dir).await else {
                        unreachable!("an empty directory is fresh")
                    };
                    record_format(&env, fresh).await.unwrap();
                    let assembler = Assembler::new(env.clone(), &dir, variants, prefix());
                    let mut to = Receiver { dir, assembler };
                    let open = async |dir: &Path| {
                        Sender::open(&env, dir, ServerId(2), AT.0, AT.1, TERM)
                            .await
                            .unwrap()
                    };
                    let mut one = open(&pair[0]).await;
                    assert_eq!(feed(&env, &mut one, &mut to, held).await, End::Never);
                    let mut two = open(&pair[1]).await;
                    let end = feed(&env, &mut two, &mut to, ROUNDS).await;
                    let (file, offset) = one.acknowledged();
                    let held = format!(
                        "take {} {first:?}, held to {file} {offset}, then {second:?}",
                        at + 1
                    );
                    cases.lock().unwrap().push((end, held));
                }
            }
        })
    });
    let cases = out.lock().unwrap().clone();
    let count = |end| cases.iter().filter(|(e, _)| *e == end).count();
    println!(
        "{} cases: {} installed the state, {} lost keys, {} never ended",
        cases.len(),
        count(End::Installed),
        count(End::KeysLost),
        count(End::Never),
    );
    for end in [End::KeysLost, End::Never] {
        if let Some((_, first)) = cases.iter().find(|(e, _)| *e == end) {
            println!("the first {end:?}: {first}");
        }
    }
    cases
}

/// Whatever part of an older take a receiver holds, the stream of a newer take at the same
/// index and term ends, and the store that it leaves holds the whole state.
#[test]
fn a_newer_takes_stream_installs_the_state_whatever_the_receiver_holds_of_an_older_one() {
    let cases = every_case(Variants::correct());
    assert!(!cases.is_empty(), "no compaction ran between two takes");
    for (end, held) in cases {
        assert_eq!(end, End::Installed, "{held}");
    }
}

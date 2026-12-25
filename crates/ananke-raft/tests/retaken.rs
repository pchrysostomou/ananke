//! Two takes of a snapshot at one index and term, and a receiver that holds a part of the
//! first when the stream of the second begins (RAFT.md §1, D-226).
//!
//! A leader takes its snapshot anew at the same index when nothing was applied since, and
//! its engine may have flushed and compacted meanwhile. Then the two takes hold other
//! files, and one name can stand for two contents: a checkpoint numbers the table of the
//! memtables with the next free number, and a compaction that was waiting at the take
//! gives that number to its own output. The tests put a receiver at every place of the
//! first take that a chunk can end at, feed it the second one, and open what it installs.
//!
//! The last tests are about the steps of one stream (D-NNN). A real server streams its snapshot
//! to a peer that the test writes by hand, and the peer's answers come twice, late, or from a
//! follower that has started over.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::real::RealEnv;
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{
    Clock, Either, Environment, File, FileSystem, Network, NodeId, OpenOptions, Socket, TraceEvent,
    race,
};
use ananke_raft::apply::{Command, apply_command, user_key};
use ananke_raft::core::{Persist, Variant, Variants};
use ananke_raft::format::{Verdict, check_format, record_format};
use ananke_raft::message::{Frame, Message, SIZE_LIMIT, SnapshotStatus};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::snapshot::{
    self, Assembler, Feed, Repair, Sender, adopt_staged, parse_version, take_version,
};
use ananke_raft::store::{KeyPrefix, RaftStore, mark_store_lost};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_raft::{NodeConfig, RaftConfig, run};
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

/// A leader's store whose commit index stands still at [`AT`]: it wrote eight keys over
/// and over up to there and let go of its log.
async fn leader(env: &SimEnv, config: EngineConfig) -> Arc<RaftStore<SimEnv>> {
    let (store, _) = RaftStore::open_dir(env.clone(), config, prefix())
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
    store
}

/// A take at [`AT`], whatever the log holds behind it.
async fn take(env: &SimEnv, store: &RaftStore<SimEnv>, dir: &Path) -> PathBuf {
    let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    take_version(env, store, dir, AT.0, AT.1, &voters)
        .await
        .unwrap()
}

/// The takes of a leader whose log grows and whose commit index does not: one behind each
/// append, all at one index and term, while the engine flushes and compacts as it likes.
async fn takes(env: &SimEnv) -> Vec<PathBuf> {
    let dir = Path::new("/leader");
    let store = leader(env, engine_config(dir)).await;
    let mut takes = Vec::new();
    for index in AT.0 + 1..=AT.0 + 60 {
        let append = vec![entry(TERM, index, 300)];
        store.persist(&persist(TERM, append, None)).await.unwrap();
        takes.push(take(env, &store, dir).await);
        env.clock().sleep(Duration::from_millis(5)).await;
    }
    takes
}

/// Two takes with one round of compaction between them, and `more` entries in the
/// memtable at the first.
///
/// A checkpoint gives the table of the memtables the number behind the last table in
/// service, and the compaction that comes next gives that number to its own output. So
/// one name stands for the memtables in the first take, and for everything below them in
/// the second. The engine's flusher lets go of the turnstile between the flush that fills
/// level 0 and the compaction that the flush brings, and a take that gets in there is the
/// first of the two. In the simulator none does: the flusher takes the turnstile again in
/// the same poll. On threads one can. So the compaction runs by hand here.
async fn takes_around_a_compaction(env: &SimEnv, dir: &Path, more: u64) -> [PathBuf; 2] {
    let mut config = engine_config(dir);
    config.background_compaction = false;
    let store = leader(env, config).await;
    let tables = || store.engine().levels()[0].len();
    // The hard state written over and over fills the memtable and leaves one record, so
    // what is below the memtables is small: the state at `AT`, and no log.
    let before = tables();
    let mut vote = 1;
    while tables() < 4 || tables() == before {
        vote = 3 - vote;
        let mut hard = persist(TERM, Vec::new(), None);
        hard.vote = Some(ServerId(vote));
        store.persist(&hard).await.unwrap();
        env.clock().sleep(Duration::from_millis(1)).await;
    }
    for index in AT.0 + 1..=AT.0 + more {
        let append = vec![entry(TERM, index, 300)];
        store.persist(&persist(TERM, append, None)).await.unwrap();
    }
    let first = take(env, &store, dir).await;
    let round = store.engine().compact_once().await.unwrap();
    assert!(round.is_some(), "level 0 was full");
    [first, take(env, &store, dir).await]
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
#[derive(Clone, Debug, PartialEq, Eq)]
enum End {
    /// The receiver installed it, and the store it opened holds the state at [`AT`].
    Installed,
    /// The receiver installed it, and the store it opened lacks these keys of that state.
    KeysLost(Vec<String>),
    /// It was still going after [`ROUNDS`] chunks.
    Never,
}

/// What the receiver made of one chunk.
enum Fed {
    /// It wants this byte of this file next.
    Wants(Bytes, u64),
    /// It asked for the stream from its first byte.
    Over,
    /// It installed the stream.
    Done(End),
}

/// The receiver under test: its directory and its assembler.
struct Receiver {
    dir: PathBuf,
    assembler: Assembler<SimEnv>,
}

impl Receiver {
    /// One that holds nothing yet, in a directory of its own.
    async fn new(env: &SimEnv, dir: String, variants: Variants) -> Self {
        let dir = PathBuf::from(dir);
        env.fs().create_dir_all(&dir).await.unwrap();
        let Ok(Verdict::Fresh(fresh)) = check_format(env, &dir).await else {
            unreachable!("an empty directory is fresh")
        };
        record_format(env, fresh).await.unwrap();
        let assembler = Assembler::new(env.clone(), &dir, variants, prefix());
        Self { dir, assembler }
    }

    /// Feeds it one chunk, as the `snapshot` task does; a stream that is whole and sound
    /// is installed at once.
    async fn take(&mut self, env: &SimEnv, chunk: Message) -> Fed {
        let Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            file,
            offset,
            total,
            done,
            data,
            number: _,
        } = chunk
        else {
            unreachable!("a sender's message is a chunk")
        };
        let fed = self
            .assembler
            .on_chunk(
                ServerId(1),
                term,
                last_index,
                last_term,
                take,
                file,
                offset,
                total,
                done,
                data,
            )
            .await;
        match fed {
            Ok(Feed::Ack { file, offset }) => Fed::Wants(file, offset),
            Ok(Feed::Staged(staged)) => {
                let repair = Repair {
                    term: TERM,
                    vote: None,
                    tail: Vec::new(),
                    quarantined: true,
                    settled: false,
                    incarnation: 7,
                };
                self.assembler.finish(&staged, &repair).await.unwrap();
                Fed::Done(opened(env, &self.dir).await)
            }
            Ok(Feed::Restart) => Fed::Over,
            Err(_) => {
                self.assembler.abandon().await;
                Fed::Over
            }
        }
    }
}

/// A stream of the take in `dir`, as a leader under `variants` opens it.
async fn stream(env: &SimEnv, dir: &Path, variants: Variants) -> Sender {
    let name = dir.file_name().and_then(|name| name.to_str());
    let (_, take) = name.and_then(parse_version).expect("a version's name");
    let says = !variants.contains(Variant::StreamOfNoTake);
    Sender::open(env, dir, ServerId(2), AT.0, AT.1, TERM)
        .await
        .unwrap()
        .of_take(if says { take } else { 0 })
        .numbered()
}

/// Sends `sender`'s chunks to the receiver, each answer moving the sender as the
/// `snapshot` task moves it, until `held` chunks were taken or the stream ends.
async fn feed(env: &SimEnv, sender: &mut Sender, to: &mut Receiver, held: usize) -> End {
    for _ in 0..held {
        let chunk = sender.chunk(env, CHUNK).await.unwrap();
        match to.take(env, chunk).await {
            Fed::Wants(file, offset) => {
                sender.on_more(&file, offset);
            }
            Fed::Over => sender.restart(),
            Fed::Done(end) => return end,
        }
    }
    End::Never
}

/// Every chunk of the checkpoint in `dir`, in order: what the network can still carry of
/// its stream after the leader has ended it.
async fn chunks(env: &SimEnv, dir: &Path, variants: Variants) -> Vec<Message> {
    let mut sender = stream(env, dir, variants).await;
    let mut chunks = Vec::new();
    loop {
        let chunk = sender.chunk(env, CHUNK).await.unwrap();
        let Message::InstallSnapshot {
            file,
            offset,
            done,
            data,
            ..
        } = &chunk
        else {
            unreachable!("a sender's message is a chunk")
        };
        let (behind, last) = (offset + data.len() as u64, *done);
        sender.on_more(&file.clone(), behind);
        chunks.push(chunk);
        if last {
            return chunks;
        }
    }
}

/// Adopts and opens the store that an install left in `dir`, as the server does at its
/// start, and compares its keys with the state at [`AT`].
async fn opened(env: &SimEnv, dir: &Path) -> End {
    assert!(adopt_staged(env, dir).await.unwrap(), "an install to adopt");
    held_in(env, dir).await
}

/// Opens the store in `dir` and compares its keys with the state at [`AT`].
async fn held_in(env: &SimEnv, dir: &Path) -> End {
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config(dir), prefix())
        .await
        .expect("no check refuses the store");
    assert_eq!(
        store.applied(),
        AT.0,
        "the store says that it is at the snapshot"
    );
    let mut lost = Vec::new();
    for index in AT.0 - 7..=AT.0 {
        let name = format!("k{}", index % 8);
        let value = store.engine().get(&user_key(name.as_bytes())).await;
        let value = value.unwrap();
        if value != Some(Bytes::from(format!("v{index}"))) {
            lost.push(format!("{name} is {value:?} and not v{index}"));
        }
    }
    if lost.is_empty() {
        End::Installed
    } else {
        End::KeysLost(lost)
    }
}

/// How each case ended, with what the case was.
type Cases = Vec<(End, String)>;

/// Runs `body` on a node of its own and returns the cases it collected, counted by how
/// they ended.
fn cases<F>(name: &str, body: impl FnOnce(SimEnv, Arc<Mutex<Cases>>) -> F + Send + 'static) -> Cases
where
    F: Future<Output = ()> + Send + 'static,
{
    let out = Arc::new(Mutex::new(Vec::new()));
    let into = out.clone();
    let mut sim = Sim::new(SimConfig::new(381));
    let node = sim.add_node();
    on_node(&mut sim, node, move |env| Box::pin(body(env, into)));
    let cases = out.lock().unwrap().clone();
    let count = |which: fn(&End) -> bool| cases.iter().filter(|(end, _)| which(end)).count();
    println!(
        "{name}: {} cases, {} installed the state, {} lost keys, {} never ended",
        cases.len(),
        count(|end| *end == End::Installed),
        count(|end| matches!(end, End::KeysLost(_))),
        count(|end| *end == End::Never),
    );
    for which in [
        |end: &End| matches!(end, End::KeysLost(_)),
        |end: &End| *end == End::Never,
    ] {
        if let Some((end, first)) = cases.iter().find(|(end, _)| which(end)) {
            println!("{name}: the first {end:?}: {first}");
        }
    }
    cases
}

/// The names of a take's files.
fn names(files: &[(String, u64)]) -> Vec<&str> {
    files.iter().map(|(name, _)| name.as_str()).collect()
}

/// Every take of a leader whose log grows, and the one behind it: every number of chunks
/// that a receiver can hold of the first when the stream of the second begins. `left`
/// keeps the pairs in which a file of the first is not in the second.
fn every_place(variants: Variants, left: bool) -> Cases {
    let name = if left { "a table left" } else { "a table grew" };
    cases(name, move |env, cases| async move {
        let takes = takes(&env).await;
        for (at, pair) in takes.windows(2).enumerate() {
            let (first, second) = (files(&env, &pair[0]).await, files(&env, &pair[1]).await);
            let gone = names(&first).iter().any(|n| !names(&second).contains(n));
            if gone != left {
                continue;
            }
            for held in 1..chunks(&env, &pair[0], variants).await.len() {
                let dir = format!("/follower-{at}-{held}");
                let mut to = Receiver::new(&env, dir, variants).await;
                let mut one = stream(&env, &pair[0], variants).await;
                assert_eq!(feed(&env, &mut one, &mut to, held).await, End::Never);
                let mut two = stream(&env, &pair[1], variants).await;
                let end = feed(&env, &mut two, &mut to, ROUNDS).await;
                let (file, offset) = one.acknowledged();
                let case = format!("{first:?}, held to {file} {offset}, then {second:?}");
                cases.lock().unwrap().push((end, case));
            }
        }
    })
}

/// Two takes around a compaction, so that one name stands for two contents: every number
/// of chunks that a receiver can hold of the first when the stream of the second begins;
/// and every place of the second at which a table of the first can still arrive, whole,
/// from a network that held it up.
fn one_name_for_two_tables(variants: Variants) -> Cases {
    cases("one name for two tables", move |env, cases| async move {
        for more in 1..=10 {
            let dir = PathBuf::from(format!("/leader-{more}"));
            let [first, second] = takes_around_a_compaction(&env, &dir, more).await;
            let (old, new) = (files(&env, &first).await, files(&env, &second).await);
            let two = names(&old)
                .into_iter()
                .rfind(|name| name.ends_with(".sst"))
                .expect("the table of the memtables");
            assert!(names(&new).contains(&two), "{two} is in both: {new:?}");
            let old_chunks = chunks(&env, &first, variants).await;
            for held in 1..old_chunks.len() {
                let dir = format!("/held-{more}-{held}");
                let mut to = Receiver::new(&env, dir, variants).await;
                let mut sender = stream(&env, &first, variants).await;
                assert_eq!(feed(&env, &mut sender, &mut to, held).await, End::Never);
                let mut sender = stream(&env, &second, variants).await;
                let end = feed(&env, &mut sender, &mut to, ROUNDS).await;
                let case = format!("{held} chunks of {old:?}, then {new:?}");
                cases.lock().unwrap().push((end, case));
            }
            for begun in 0..chunks(&env, &second, variants).await.len() {
                let dir = format!("/late-{more}-{begun}");
                let mut to = Receiver::new(&env, dir, variants).await;
                let mut sender = stream(&env, &second, variants).await;
                assert_eq!(feed(&env, &mut sender, &mut to, begun).await, End::Never);
                for chunk in &old_chunks {
                    let Message::InstallSnapshot { file, .. } = chunk else {
                        unreachable!("a sender's message is a chunk")
                    };
                    if file[..] == *two.as_bytes() {
                        let _ = to.take(&env, chunk.clone()).await;
                    }
                }
                let end = feed(&env, &mut sender, &mut to, ROUNDS).await;
                let case = format!("{begun} chunks of {new:?}, then {two} of {old:?} arrives");
                cases.lock().unwrap().push((end, case));
            }
        }
    })
}

/// The cases that ended otherwise than in the whole state.
fn failed(cases: &Cases) -> Vec<&(End, String)> {
    let whole = |case: &&(End, String)| case.0 != End::Installed;
    cases.iter().filter(whole).collect()
}

/// Whatever part of an older take a receiver holds, the stream of a newer take at the same
/// index and term ends, and the store that it leaves holds the whole state. A stream that
/// does not say its take goes on for ever in most of the same places.
#[test]
fn a_newer_takes_stream_installs_the_state_whatever_the_receiver_holds_of_an_older_one() {
    for left in [true, false] {
        let correct = every_place(Variants::correct(), left);
        let buggy = every_place(Variant::StreamOfNoTake.into(), left);
        assert_eq!(
            correct.len(),
            buggy.len(),
            "the same takes and the same places"
        );
        let endless = buggy.iter().filter(|(end, _)| *end == End::Never).count();
        // Most places where a table left; where only the last one grew, the few behind it.
        let least = if left { buggy.len() / 2 } else { 1 };
        assert!(endless >= least, "{endless} of {}", buggy.len());
        assert!(failed(&correct).is_empty(), "{:?}", failed(&correct)[0]);
    }
}

/// No table of an older take stands in the installed store for the newer take's table of
/// the same name. Where the stream does not say its take one can, and the store that the
/// receiver installs lacks keys, with no check that sees it.
#[test]
fn a_table_of_an_older_take_is_never_installed_for_the_newer_takes_table_of_its_name() {
    let correct = one_name_for_two_tables(Variants::correct());
    let buggy = one_name_for_two_tables(Variant::StreamOfNoTake.into());
    assert_eq!(
        correct.len(),
        buggy.len(),
        "the same takes and the same places"
    );
    let lost = |case: &&(End, String)| matches!(case.0, End::KeysLost(_));
    assert!(buggy.iter().any(|case| lost(&case)), "no key is lost");
    assert!(failed(&correct).is_empty(), "{:?}", failed(&correct)[0]);
}

/// Where server `n` listens.
fn addr(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, n], 7000))
}

/// The file that a chunk is of.
fn file_of(chunk: &Message) -> &Bytes {
    let Message::InstallSnapshot { file, .. } = chunk else {
        unreachable!("a sender's message is a chunk")
    };
    file
}

/// Sends `chunk` to server 1 as its leader does, again each second until server 1 answers.
/// The answer's status, its take, and the place that it names. Nothing is lost or late on
/// this wire, so the next answer is to this chunk.
async fn answer_to<S: Socket>(
    env: &SimEnv,
    sock: &S,
    chunk: &Message,
) -> (SnapshotStatus, u32, Bytes, u64, u32) {
    for _ in 0..60 {
        let (from, message) = (ServerId(2), chunk.clone());
        let frame = Frame { from, message };
        sock.send(addr(1), frame.encode()).await.unwrap();
        let until = env.clock().now() + Duration::from_secs(1);
        loop {
            let recv = std::pin::pin!(sock.recv());
            let timer = std::pin::pin!(env.clock().sleep_until(until));
            let Either::Left(got) = race(env, recv, timer).await else {
                break;
            };
            if let Ok(Frame {
                message:
                    Message::InstallSnapshotResponse {
                        take,
                        file,
                        offset,
                        status,
                        answers,
                        ..
                    },
                ..
            }) = Frame::decode(got.unwrap().1)
            {
                return (status, take, file, offset, answers);
            }
        }
    }
    panic!("server 1 says nothing to {chunk:?}");
}

/// Streams the take at `dir` to server 1 as a leader does, until server 1 says that it is
/// installed or has given `most` answers. Whether it was installed.
async fn lead<S: Socket>(
    env: &SimEnv,
    sock: &S,
    dir: &Path,
    variants: Variants,
    most: usize,
) -> bool {
    let mut sender = stream(env, dir, variants).await;
    for _ in 0..most {
        let chunk = sender.chunk(env, CHUNK).await.unwrap();
        let (status, take, file, offset, answers) = answer_to(env, sock, &chunk).await;
        assert_eq!(take, sender.take, "{status:?} names the take of its chunk");
        // D-NNN: and the chunk, but for `Installed`, which is true whichever chunk it came to.
        let Message::InstallSnapshot { number, .. } = chunk else {
            unreachable!("a sender's message is a chunk")
        };
        let installed = status == SnapshotStatus::Installed;
        assert_eq!(
            answers,
            if installed { 0 } else { number },
            "{status:?} names its chunk"
        );
        match status {
            SnapshotStatus::Installed => return true,
            SnapshotStatus::Restart => sender.restart(),
            SnapshotStatus::More => {
                sender.on_more(&file, offset);
            }
            other => panic!("{other:?} from a server with one stream"),
        }
    }
    false
}

/// The directory of the real server.
const SERVER_DIR: &str = "/server";

/// A simulator whose wire loses nothing.
fn a_sound_wire() -> Sim {
    let mut config = SimConfig::new(381);
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.0;
    Sim::new(config)
}

/// Starts server 1 of three on `node`, over what is in its directory.
fn start(sim: &Sim, node: NodeId, variants: Variants) {
    let raft = RaftConfig {
        variants,
        snapshot_chunk: CHUNK,
        ..RaftConfig::default()
    };
    let config = NodeConfig {
        id: ServerId(1),
        listen: addr(1),
        servers: (1..=3).map(|n| (ServerId(u64::from(n)), addr(n))).collect(),
        initial_voters: (1..=3).map(ServerId).collect(),
        raft,
        engine: engine_config(Path::new(SERVER_DIR)),
        inbox_capacity: 64,
    };
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("raft", async move {
        let _ = run(inner, config).await;
    });
}

/// A real server on a node of its own, and the node of a leader that is written by hand,
/// with a wire between them that loses nothing. Where the server `lost` its store, it waits
/// to be fed it back.
fn a_real_server(variants: Variants, lost: bool) -> (Sim, NodeId, NodeId) {
    let mut sim = a_sound_wire();
    let (server, leader) = (sim.add_node(), sim.add_node());
    start(&sim, server, variants);
    if lost {
        sim.run_for(Duration::from_secs(1));
        sim.crash(server);
        sim.restart(server);
        on_node(&mut sim, server, |env| async move {
            mark_store_lost(&env, Path::new(SERVER_DIR), "its disk lost writes")
                .await
                .unwrap();
        });
        start(&sim, server, variants);
    }
    (sim, server, leader)
}

/// Every chunk that peer 2 got, in the order in which they came.
type Chunks = Arc<Mutex<Vec<Message>>>;

/// What peer 2 says when a chunk comes: it is given every chunk so far, the new one last.
type Answers = fn(&[Message]) -> Vec<Message>;

/// Peer `id` of server 1, written by hand: it grants every vote. Peer 3 takes every append.
/// Peer 2 has nothing and asks from index 1, so it is fed the snapshot. It keeps the chunks in
/// `chunks` and `answers` them.
fn spawn_peer(sim: &Sim, node: NodeId, id: u8, chunks: Chunks, answers: Answers) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("peer", async move {
        let sock = inner.net().bind(addr(id)).await.unwrap();
        loop {
            let (_, bytes) = sock.recv().await.unwrap();
            let Ok(frame) = Frame::decode(bytes) else {
                continue;
            };
            let granted = true;
            let said = match frame.message {
                Message::PreVote { term, .. } => vec![Message::PreVoteResponse { term, granted }],
                Message::RequestVote { term, .. } => {
                    vec![Message::RequestVoteResponse { term, granted }]
                }
                Message::AppendEntries {
                    term,
                    prev_index,
                    entries,
                    sent,
                    ..
                } => {
                    let takes = id == 3;
                    let held = prev_index + entries.len() as u64;
                    vec![Message::AppendEntriesResponse {
                        term,
                        success: takes,
                        prev_index,
                        match_index: if takes { held } else { 0 },
                        hint: u64::from(!takes),
                        echo: sent,
                        local: 1,
                        incarnation: 1,
                        refused: false,
                        reseeded: false,
                    }]
                }
                chunk @ Message::InstallSnapshot { .. } => {
                    let mut chunks = chunks.lock().unwrap();
                    chunks.push(chunk);
                    answers(&chunks)
                }
                _ => continue,
            };
            let from = ServerId(u64::from(id));
            for message in said {
                let _ = sock.send(addr(1), Frame { from, message }.encode()).await;
            }
        }
    });
}

/// A real server 1 with a snapshot of its state, and its two peers, which the test writes by
/// hand ([`spawn_peer`]). It is elected, and streams the snapshot to peer 2, whose chunks are
/// handed back.
fn a_real_leader(variants: Variants, answers: Answers) -> (Sim, Chunks) {
    let mut sim = a_sound_wire();
    let nodes = [(); 3].map(|()| sim.add_node());
    on_node(&mut sim, nodes[0], |env| async move {
        let dir = Path::new(SERVER_DIR);
        env.fs().create_dir_all(dir).await.unwrap();
        let Ok(Verdict::Fresh(fresh)) = check_format(&env, dir).await else {
            unreachable!("an empty directory is fresh")
        };
        record_format(&env, fresh).await.unwrap();
        let store = leader(&env, engine_config(dir)).await;
        take(&env, &store, dir).await;
    });
    sim.crash(nodes[0]);
    sim.restart(nodes[0]);
    let chunks = Chunks::default();
    for (node, id) in [(nodes[1], 2), (nodes[2], 3)] {
        spawn_peer(&sim, node, id, chunks.clone(), answers);
    }
    start(&sim, nodes[0], variants);
    (sim, chunks)
}

/// A real server is fed by a leader that is written by hand: first as many chunks of an
/// older take as `held` says, and then the whole stream of a newer one at the same index and
/// term. The two hold one name for two tables, and the older table is not the shorter one.
/// How the second stream ended, read from the store that the server left on its disk.
fn a_real_server_is_fed(variants: Variants, held: fn(&[Message]) -> usize) -> End {
    let (mut sim, server, leader) = a_real_server(variants, false);
    let installed = on_node(&mut sim, leader, move |env| async move {
        let sock = env.net().bind(addr(2)).await.unwrap();
        for more in 1..=10 {
            let dir = PathBuf::from(format!("/leader-{more}"));
            let [first, second] = takes_around_a_compaction(&env, &dir, more).await;
            let (old, new) = (files(&env, &first).await, files(&env, &second).await);
            let (two, size) = old
                .iter()
                .rfind(|(name, _)| name.ends_with(".sst"))
                .expect("the table of the memtables");
            if new.iter().any(|(name, other)| name == two && size >= other) {
                let held = held(&chunks(&env, &first, variants).await);
                let older = lead(&env, &sock, &first, variants, held).await;
                assert!(!older, "{held} chunks are not the whole of it");
                return lead(&env, &sock, &second, variants, ROUNDS).await;
            }
        }
        unreachable!("in no pair the older table is as long as the newer one")
    });
    if !installed {
        return End::Never;
    }
    sim.crash(server);
    sim.restart(server);
    on_node(&mut sim, server, |env| async move {
        held_in(&env, Path::new(SERVER_DIR)).await
    })
}

/// A real server that holds every table of an older take, one of them under the name of
/// another table of the newer take, installs the newer take whole. Without the take in the
/// stream it keeps its own table and says that it installed a store without the keys.
// D-226: a stream is known by its take as well.
#[test]
fn a_real_server_that_holds_an_older_takes_tables_installs_the_newer_take_whole() {
    // The stream's first file is the format's record, and its tables are next.
    let tables = |chunks: &[Message]| {
        let table = |chunk: &Message| file_of(chunk).ends_with(b".sst");
        chunks.iter().rposition(table).expect("a table") + 1
    };
    assert_eq!(
        a_real_server_is_fed(Variants::correct(), tables),
        End::Installed
    );
    let before = a_real_server_is_fed(Variant::StreamOfNoTake.into(), tables);
    let End::KeysLost(lost) = &before else {
        panic!("the server of before installs a store that lacks keys, not {before:?}");
    };
    assert_eq!(lost.len(), 8, "every user key is lost: {lost:?}");
}

/// A real server that holds a part of a table of an older take, whose name the newer take
/// does not have, is streamed the newer take from its first byte. Without the take in the
/// stream it asks for the rest of its table for ever.
// D-226: a stream is known by its take as well.
#[test]
fn a_real_server_that_holds_a_part_of_a_table_that_left_installs_the_newer_take() {
    let a_part = |chunks: &[Message]| {
        let same_file = |two: &[Message]| file_of(&two[0]) == file_of(&two[1]);
        let whole = chunks.windows(2).position(same_file);
        whole.expect("a table of more than one chunk") + 1
    };
    assert_eq!(
        a_real_server_is_fed(Variants::correct(), a_part),
        End::Installed
    );
    assert_eq!(
        a_real_server_is_fed(Variant::StreamOfNoTake.into(), a_part),
        End::Never
    );
}

/// A real server names the take of the chunk that it answers, whatever it says: that it wants
/// the next bytes, that the stream has to start over, because the server has nothing of it or
/// refuses what it has, and that the state is installed, now or before. So does a server that
/// lost its store and is fed it back. A leader drops all but the last of these where they name
/// another take, and then nobody moves the stream.
// D-226: a stream is known by its take as well.
#[test]
fn a_real_server_names_the_take_in_every_answer() {
    for lost in [false, true] {
        let (mut sim, _, leader) = a_real_server(Variants::correct(), lost);
        on_node(&mut sim, leader, move |env| async move {
            let sock = env.net().bind(addr(2)).await.unwrap();
            let [take, _] = takes_around_a_compaction(&env, Path::new("/leader"), 1).await;
            let of_the_take = stream(&env, &take, Variants::correct()).await.take;
            assert_ne!(of_the_take, 0, "a take has a number");
            let whole = chunks(&env, &take, Variants::correct()).await;
            // The same stream, with one byte of its first table changed.
            let mut damaged = whole.clone();
            let table = damaged.iter_mut().find_map(|chunk| match chunk {
                Message::InstallSnapshot { file, data, .. } => {
                    file.ends_with(b".sst").then_some(data)
                }
                _ => None,
            });
            let table = table.expect("a table");
            let mut bytes = table.to_vec();
            bytes[0] ^= 1;
            *table = Bytes::from(bytes);
            let begun =
                |chunk: &&Message| matches!(chunk, Message::InstallSnapshot { offset: 1.., .. });
            let middle = whole.iter().find(begun).expect("a file of two chunks");
            let last = whole.last().expect("a chunk");
            let mut cases = vec![(middle, SnapshotStatus::Restart)];
            for (chunks, end) in [
                (&damaged, SnapshotStatus::Restart),
                (&whole, SnapshotStatus::Installed),
            ] {
                cases.extend(chunks.iter().map(|chunk| (chunk, SnapshotStatus::More)));
                cases.last_mut().expect("a chunk").1 = end;
            }
            cases.push((last, SnapshotStatus::Installed));
            for (at, (chunk, says)) in cases.into_iter().enumerate() {
                let (status, take, ..) = answer_to(&env, &sock, chunk).await;
                let told = (status, take);
                assert_eq!(
                    told,
                    (says, of_the_take),
                    "chunk {at}, a lost store: {lost}"
                );
            }
        });
    }
}

/// How often a real leader sends a chunk again to a peer 2 that `answers` so, until it gives the
/// stream up. A resend is traced, and neither the first chunk of a stream nor a step onward is.
/// So once more than the stream's `own` chunks came that no trace explains, the next stream has
/// begun, and the first one was given up before it.
fn resends(own: usize, answers: Answers) -> usize {
    let (mut sim, chunks) = a_real_leader(Variants::correct(), answers);
    for _ in 0..500 {
        sim.run_for(Duration::from_millis(10));
        let resend =
            |event: &TraceEvent| matches!(event, TraceEvent::RaftSnapshotResumed { to: 2, .. });
        let resumed = sim.trace().iter().filter(|r| resend(&r.event)).count();
        if chunks.lock().unwrap().len() > resumed + own {
            return resumed;
        }
    }
    panic!("the stream was not given up")
}

/// An answer to a chunk of another take is no sign of life: a real server that leads gives its
/// stream up after as many resends as with no answer at all.
// D-226: a stream is known by its take as well.
#[test]
fn an_answer_to_another_take_does_not_keep_a_real_servers_stream_alive() {
    let silent = resends(1, |_| Vec::new());
    assert!(silent >= 2, "a stream is sent again first: {silent}");
    let answered = resends(1, |chunks| {
        let Some(Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            number,
            ..
        }) = chunks.last()
        else {
            unreachable!("a chunk came")
        };
        let another = (*last_index, *last_term, take + 1, *number);
        vec![snapshot::ack(*term, another, Bytes::new(), 0)]
    });
    assert_eq!(answered, silent, "the other take's answers kept it");
}

/// Where a chunk begins: its file, and the place in it.
fn place(chunk: &Message) -> (Bytes, u64) {
    let Message::InstallSnapshot { file, offset, .. } = chunk else {
        unreachable!("a chunk")
    };
    (file.clone(), *offset)
}

/// The answer to `chunk` of a follower that has just staged it.
fn staged(chunk: &Message) -> Message {
    let Message::InstallSnapshot {
        term,
        last_index,
        last_term,
        take,
        file,
        offset,
        done,
        data,
        number,
        ..
    } = chunk
    else {
        unreachable!("a chunk")
    };
    let echoed = (*last_index, *last_term, *take, *number);
    if *done {
        snapshot::installed(*term, echoed)
    } else {
        snapshot::ack(*term, echoed, file.clone(), offset + data.len() as u64)
    }
}

/// The answer to `chunk` of a follower that has nothing of the stream: with `asks`, the ask to
/// start over, and else the stream's first place.
fn has_nothing(chunk: &Message, asks: bool) -> Message {
    let Message::InstallSnapshot {
        term,
        last_index,
        last_term,
        take,
        number,
        ..
    } = chunk
    else {
        unreachable!("a chunk")
    };
    let echoed = (*last_index, *last_term, *take, *number);
    if asks {
        snapshot::start_over(*term, echoed)
    } else {
        snapshot::ack(*term, echoed, Bytes::new(), 0)
    }
}

/// Where each chunk of a real leader's first stream to peer 2 begins, up to the stream's last
/// chunk, in the order in which they came. Peer 2 `answers` so. A stream that ends before its
/// last chunk is followed by the next one.
fn streamed(variants: Variants, answers: Answers) -> Vec<(Bytes, u64)> {
    let (mut sim, chunks) = a_real_leader(variants, answers);
    for _ in 0..500 {
        sim.run_for(Duration::from_millis(10));
        let chunks = chunks.lock().unwrap();
        let last = chunks
            .iter()
            .position(|chunk| matches!(chunk, Message::InstallSnapshot { done: true, .. }));
        if let Some(last) = last {
            return chunks[..=last].iter().map(place).collect();
        }
    }
    panic!("no stream came to its last chunk")
}

/// The servers before D-NNN: a leader sends a chunk for every copy of an answer.
fn every_copy() -> Variants {
    Variants::from(Variant::AnswersEveryCopy)
}

/// What a real leader streams to a follower that has every chunk and answers each once.
fn undisturbed() -> Vec<(Bytes, u64)> {
    let plain = streamed(Variants::correct(), |chunks| {
        vec![staged(&chunks[chunks.len() - 1])]
    });
    assert!(plain.len() > 6, "a stream of several chunks: {plain:?}");
    plain
}

/// A real leader sends each chunk once, though every answer comes twice. The server before it
/// sent one chunk more for one copy of the first answer, and the copy stayed in the stream: each
/// further chunk went twice, to the end.
// D-NNN: a stream sends one chunk for each step, not for each copy of an answer.
#[test]
fn a_real_leader_sends_each_chunk_once_though_its_answers_come_twice() {
    let plain = undisturbed();
    let twice = streamed(Variants::correct(), |chunks| {
        vec![staged(&chunks[chunks.len() - 1]); 2]
    });
    assert_eq!(twice, plain, "a chunk for each step");
    let first_twice: Answers =
        |chunks| vec![staged(&chunks[chunks.len() - 1]); if chunks.len() == 1 { 2 } else { 1 }];
    assert_eq!(streamed(Variants::correct(), first_twice), plain);
    let before = streamed(every_copy(), first_twice);
    let sent = |place| before.iter().filter(|sent| *sent == place).count();
    let whole = plain.len() - 1;
    assert_eq!(sent(&plain[0]), 1, "nothing was doubled yet");
    assert!(
        plain[1..whole].iter().all(|place| sent(place) == 2),
        "one copy stays in the stream to its end: {before:?}"
    );
}

/// An old answer names an earlier place, and so does a follower that has started over. A real
/// leader tells them apart by the chunk that is answered. The answer to the first chunk comes
/// again when the follower has gone on to the fourth: the stream goes on. The server before it
/// went back.
// D-NNN: an answer is known by the chunk that it answers.
#[test]
fn a_real_leader_takes_no_old_answer_for_a_follower_that_started_over() {
    let plain = undisturbed();
    let old: Answers = |chunks| match chunks {
        [first, _, _, fourth] => vec![staged(first), staged(fourth), staged(first)],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    assert_eq!(streamed(Variants::correct(), old), plain);
    let before = streamed(every_copy(), old);
    let second = before.iter().filter(|sent| **sent == plain[1]).count();
    assert!(second > 1, "the server before it goes back: {before:?}");
}

/// A follower that has started over names the stream's first place in its answer to the chunk
/// outstanding, and a real leader goes back there. An answer from before that step names a place
/// further on, which the follower has not any more. The leader does not go there.
// D-NNN
#[test]
fn a_real_leader_goes_back_to_where_its_follower_is_and_stays_there() {
    let plain = undisturbed();
    let over: Answers = |chunks| match chunks {
        [_, _, _, fourth] => vec![has_nothing(fourth, false)],
        [_, _, _, fourth, fifth] => vec![staged(fourth), staged(fifth)],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    let back = [&plain[..4], &plain[..]].concat();
    assert_eq!(streamed(Variants::correct(), over), back);
    assert_ne!(streamed(every_copy(), over), back, "it went on from there");
}

/// Copies of one ask to start over are one ask: a real leader starts the stream over once. The
/// server before it counted each, and gave the checkpoint up as unusable at the third.
// D-NNN
#[test]
fn a_real_leader_starts_a_stream_over_once_for_every_copy_of_an_ask() {
    let plain = undisturbed();
    let asks: Answers = |chunks| match chunks {
        [_, _, _, fourth] => vec![has_nothing(fourth, true); 4],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    let back = [&plain[..4], &plain[..]].concat();
    assert_eq!(streamed(Variants::correct(), asks), back);
    assert_ne!(streamed(every_copy(), asks), back, "each copy counted");
}

/// A copy of an answer is no sign of life: a real leader whose follower has gone silent gives the
/// stream up after as many resends, though copies of the follower's first answer still come.
// D-NNN
#[test]
fn a_copy_of_an_answer_does_not_keep_a_real_leaders_stream_alive() {
    let silent = resends(2, |chunks| match chunks {
        [first] => vec![staged(first)],
        _ => Vec::new(),
    });
    assert!(silent >= 2, "a stream is sent again first: {silent}");
    let copies = resends(2, |chunks| vec![staged(&chunks[0])]);
    assert_eq!(copies, silent, "the copies kept it");
}

/// A real server that got a whole stream and cannot install it, since a table is broken, names
/// the stream's last chunk in that answer. So does one that waits to be fed its store back.
// D-NNN: an answer is known by the chunk that it answers.
#[test]
fn a_real_server_names_the_last_chunk_where_it_refuses_an_install() {
    for lost in [false, true] {
        let (mut sim, _, leader) = a_real_server(Variants::correct(), lost);
        let (said, last) = on_node(&mut sim, leader, |env| async move {
            let sock = env.net().bind(addr(2)).await.unwrap();
            let [take, _] = takes_around_a_compaction(&env, Path::new("/leader"), 1).await;
            let mut sender = stream(&env, &take, Variants::correct()).await;
            loop {
                let mut chunk = sender.chunk(&env, CHUNK).await.unwrap();
                let Message::InstallSnapshot {
                    file,
                    done,
                    data,
                    number,
                    ..
                } = &mut chunk
                else {
                    unreachable!("a sender's message is a chunk")
                };
                if file.ends_with(b".sst") {
                    *data = data.iter().map(|byte| !byte).collect();
                }
                let (last, number) = (*done, *number);
                let (status, _, file, offset, answers) = answer_to(&env, &sock, &chunk).await;
                if last {
                    return ((status, answers), number);
                }
                sender.on_more(&file, offset);
            }
        });
        assert!(last > 1, "a stream of several chunks");
        assert_eq!(said, (SnapshotStatus::Restart, last), "lost: {lost}");
    }
}

/// A checkpoint with a table of 2^40 bytes, on a real disk, where nearly none of them has a
/// block, is not streamed at all: no chunk names a size that was cut. One byte less is.
// D-226: the bits above a size carry the take's mark.
#[test]
fn a_checkpoint_with_a_table_that_no_frame_can_name_is_not_streamed() {
    let tmp = tempfile::tempdir().unwrap();
    for (size, streams) in [(SIZE_LIMIT - 1, true), (SIZE_LIMIT, false)] {
        let dir = tmp.path().to_path_buf();
        let opened = RealEnv::run(|env| async move {
            let options = OpenOptions::new().write(true).create(true);
            let path = dir.join("000001.sst");
            let table = env.fs().open(&path, options).await.unwrap();
            table.set_size(size).await.unwrap();
            let to = ServerId(2);
            Sender::open(&env, &dir, to, AT.0, AT.1, TERM).await.err()
        });
        let refused = opened.map(|error| error.kind());
        let expected = (!streams).then_some(std::io::ErrorKind::InvalidData);
        assert_eq!(refused, expected, "a table of {size} bytes");
    }
}

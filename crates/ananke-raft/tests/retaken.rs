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
//! And one take whose stream the leader has started over, while chunks from before that are
//! still on their way (D-254). A receiver that lets one of them begin the stream, or takes one
//! from before the place where it stands, can end up in a circle with its leader. The tests put
//! each chunk at every place of the pass that is sent anew, and then draw what a bad wire does.
//!
//! And a server that is fed by hand and cannot go on just as it decides on the install, or goes on
//! over the installed store while the flusher of the one before meets an error (D-294).
//!
//! And a server whose engine is at work when an install puts another store into its directory
//! (D-303).

mod support;

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::real::RealEnv;
use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv};
use ananke_env::{
    Clock, Either, Environment, File, FileSystem, Network, NodeId, OpenOptions, Rng, Socket,
    TraceEvent, race,
};
use ananke_raft::apply::{Command, apply_command, user_key};
use ananke_raft::core::{Persist, Variant, Variants};
use ananke_raft::format::{Verdict, check_format, record_format};
use ananke_raft::message::{Frame, Message, SIZE_LIMIT, SnapshotStatus};
use ananke_raft::node::{SINGLE_GROUP, Start, StartOrder, start_store};
use ananke_raft::snapshot::{
    self, Assembler, Feed, Repair, Sender, adopt_staged, parse_version, staging_dir, take_version,
};
use ananke_raft::store::{KeyPrefix, RaftStore, mark_store_lost};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_raft::{NodeConfig, RaftConfig, run};
use ananke_storage::{EngineConfig, engine};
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
/// The bytes of a chunk in the tests of late chunks: a part of a table, and more than any file
/// here has, as a server's own chunks mostly are.
const SIZES: [usize; 2] = [256, 64 * 1024];
/// How often a leader starts a stream over before it takes its snapshot anew, and how often it
/// sends a chunk that nobody answers again before it gives the stream up. Both are the
/// `snapshot` task's own numbers.
const RESTARTS: u32 = 2;
const RESENDS: u32 = 8;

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
        votes_again: false,
        votes_again: false,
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
    /// The stream ended with a table that is not the one its manifest lists, and the
    /// receiver refused it for the field that this names (D-233).
    WrongTable(String),
    /// The leader gave it up, for the receiver asked for it from its first byte once more than
    /// [`RESTARTS`] times.
    GivenUp,
    /// It was still going after [`ROUNDS`] chunks.
    Never,
}

/// What the receiver made of one chunk.
#[derive(Clone)]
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

    /// Its server's process starts anew: it has forgotten the stream, and its start finds no
    /// install to adopt and sweeps the staged files away.
    async fn starts_anew(&mut self, env: &SimEnv, variants: Variants) {
        assert!(!adopt_staged(env, &self.dir).await.unwrap(), "an install");
        self.assembler = Assembler::new(env.clone(), &self.dir, variants, prefix());
    }

    /// What its assembler says to one chunk.
    async fn on_chunk(&mut self, chunk: Message) -> io::Result<Feed> {
        let Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            open: _,
            file,
            offset,
            total,
            done,
            data,
        } = chunk
        else {
            unreachable!("a sender's message is a chunk")
        };
        self.assembler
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
            .await
    }

    /// The names in its staging directory. None where it has not made the directory.
    async fn staged(&self, env: &SimEnv) -> Vec<PathBuf> {
        let staging = staging_dir(&self.dir);
        match env.fs().read_dir(&staging).await {
            Ok(names) => names,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("{}: {error}", staging.display()),
        }
    }

    /// Feeds it one chunk, as the `snapshot` task does; a stream that is whole and sound
    /// is installed at once.
    async fn take(&mut self, env: &SimEnv, chunk: Message) -> Fed {
        match self.on_chunk(chunk).await {
            Ok(Feed::Ack { file, offset }) => Fed::Wants(file, offset),
            Ok(Feed::Staged(staged)) => {
                let repair = Repair {
                    term: TERM,
                    vote: None,
                    tail: Vec::new(),
                    quarantined: true,
                    settled: false,
                    votes_again: false,
                    incarnation: 7,
                };
                self.assembler.finish(&staged, &repair).await.unwrap();
                Fed::Done(opened(env, &self.dir).await)
            }
            Ok(Feed::Restart) => Fed::Over,
            Err(error) => {
                self.assembler.abandon().await;
                let why = error.to_string();
                if why.ends_with("differs from the manifest") {
                    return Fed::Done(End::WrongTable(why));
                }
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
    chunks_of(env, dir, variants, CHUNK).await
}

/// [`chunks`] of `bytes` each.
async fn chunks_of(env: &SimEnv, dir: &Path, variants: Variants, bytes: usize) -> Vec<Message> {
    let mut sender = stream(env, dir, variants).await;
    let mut chunks = Vec::new();
    loop {
        let chunk = sender.chunk(env, bytes).await.unwrap();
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
/// the same name. Where the stream does not say its take the receiver ends with one, and
/// only the comparison with the manifest's entry sees it. Before that comparison the store
/// that it installed lacked keys (D-233).
#[test]
fn a_table_of_an_older_take_is_never_installed_for_the_newer_takes_table_of_its_name() {
    let correct = one_name_for_two_tables(Variants::correct());
    let buggy = one_name_for_two_tables(Variant::StreamOfNoTake.into());
    assert_eq!(
        correct.len(),
        buggy.len(),
        "the same takes and the same places"
    );
    let count = |is: fn(&End) -> bool| buggy.iter().filter(|(end, _)| is(end)).count();
    let wrong = count(|end| matches!(end, End::WrongTable(_)));
    let lost = count(|end| matches!(end, End::KeysLost(_)));
    println!(
        "{wrong} wrong tables and {lost} stores without keys in {}",
        buggy.len()
    );
    assert!(wrong > 0, "no table stands for another");
    assert_eq!(lost, 0, "a wrong table was installed");
    assert!(failed(&correct).is_empty(), "{:?}", failed(&correct)[0]);
}

/// The leader's end of a stream, which goes by the answers as the `snapshot` task does.
struct Leader {
    sender: Sender,
    /// The bytes of its chunks.
    bytes: usize,
    /// How often the receiver has asked for the stream from its first byte.
    over: u32,
    /// How often the chunk that is out was sent again.
    resent: u32,
}

impl Leader {
    fn of(sender: Sender, bytes: usize) -> Self {
        Self {
            sender,
            bytes,
            over: 0,
            resent: 0,
        }
    }

    /// The chunk to send now.
    async fn chunk(&self, env: &SimEnv) -> Message {
        self.sender.chunk(env, self.bytes).await.unwrap()
    }

    /// Goes where an answer sends it. Whether it goes on with the stream.
    fn hears(&mut self, answer: Fed) -> bool {
        self.resent = 0;
        match answer {
            Fed::Wants(file, offset) => {
                self.sender.on_more(&file, offset);
            }
            Fed::Over => {
                self.over += 1;
                self.sender.restart();
            }
            Fed::Done(end) => unreachable!("the stream has ended: {end:?}"),
        }
        self.over <= RESTARTS
    }

    /// Sends up to `most` chunks, one behind the other, over a wire that loses nothing.
    async fn feeds(&mut self, env: &SimEnv, to: &mut Receiver, most: usize) -> End {
        for _ in 0..most {
            match to.take(env, self.chunk(env).await).await {
                Fed::Done(end) => return end,
                answer if self.hears(answer.clone()) => {}
                _ => return End::GivenUp,
            }
        }
        End::Never
    }
}

/// What a receiver without a stream makes of one chunk of a stream.
#[derive(Clone, Debug)]
struct Opening {
    /// Which chunk of the stream it is, from 0, and the byte of its file that it starts at.
    at: usize,
    offset: u64,
    /// Whether the receiver asked for the whole stream and holds nothing of this one.
    over: bool,
    case: String,
}

/// Feeds each chunk of a stream, by itself, to a receiver that has no part of that stream: to
/// one that never held any, and to one that holds a part of an older take's.
fn every_opening(variants: Variants) -> Vec<Opening> {
    let mut sim = Sim::new(SimConfig::new(381));
    let node = sim.add_node();
    on_node(&mut sim, node, move |env| async move {
        let [older, dir] = takes_around_a_compaction(&env, Path::new("/leader"), 3).await;
        let older = chunks(&env, &older, variants).await;
        let mut openings = Vec::new();
        for bytes in SIZES {
            let all = chunks_of(&env, &dir, variants, bytes).await;
            for (at, chunk) in all.iter().enumerate() {
                for held in [0, 2] {
                    let own = format!("/follower-{bytes}-{at}-{held}");
                    let mut to = Receiver::new(&env, own, variants).await;
                    for chunk in &older[..held] {
                        to.on_chunk(chunk.clone()).await.unwrap();
                    }
                    assert_eq!(to.staged(&env).await.len(), held, "a file for each chunk");
                    let Message::InstallSnapshot { file, offset, .. } = chunk else {
                        unreachable!("a sender's message is a chunk")
                    };
                    let answer = to.on_chunk(chunk.clone()).await;
                    let staged = to.staged(&env).await;
                    let says = match &answer {
                        Ok(Feed::Restart) => "asks for the whole stream".to_owned(),
                        Ok(Feed::Ack { file, offset }) => format!("wants {file:?} from {offset}"),
                        Ok(Feed::Staged(_)) => "has the whole stream".to_owned(),
                        Err(error) => format!("refuses the stream: {error}"),
                    };
                    openings.push(Opening {
                        at,
                        offset: *offset,
                        over: matches!(answer, Ok(Feed::Restart)) && staged.is_empty(),
                        case: format!(
                            "chunk {at} of {}, {bytes} bytes each, {file:?} from {offset}, to a \
                             receiver with {held} files of an older take: it {says}, and has \
                             staged {staged:?}",
                            all.len()
                        ),
                    });
                }
            }
        }
        openings
    })
}

/// A receiver without a stream begins one only with the stream's first chunk. At every other it
/// asks for the whole stream and stages nothing. The receiver as built begins one with the first
/// byte of any file, and so goes on without the files before it.
///
/// The two tests below ask for the end of a stream, and the order between two files brings that
/// about by itself: a stream that began with a late file ends too, a pass later. So they do not
/// see whether this rule stands, and this one asks for it alone.
// D-254: a snapshot stream begins with its first file and goes on in one order.
#[test]
fn a_receiver_without_a_stream_begins_one_only_with_the_first_chunk() {
    for opening in every_opening(Variants::correct()) {
        assert_eq!(opening.over, opening.at != 0, "{}", opening.case);
    }
    let buggy = every_opening(Variant::StreamBeginsAnywhere.into());
    for opening in &buggy {
        assert_eq!(opening.over, opening.offset != 0, "{}", opening.case);
    }
    let begun = |opening: &&Opening| !opening.over && opening.at != 0;
    let begun = buggy.iter().filter(begun).count();
    println!("as built {begun} of {} begin a stream", buggy.len());
    assert!(begun > 0, "as built only the first chunk begins a stream");
}

/// A leader has started its stream over, and one chunk from before that is still on its way.
/// Each chunk of the stream, at every place of the pass that is sent anew, the place before its
/// first chunk included; once the leader hears the answer to it, and once that answer is lost.
///
/// The receiver asked for this pass, so it holds nothing when it begins, and the leader has
/// counted one restart by then.
fn every_late_chunk(variants: Variants) -> Cases {
    cases("a late chunk", move |env, cases| async move {
        let [_, dir] = takes_around_a_compaction(&env, Path::new("/leader"), 3).await;
        for bytes in SIZES {
            let all = chunks_of(&env, &dir, variants, bytes).await;
            println!(
                "chunks of {bytes}: {} of {:?}",
                all.len(),
                files(&env, &dir).await
            );
            for (at, late) in all.iter().enumerate() {
                for place in 0..all.len() {
                    for heard in [true, false] {
                        let own = format!("/follower-{bytes}-{at}-{place}-{heard}");
                        let mut to = Receiver::new(&env, own, variants).await;
                        let mut leader = Leader::of(stream(&env, &dir, variants).await, bytes);
                        leader.over = 1;
                        assert_eq!(leader.feeds(&env, &mut to, place).await, End::Never);
                        let answer = to.take(&env, late.clone()).await;
                        let end = if let Fed::Done(end) = answer {
                            end
                        } else if heard && !leader.hears(answer) {
                            End::GivenUp
                        } else {
                            leader.feeds(&env, &mut to, ROUNDS).await
                        };
                        let case = format!(
                            "chunk {at} of {}, {bytes} bytes each, behind {place} of the new pass, \
                             its answer heard: {heard}",
                            all.len()
                        );
                        cases.lock().unwrap().push((end, case));
                    }
                }
            }
        }
    })
}

/// Whatever chunk of a stream comes late, and wherever it comes in the pass that is sent anew,
/// the stream ends installed, with no more restarts than its leader allows. The receiver as built
/// lets a late chunk begin the stream, or takes a file from further on for the next one, and then
/// refuses the leader's own chunk of that file as a repeat. It names the file before, and the
/// leader sends the same chunk again, for ever.
// D-254: a snapshot stream begins with its first file and goes on in one order.
#[test]
fn a_late_chunk_of_the_pass_before_does_not_keep_a_stream_from_its_end() {
    let correct = every_late_chunk(Variants::correct());
    let buggy = every_late_chunk(Variant::StreamBeginsAnywhere.into());
    assert_eq!(correct.len(), buggy.len(), "the same chunks and places");
    let endless = buggy.iter().filter(|(end, _)| *end == End::Never).count();
    assert!(endless > 0, "as built every one of {} ends", buggy.len());
    assert!(failed(&correct).is_empty(), "{:?}", failed(&correct)[0]);
}

/// What is under way between a leader and the receiver that it feeds.
#[derive(Clone)]
enum Carried {
    Chunk(Message),
    /// An answer to the stream of the take so marked.
    Answer(u32, Fed),
}

/// How many steps of a draw the wire is bad for.
const BAD: usize = 60;
/// How many messages the wire carries at once. One more is lost. With no such limit most of a
/// draw's time goes to many copies of one exchange, each of which goes on to the stream's end.
const CARRIES: usize = 6;
/// The draws over a bad wire.
const DRAWS: usize = 1_000;
/// How many of them share a simulation. Its file system looks at every file that it holds when it
/// lists one directory, so the followers of all the draws in one of them would make each other slow.
const TOGETHER: usize = 100;
/// More messages than any draw of the correct receiver takes to its end once the wire is sound.
/// The longest takes 788, and this is twice as many.
const SOUND: usize = 1_600;
/// A draw that goes on for so many never ends. With either receiver the longest one that ends
/// takes a fifth of it.
const ENDLESS: usize = 4_000;

/// One draw, and what came of it.
struct Drawn {
    /// Whether the leader's first checkpoint has a flipped bit.
    damaged: bool,
    end: End,
    /// How many streams the leader gave up at a third restart.
    given_up: u32,
    /// How many messages came once the wire was sound.
    after: usize,
}

/// Flips a bit of a table of the take in `dir`, as a bad disk does.
async fn damage(env: &SimEnv, dir: &Path) {
    let files = files(env, dir).await;
    let table = files.iter().find(|(name, _)| name.ends_with(".sst"));
    let path = dir.join(&table.expect("a table").0);
    let options = OpenOptions::new().read(true).write(true);
    let file = env.fs().open(&path, options).await.unwrap();
    let mut byte = file.read_at(0, 1).await.unwrap().to_vec();
    byte[0] ^= 1;
    file.write_at(0, Bytes::from(byte)).await.unwrap();
    file.sync().await.unwrap();
}

/// Puts a message on the wire, or loses it where the wire is full. A sound wire loses none: each
/// message that it brings makes room for the one that it causes.
fn send(wire: &mut Vec<Carried>, message: Carried) {
    if wire.len() < CARRIES {
        wire.push(message);
    }
}

/// Draw `at`: a leader feeds a receiver over a wire that holds back, doubles and loses what it
/// carries, chunks and answers alike, and the receiver's process can start anew and forget the
/// stream. After [`BAD`] steps the wire is sound: what was sent first comes first, and once.
///
/// The leader is the `snapshot` task's: it sends a chunk for every answer, sends the last one
/// again when nothing is under way, and at the third restart it takes its snapshot anew. Of
/// `takes` the first is damaged and the second is not. A draw begins with one or the other, and
/// each take that follows is sound.
async fn draw(env: &SimEnv, takes: &[PathBuf; 2], variants: Variants, at: usize) -> Drawn {
    let bytes = SIZES[usize::from(env.rng().below(2) == 0)];
    let damaged = env.rng().below(4) == 0;
    // Drawn before anything runs, so that both receivers are asked the same.
    let steps: Vec<u64> = (0..BAD).map(|_| env.rng().next_u64()).collect();
    let mut given_up = 0;
    let begin = async |nth: u32| {
        let mut sender = stream(env, &takes[usize::from(!damaged || nth > 0)], variants).await;
        sender.take += nth;
        Leader::of(sender, bytes)
    };
    let mut to = Receiver::new(env, format!("/follower-{at}"), variants).await;
    let mut leader = begin(given_up).await;
    let mut wire = vec![Carried::Chunk(leader.chunk(env).await)];
    let mut steps = steps.into_iter();
    let mut after = 0;
    let end = loop {
        let step = steps.next();
        after += usize::from(step.is_none());
        if after > ENDLESS {
            break End::Never;
        }
        // Of a hundred: 55 bring a message, 10 bring it and leave a copy, 15 lose it, 15 are the
        // leader's timer, and 5 start the receiver's process anew.
        let (what, which) = step.map_or((0, 0), |step| (step % 100, (step >> 32) as usize));
        if wire.is_empty() || (80..95).contains(&what) {
            leader.resent += 1;
            if leader.resent > RESENDS {
                // Nobody answers. The leader opens the stream of the same take once more.
                leader = begin(given_up).await;
            }
            send(&mut wire, Carried::Chunk(leader.chunk(env).await));
            continue;
        }
        if what >= 95 {
            to.starts_anew(env, variants).await;
            continue;
        }
        let which = which % wire.len();
        let carried = if (55..65).contains(&what) {
            wire[which].clone()
        } else {
            wire.remove(which)
        };
        if (65..80).contains(&what) {
            continue;
        }
        match carried {
            Carried::Chunk(chunk) => {
                let Message::InstallSnapshot { take, .. } = chunk else {
                    unreachable!("a sender's message is a chunk")
                };
                match to.take(env, chunk).await {
                    Fed::Done(end) => break end,
                    answer => send(&mut wire, Carried::Answer(take, answer)),
                }
            }
            // An answer to another take says nothing of this stream (D-226).
            Carried::Answer(take, _) if take != leader.sender.take => {}
            Carried::Answer(_, answer) => {
                if !leader.hears(answer) {
                    given_up += 1;
                    leader = begin(given_up).await;
                }
                if !leader.sender.at_end() {
                    send(&mut wire, Carried::Chunk(leader.chunk(env).await));
                }
            }
        }
    };
    Drawn {
        damaged,
        end,
        given_up,
        after,
    }
}

/// [`DRAWS`] draws, [`TOGETHER`] of them on one node.
fn over_a_bad_wire(variants: Variants) -> Vec<Drawn> {
    let mut drawn = Vec::new();
    for seed in (381..).take(DRAWS / TOGETHER) {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        drawn.extend(on_node(&mut sim, node, move |env| async move {
            let takes = takes_around_a_compaction(&env, Path::new("/leader"), 3).await;
            damage(&env, &takes[0]).await;
            let mut drawn = Vec::new();
            for at in 0..TOGETHER {
                drawn.push(draw(&env, &takes, variants, at).await);
            }
            drawn
        }));
    }
    assert_eq!(drawn.len(), DRAWS, "every draw");
    let count = |is: &dyn Fn(&Drawn) -> bool| drawn.iter().filter(|draw| is(draw)).count();
    println!(
        "a bad wire, {variants:?}: {} draws, {} with a damaged checkpoint; {} never ended; {} \
         gave a stream up, {} of them a sound one's first; at most {:?} messages on a sound wire",
        drawn.len(),
        count(&|draw| draw.damaged),
        count(&|draw| draw.end == End::Never),
        count(&|draw| draw.given_up > 0),
        count(&|draw| draw.given_up > 0 && !draw.damaged),
        drawn
            .iter()
            .filter(|draw| draw.end != End::Never)
            .map(|draw| draw.after)
            .max(),
    );
    drawn
}

/// Whatever a wire did to a stream, the stream ends soon after the wire is sound again, and the
/// follower has the state: from this stream or, where the third restart ended it, from the
/// stream of the next take. A damaged checkpoint always ends so and is never installed. With the
/// receiver as built, some streams go on for ever.
// D-254: a snapshot stream begins with its first file and goes on in one order.
#[test]
fn a_stream_over_a_bad_wire_ends_once_the_wire_is_sound() {
    let correct = over_a_bad_wire(Variants::correct());
    let buggy = over_a_bad_wire(Variant::StreamBeginsAnywhere.into());
    for (at, draw) in correct.iter().enumerate() {
        assert_eq!(draw.end, End::Installed, "draw {at}");
        assert!(!draw.damaged || draw.given_up > 0, "draw {at}: damaged");
        assert!(draw.after <= SOUND, "draw {at}: {} messages", draw.after);
    }
    let endless = buggy.iter().filter(|draw| draw.end == End::Never).count();
    assert!(endless > 0, "as built every one of {DRAWS} ends");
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
) -> (SnapshotStatus, u32, Bytes, u64) {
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
                        ..
                    },
                ..
            }) = Frame::decode(got.unwrap().1)
            {
                return (status, take, file, offset);
            }
        }
    }
    panic!("server 1 says nothing to {chunk:?}");
}

/// Streams the take at `dir` to server 1 as a leader does, until server 1 says that it is
/// installed or has given `most` answers. Whether it was installed, and how often server 1
/// asked for the stream from its first byte.
async fn lead<S: Socket>(
    env: &SimEnv,
    sock: &S,
    dir: &Path,
    variants: Variants,
    most: usize,
) -> (bool, usize) {
    let mut sender = stream(env, dir, variants).await;
    let mut over = 0;
    for _ in 0..most {
        let chunk = sender.chunk(env, CHUNK).await.unwrap();
        let (status, take, file, offset) = answer_to(env, sock, &chunk).await;
        assert_eq!(take, sender.take, "{status:?} names the take of its chunk");
        match status {
            SnapshotStatus::Installed => return (true, over),
            SnapshotStatus::Restart => {
                over += 1;
                sender.restart();
            }
            SnapshotStatus::More => {
                sender.on_more(&file, offset);
            }
            other => panic!("{other:?} from a server with one stream"),
        }
    }
    (false, over)
}

/// The directory of the real server.
const SERVER_DIR: &str = "/server";

/// A simulator whose wire loses nothing.
fn a_sound_wire(seed: u64) -> Sim {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.0;
    Sim::new(config)
}

/// Starts server 1 of three on `node`, over what is in its directory. How its `run` ended, once it
/// has.
fn start(sim: &Sim, node: NodeId, variants: Variants) -> Arc<Mutex<Option<String>>> {
    start_with(sim, node, variants, engine_config(Path::new(SERVER_DIR)))
}

/// [`start`] with the engine that `engine` describes.
fn start_with(
    sim: &Sim,
    node: NodeId,
    variants: Variants,
    engine: EngineConfig,
) -> Arc<Mutex<Option<String>>> {
    let raft = RaftConfig {
        variants,
        ..RaftConfig::default()
    };
    let config = NodeConfig {
        id: ServerId(1),
        listen: addr(1),
        servers: (1..=3).map(|n| (ServerId(u64::from(n)), addr(n))).collect(),
        initial_voters: (1..=3).map(ServerId).collect(),
        raft,
        engine,
        inbox_capacity: 64,
        lease_reads: true,
    };
    let env = sim.env(node);
    let inner = env.clone();
    let ended: Arc<Mutex<Option<String>>> = Arc::default();
    let ends = ended.clone();
    env.spawn("raft", async move {
        let end = run(inner, config).await;
        let how = end.map_or_else(|error| error.to_string(), |()| "no error".to_owned());
        *ends.lock().unwrap() = Some(how);
    });
    ended
}

/// A real server on a node of its own, and the node of a leader that is written by hand,
/// with a wire between them that loses nothing. Where the server `lost` its store, it waits
/// to be fed it back.
fn a_real_server(variants: Variants, lost: bool) -> (Sim, NodeId, NodeId) {
    let mut sim = a_sound_wire(381);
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

/// Peer `id` of server 1, written by hand: it grants every vote. Peer 3 takes every append.
/// Peer 2 has nothing and asks from index 1, so it is fed the snapshot. It counts the chunks in
/// `chunks`, and where it `answers`, it answers each as one of another take.
fn spawn_peer(sim: &Sim, node: NodeId, id: u8, chunks: Arc<AtomicUsize>, answers: bool) {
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
            let message = match frame.message {
                Message::PreVote { term, .. } => Message::PreVoteResponse { term, granted },
                Message::RequestVote { term, .. } => Message::RequestVoteResponse {
                    term,
                    granted,
                    asker: None,
                },
                Message::AppendEntries {
                    term,
                    prev_index,
                    entries,
                    sent,
                    ..
                } => {
                    let takes = id == 3;
                    let held = prev_index + entries.len() as u64;
                    Message::AppendEntriesResponse {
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
                    }
                }
                Message::InstallSnapshot {
                    term,
                    last_index,
                    last_term,
                    take,
                    ..
                } => {
                    chunks.fetch_add(1, Ordering::SeqCst);
                    if !answers {
                        continue;
                    }
                    let another = (last_index, last_term, take + 1);
                    snapshot::ack(term, another, Bytes::new(), 0)
                }
                _ => continue,
            };
            let from = ServerId(u64::from(id));
            let _ = sock.send(addr(1), Frame { from, message }.encode()).await;
        }
    });
}

/// A real server is fed by a leader that is written by hand: first as many chunks of an
/// older take as `held` says, and then the whole stream of a newer one at the same index and
/// term. The two hold one name for two tables, and the older table is not the shorter one.
/// How the second stream ended, read from the store that the server left on its disk, and how
/// often the server asked for that stream from its first byte.
fn a_real_server_is_fed(variants: Variants, held: fn(&[Message]) -> usize) -> (End, usize) {
    let (mut sim, server, leader) = a_real_server(variants, false);
    let (installed, over) = on_node(&mut sim, leader, move |env| async move {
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
                let (older, _) = lead(&env, &sock, &first, variants, held).await;
                assert!(!older, "{held} chunks are not the whole of it");
                return lead(&env, &sock, &second, variants, ROUNDS).await;
            }
        }
        unreachable!("in no pair the older table is as long as the newer one")
    });
    if !installed {
        return (End::Never, over);
    }
    sim.crash(server);
    sim.restart(server);
    let end = on_node(&mut sim, server, |env| async move {
        held_in(&env, Path::new(SERVER_DIR)).await
    });
    (end, over)
}

/// A real server that holds every table of an older take, one of them under the name of
/// another table of the newer take, installs the newer take whole and at once. Without the
/// take in the stream it keeps its own table. The comparison of a table with its entry
/// refuses that at the stream's end, so the server asks for the whole stream again. Before
/// the comparison it said that it installed a store, which lacked the eight user keys (D-233).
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
        (End::Installed, 0)
    );
    assert_eq!(
        a_real_server_is_fed(Variant::StreamOfNoTake.into(), tables),
        (End::Installed, 1),
        "the wrong table was refused once"
    );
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
        a_real_server_is_fed(Variants::correct(), a_part).0,
        End::Installed
    );
    assert_eq!(
        a_real_server_is_fed(Variant::StreamOfNoTake.into(), a_part).0,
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

/// An answer to a chunk of another take is no sign of life: a real server that leads gives its
/// stream up after as many resends as with no answer at all.
// D-226: a stream is known by its take as well.
#[test]
fn an_answer_to_another_take_does_not_keep_a_real_servers_stream_alive() {
    let resends = [false, true].map(|answers| {
        let mut sim = a_sound_wire(381);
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
        let chunks = Arc::new(AtomicUsize::new(0));
        for (node, id) in [(nodes[1], 2), (nodes[2], 3)] {
            spawn_peer(&sim, node, id, chunks.clone(), answers);
        }
        start(&sim, nodes[0], Variants::correct());
        let mut resumed = 0;
        // A resend is traced, and the first chunk of a stream is not. So the second chunk that
        // no trace explains is of the next stream, and the first one was given up before it.
        for _ in 0..500 {
            sim.run_for(Duration::from_millis(10));
            let resend =
                |event: &TraceEvent| matches!(event, TraceEvent::RaftSnapshotResumed { to: 2, .. });
            resumed = sim.trace().iter().filter(|r| resend(&r.event)).count();
            if chunks.load(Ordering::SeqCst) == resumed + 2 {
                break;
            }
        }
        (resumed, chunks.load(Ordering::SeqCst) - resumed)
    });
    let [silent, answered] = resends;
    assert!(silent.0 >= 2, "a stream is sent again first: {silent:?}");
    assert_eq!(silent.1, 2, "one was given up, and the next began");
    assert_eq!(answered, silent, "the other take's answers kept it");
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

/// What server 1 sends within `time`.
async fn sent_within<S: Socket>(env: &SimEnv, sock: &S, time: Duration) -> Vec<Message> {
    let until = env.clock().now() + time;
    let mut sent = Vec::new();
    loop {
        let recv = std::pin::pin!(sock.recv());
        let timer = std::pin::pin!(env.clock().sleep_until(until));
        let Either::Left(got) = race(env, recv, timer).await else {
            return sent;
        };
        sent.extend(Frame::decode(got.unwrap().1).map(|frame| frame.message));
    }
}

/// A simulator whose wire loses nothing, the node of a real server whose disk takes from `least` to
/// `most` milliseconds for each operation, and the node of a leader that is written by hand.
fn a_slow_disk(seed: u64, least: u64, most: u64) -> (Sim, NodeId, NodeId) {
    let mut sim = a_sound_wire(seed);
    let (server, by_hand) = (sim.add_node(), sim.add_node());
    let [least, most] = [least, most].map(Duration::from_millis);
    sim.set_disk_delay(server, least, most);
    (sim, server, by_hand)
}

/// An append of the leader by hand behind the entry `prev`, as it goes on the wire.
fn append(prev: (Index, Term), entries: Vec<Entry>, commit: Index) -> Bytes {
    let message = Message::AppendEntries {
        term: TERM,
        prev_index: prev.0,
        prev_term: prev.1,
        entries,
        commit,
        sent: 1,
        settled: false,
    };
    let from = ServerId(2);
    Frame { from, message }.encode()
}

/// How far server 1 follows the leader by hand, where `message` says that it took an append.
fn taken(message: &Message) -> Option<Index> {
    match message {
        Message::AppendEntriesResponse {
            success: true,
            match_index,
            ..
        } => Some(*match_index),
        _ => None,
    }
}

/// Feeds server 1 a stream up to its last chunk, and gives that back as it goes on the wire.
async fn all_but_the_last<S: Socket>(env: &SimEnv, sock: &S, variants: Variants) -> Bytes {
    let dir = Path::new("/leader");
    let store = leader(env, engine_config(dir)).await;
    let version = take(env, &store, dir).await;
    let mut parts = chunks(env, &version, variants).await;
    let message = parts.pop().expect("a stream has chunks");
    for chunk in &parts {
        let (status, ..) = answer_to(env, sock, chunk).await;
        assert_eq!(status, SnapshotStatus::More);
    }
    let from = ServerId(2);
    Frame { from, message }.encode()
}

/// The leader by hand sends server 1 the last chunk of a stream, and while the server reads the whole
/// of that once more, it has it hold the entries `held`, all of them committed and each a synced
/// batch on a slow disk. Then the server closes the queue of its `apply` task and waits for the end
/// of that, and it answers no heartbeat meanwhile. This returns then.
async fn until_it_decides(env: &SimEnv, seed: u64, held: Vec<Entry>, variants: Variants) {
    let sock = env.net().bind(addr(2)).await.unwrap();
    let last = all_but_the_last(env, &sock, variants).await;
    let newest = held.last().expect("it holds entries");
    let newest = (newest.index, newest.term);
    let took = |answers: &[Message]| answers.iter().any(|answer| taken(answer).is_some());
    sock.send(addr(1), last).await.unwrap();
    env.clock().sleep(Duration::from_millis(20)).await;
    let all = append((0, 0), held, newest.0);
    sock.send(addr(1), all).await.unwrap();
    let answers = sent_within(env, &sock, Duration::from_millis(35)).await;
    assert!(took(&answers), "seed {seed}: {answers:?}");
    for _ in 0..20 {
        let heartbeat = append(newest, Vec::new(), newest.0);
        sock.send(addr(1), heartbeat).await.unwrap();
        let answers = sent_within(env, &sock, Duration::from_millis(10)).await;
        if !took(&answers) {
            return;
        }
    }
    panic!("seed {seed}: it answers every heartbeat");
}

/// Runs one step after the other until `node` has traced what `seen` looks for, behind the first
/// `from` records of the trace.
fn until(sim: &mut Sim, node: NodeId, from: usize, seen: fn(&TraceEvent) -> bool) {
    let mut from = from;
    for _ in 0..200_000 {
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

/// Whether an install is made: the store that a stream brought is whole and says that it is.
fn installed(event: &TraceEvent) -> bool {
    matches!(event, TraceEvent::RaftSnapshot { taken: false, .. })
}

/// Whether an engine's flusher has met an error of the disk.
fn flusher_failed(event: &TraceEvent) -> bool {
    matches!(event, TraceEvent::FlusherFailed { .. })
}

/// Whether `path` is a file of server 1's store itself, and none of a store that is staged.
fn of_the_store(path: &Path) -> bool {
    path.parent() == Some(Path::new(SERVER_DIR))
}

/// The entries that server 1 has still to apply when the last chunk comes. The snapshot is past
/// them, so the server switches to it.
const HELD: Index = AT.0 - 1;

/// An apply of a real server fails while the server decides on an install: it waits for its
/// `apply` task to drain the queue, and its disk refuses the next write of the log, which is an
/// apply's. How `run` ended within a second, if it did.
fn an_apply_fails_under_a_decision(seed: u64, variants: Variants) -> Option<String> {
    let (mut sim, server, by_hand) = a_slow_disk(seed, 2, 3);
    let ended = start(&sim, server, variants);
    let held: Vec<Entry> = (1..=HELD).map(|index| entry(1, index, 20)).collect();
    on_node(&mut sim, by_hand, move |env| async move {
        until_it_decides(&env, seed, held, variants).await;
    });
    let disk = sim.env(server);
    let log: fn(&Path) -> bool = |path| path.extension() == Some("wal".as_ref());
    disk.fs().refuse_next(Refused::Write { kept: 0 }, log);
    sim.run_for(Duration::from_secs(1));
    let due = disk.fs().refusal_is_due();
    assert!(!due, "seed {seed}: no apply met it");
    assert!(
        !sim.trace().iter().any(|record| installed(&record.event)),
        "seed {seed}: the apply failed before the switch"
    );
    ended.lock().unwrap().clone()
}

/// A server that decides on an install waits for its `apply` task to drain the queue, and a task
/// that has ended at an error drains nothing. So the word that an apply has failed ends the server
/// there too. Under `ApplyFailsAlone`, the server as it was, nobody tells it: it waits for ever,
/// up and useless.
// D-294: an error of the flusher or of an apply ends the server.
#[test]
fn an_apply_that_fails_while_an_install_is_decided_ends_the_server() {
    for seed in 0..20 {
        let right = an_apply_fails_under_a_decision(seed, Variants::correct());
        let refused = Some("the disk refused the write");
        assert_eq!(right.as_deref(), refused, "seed {seed}");
        let old = an_apply_fails_under_a_decision(seed, Variant::ApplyFailsAlone.into());
        assert_eq!(old, None, "seed {seed}: it waits for ever");
    }
}

/// The flusher of a real server's live engine fails while the server skips an install. The server
/// holds every entry up to the snapshot's when the last chunk comes, so it has applied them all when
/// it decides, and its `snapshot` task answers and takes the staged files away. The apply of the
/// last entry has filled a memtable, and the disk refuses the flusher the table of it. How `run`
/// ended within a tenth of a second, if it did. `old` is the engine before D-294.
fn a_flusher_fails_under_a_skip(seed: u64, old: bool) -> Option<String> {
    let (mut sim, server, by_hand) = a_slow_disk(seed, 2, 3);
    let mut config = engine_config(Path::new(SERVER_DIR));
    if old {
        config.variant = engine::Variant::FlusherEndsAlone;
    }
    let ended = start_with(&sim, server, Variants::correct(), config);
    let fills = Command::Put {
        key: Bytes::from("k0"),
        value: Bytes::from(vec![7; 4096]),
    };
    let mut held: Vec<Entry> = (1..AT.0).map(|index| entry(1, index, 20)).collect();
    held.push(Entry {
        term: 1,
        index: AT.0,
        payload: Payload::Command(fills.encode()),
    });
    on_node(&mut sim, by_hand, move |env| async move {
        until_it_decides(&env, seed, held, Variants::correct()).await;
    });
    until(
        &mut sim,
        server,
        0,
        |event| matches!(event, TraceEvent::RaftApply { index, .. } if *index == AT.0),
    );
    let disk = sim.env(server);
    disk.fs().refuse_next(Refused::Create, of_the_store);
    until(&mut sim, server, 0, flusher_failed);
    let staged = sim.durable_names(server, &staging_dir(Path::new(SERVER_DIR)));
    assert!(
        !staged.is_empty(),
        "seed {seed}: the `snapshot` task was done before the flusher failed"
    );
    sim.run_for(Duration::from_millis(100));
    assert!(
        !sim.trace().iter().any(|record| installed(&record.event)),
        "seed {seed}: the server had applied all that the stream brought"
    );
    ended.lock().unwrap().clone()
}

/// A server that has no use for an install waits for its `snapshot` task to clean up, and keeps its
/// store. So the word that the engine of that store has failed ends the server there too. A server
/// that lost it would go on with an engine that makes no table and takes no write. The pair is the
/// engine as it was, `FlusherEndsAlone`, which tells nobody.
// D-294: an error of the flusher or of an apply ends the server.
#[test]
fn a_flusher_that_fails_while_an_install_is_skipped_ends_the_server() {
    let ends = |old| (0..20).map(move |seed| a_flusher_fails_under_a_skip(seed, old));
    let refused = Some("the disk refused the creation".to_owned());
    assert_eq!(ends(false).collect::<Vec<_>>(), vec![refused; 20]);
    assert_eq!(ends(true).collect::<Vec<_>>(), vec![None; 20]);
}

/// Whether a refusal means a path.
type Means = fn(&Path) -> bool;

/// The operations that a disk refuses the flusher of a store that an install has replaced, each with
/// the paths that are meant. The adoption reads what is staged first, and it does none of these
/// there before the flusher has come to its next one of each kind.
const OF_A_FLUSH: [(Refused, Means); 5] = [
    (Refused::Create, of_the_store),
    (Refused::Write { kept: 0 }, of_the_store),
    (Refused::Sync { kept: 0 }, of_the_store),
    (Refused::SyncDir, |path| path == Path::new(SERVER_DIR)),
    (Refused::Read, |path| {
        of_the_store(path) && path.extension() == Some("sst".as_ref())
    }),
];

/// What came of a server whose store an install replaced, and whose disk then refused the flusher of
/// the old store an operation.
struct Replaced {
    /// How `run` ended, if it did.
    ended: Option<String>,
    /// Whether the flusher of the old store met the refusal and failed.
    failed: bool,
    /// Whether the server refused a store, and waits to be fed again.
    refused: bool,
    /// Whether the flusher failed in the very step after the one that made the install. The word of
    /// it was in the inbox then before the server came to replace the store.
    waited: bool,
    /// Whether the server took an entry behind the snapshot afterwards.
    follows: bool,
    /// What its disk holds at the end.
    end: End,
}

/// The leader by hand has a real server write several memtables full just before it sends the last
/// chunk, so the flusher of the old store is at work when the install is made. The disk refuses it
/// `refused` then. Each operation of the disk takes as long as the other, so some seeds have the
/// flusher and the task that makes the install end one at the same instant.
fn a_replaced_stores_flusher_fails(
    seed: u64,
    refused: Refused,
    means: Means,
    variants: Variants,
) -> Replaced {
    let (mut sim, server, by_hand) = a_slow_disk(seed, 1, 1);
    let mut config = engine_config(Path::new(SERVER_DIR));
    config.background_compaction = false;
    let ended = start_with(&sim, server, variants, config);
    let sock = on_node(&mut sim, by_hand, move |env| async move {
        let sock = env.net().bind(addr(2)).await.unwrap();
        let last = all_but_the_last(&env, &sock, Variants::correct()).await;
        for index in 1..=14 + seed % 5 {
            let behind = (index - 1, (index - 1).min(1));
            let fills = append(behind, vec![entry(1, index, 4096)], 0);
            sock.send(addr(1), fills).await.unwrap();
        }
        sock.send(addr(1), last).await.unwrap();
        sock
    });
    until(&mut sim, server, 0, installed);
    let disk = sim.env(server);
    disk.fs().refuse_next(refused, means);
    let made = sim.trace_len();
    sim.run_steps(1);
    let next = sim.trace_from(made);
    let waited = next.iter().any(|record| flusher_failed(&record.event));
    let mut failed = waited;
    for _ in 0..200_000 {
        if failed || ended.lock().unwrap().is_some() {
            break;
        }
        let from = sim.trace_len();
        sim.run_steps(1);
        let next = sim.trace_from(from);
        failed = next.iter().any(|record| flusher_failed(&record.event));
    }
    let follows = on_node(&mut sim, by_hand, move |env| async move {
        for _ in 0..40 {
            let next = append(AT, vec![entry(TERM, AT.0 + 1, 20)], AT.0);
            sock.send(addr(1), next).await.unwrap();
            let answers = sent_within(&env, &sock, Duration::from_millis(50)).await;
            if answers.iter().any(|m| taken(m) == Some(AT.0 + 1)) {
                return true;
            }
        }
        false
    });
    let ended = ended.lock().unwrap().clone();
    let refuses = |event: &TraceEvent| matches!(event, TraceEvent::RaftRefused { .. });
    let refused = sim.trace().iter().any(|record| refuses(&record.event));
    sim.crash(server);
    sim.restart(server);
    // Where an error ended the start, the next one adopts what is staged.
    let end = if ended.is_none() {
        on_node(&mut sim, server, |env| async move {
            held_in(&env, Path::new(SERVER_DIR)).await
        })
    } else {
        match reopened(&mut sim, server, AT.0) {
            (Found::Whole, _) => End::Installed,
            (_, says) => End::KeysLost(vec![says]),
        }
    };
    Replaced {
        ended,
        failed,
        refused,
        waited,
        follows,
        end,
    }
}

/// The engine of a store that an install has replaced may still be at work, and what it says of
/// itself does not hold for the server on the next store: that goes on, takes entries and has the
/// keys of the snapshot. That is so whether the word comes after the replacement or waits in the
/// inbox when the server comes to it.
///
/// Under `ReplacedEngineWorksOn`, the server before D-303 (#463), the old flusher goes on from flush to
/// flush and meets the refusal in every run. The right server waits for the one flush that is under
/// way. Where that has no operation of the refused kind left, the disk refuses it to the start: the
/// error of the adoption (D-293), or for a read the one of the installed store's open (D-304), ends
/// that. Nothing says that a store is lost, and the next start serves the snapshot.
// D-294: an error of the flusher or of an apply ends the server.
#[test]
fn a_flusher_that_fails_once_its_store_is_replaced_does_not_end_the_server() {
    let as_it_was: Variants = Variant::ReplacedEngineWorksOn.into();
    let right = Variants::correct();
    for (server, variants, least) in [("it was", as_it_was, 100), ("it is", right, 40)] {
        let (mut waited, mut failed, mut late) = (0, 0, 0);
        for seed in 0..20 {
            for (refused, means) in OF_A_FLUSH {
                let after = a_replaced_stores_flusher_fails(seed, refused, means, variants);
                let of = format!("the server as {server}, seed {seed}, {refused:?}");
                assert_eq!(after.end, End::Installed, "{of}");
                waited += usize::from(after.waited);
                if after.failed {
                    failed += 1;
                    assert_eq!(after.ended, None, "{of}: the store before ended it");
                    assert!(after.follows && !after.refused, "{of}: it takes no entry");
                } else {
                    late += 1;
                    let error = after.ended.unwrap_or_default();
                    let of_the_start = if matches!(refused, Refused::Read) {
                        "opening the store's engine: the disk refused"
                    } else {
                        "adopting an installed snapshot: the disk refused"
                    };
                    assert!(error.starts_with(of_the_start), "{of}: {error:?}");
                    assert!(!after.refused, "{of}: its store is not lost");
                }
            }
        }
        println!(
            "the server as {server}: the old flusher failed in {failed} of 100 runs, and in {waited} \
             the word waited in the inbox; {late} times the next start met the refusal"
        );
        assert!(failed >= least, "the old flusher failed in {failed} runs");
        assert!(waited > 0, "the word never came before the replacement");
    }
}

/// What the engine of the old store was doing when the install was made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    Flush,
    Compaction,
    Nothing,
}

/// What the next open finds of a store that an install brought and that the server then used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Found {
    /// The installed store, with all that the server acknowledged behind it.
    Whole,
    /// The installed store, and nothing says that it lacks what the server acknowledged behind it.
    Lacks,
    /// The store from before the install, and nothing says so.
    Old,
    /// The store is refused: the server has to be fed again.
    Refused,
}

/// A server whose store an install replaced, and which then lost its process.
struct Reopened {
    work: Work,
    found: Found,
    /// The last entry that it acknowledged behind the snapshot, or the snapshot's own index.
    told: Index,
    /// How `run` ended before, if it did. Its disk refuses nothing.
    ended: Option<String>,
    /// Whether the server refused the store that it started on.
    refused: bool,
    /// Whether the server waited for the end of what the old engine did.
    retired: bool,
    /// What the open said or found.
    says: String,
}

/// The first thing that the old engine did behind the first `made` records, before the new store
/// was in its place.
fn work_at(sim: &Sim, node: NodeId, made: usize) -> Work {
    let mut compacts = false;
    for (at, record) in sim.trace().iter().enumerate() {
        if record.node != Some(node) {
            continue;
        }
        let now = match &record.event {
            TraceEvent::SstWritten { level, .. } => *level > 0,
            TraceEvent::MemtableFlushed { .. } | TraceEvent::WalSegmentDeleted { .. } => false,
            TraceEvent::CompactionWritten { .. } | TraceEvent::SstDeleted { .. } => true,
            TraceEvent::ManifestWritten { .. } | TraceEvent::CurrentSwitched { .. } => compacts,
            TraceEvent::RaftAdopted { .. } => return Work::Nothing,
            _ => continue,
        };
        if at >= made {
            return if now { Work::Compaction } else { Work::Flush };
        }
        compacts = now;
    }
    Work::Nothing
}

/// Which operation of the old engine takes long, where each other one takes a millisecond.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Long {
    /// The sync of the directory behind its first switch of `CURRENT`. All that this flush has still
    /// to do then is to delete the segments of the log that its table covers.
    Switch,
    /// The creation of its first table.
    Table,
}

/// One operation of the old engine takes `time`: the one of a task that the scheduler polls `step`
/// steps behind the place where `which` can be issued.
#[derive(Clone, Copy, Debug)]
struct Held {
    which: Long,
    step: u64,
    time: Duration,
}

/// A real server that is fed by hand, and whose engine is at work when the install is made.
struct Course {
    sim: Sim,
    server: NodeId,
    /// The last entry that the server has acknowledged, or the snapshot's own index.
    told: Arc<AtomicU64>,
    /// How `run` ended, if it did.
    ended: Arc<Mutex<Option<String>>>,
}

/// The leader by hand has a real server write memtables full with `fills` entries just before it
/// sends the last chunk, so that the engine of the old store is at work when the install is made.
/// Then it has the server take one entry after the other behind the snapshot. The disk refuses
/// nothing, and an operation takes it `most` milliseconds at most.
fn a_course(seed: u64, variants: Variants, fills: u64, most: u64) -> Course {
    let (sim, server, by_hand) = a_slow_disk(seed, 1, most);
    let ended = start(&sim, server, variants);
    fed_by_hand(sim, server, by_hand, ended, fills)
}

/// The leader by hand of [`a_course`] on the node `by_hand`, once `server` has started.
fn fed_by_hand(
    sim: Sim,
    server: NodeId,
    by_hand: NodeId,
    ended: Arc<Mutex<Option<String>>>,
    fills: u64,
) -> Course {
    let told = Arc::new(AtomicU64::new(AT.0));
    let tells = told.clone();
    let env = sim.env(by_hand);
    env.clone().spawn("leader", async move {
        let sock = env.net().bind(addr(2)).await.unwrap();
        let last = all_but_the_last(&env, &sock, Variants::correct()).await;
        for index in 1..=fills {
            let behind = (index - 1, (index - 1).min(1));
            let fill = append(behind, vec![entry(1, index, 4096)], 0);
            sock.send(addr(1), fill).await.unwrap();
        }
        sock.send(addr(1), last).await.unwrap();
        let mut behind = AT;
        loop {
            let next = append(behind, vec![entry(TERM, behind.0 + 1, 20)], AT.0);
            sock.send(addr(1), next).await.unwrap();
            let answers = sent_within(&env, &sock, Duration::from_millis(5)).await;
            if let Some(most) = answers.iter().filter_map(taken).max()
                && most > behind.0
            {
                behind = (most, TERM);
                tells.store(most, Ordering::SeqCst);
            }
        }
    });
    Course {
        sim,
        server,
        told,
        ended,
    }
}

/// [`a_course`] of a server that starts on a store of which its engine finds nothing lost, and which
/// is refused all the same. Something else has written it: its log lacks an entry in the middle, and the
/// number of its incarnation is gone. The log of the engine holds `fills` entries of 4 KiB, none of them
/// in a table, and its replay puts them into one memtable. The store's open writes the number before it
/// finds the hole, and with that write the flusher begins on the memtable.
fn a_refused_course(seed: u64, variants: Variants, fills: u64) -> Course {
    let (mut sim, server, by_hand) = a_slow_disk(seed, 1, 1);
    on_node(&mut sim, server, move |env| async move {
        let config = EngineConfig {
            memtable_bytes: 1 << 20,
            ..engine_config(Path::new(SERVER_DIR))
        };
        let opened = RaftStore::open_dir(env.clone(), config, prefix()).await;
        let (store, _) = opened.unwrap();
        for index in (1..=fills + 1).filter(|index| *index != 2) {
            let append = vec![entry(1, index, 4096)];
            store.persist(&persist(1, append, None)).await.unwrap();
        }
        let engine = store.engine();
        let (least, most, now) = ([0; 1], [0xff; 9], engine.snapshot());
        let all = engine.scan(&least[..]..&most[..], &now).await.unwrap();
        let keys = all.into_iter().map(|(key, _)| key);
        let numbers: Vec<_> = keys.filter(|key| key.ends_with(b"incarnation")).collect();
        assert_eq!(numbers.len(), 1, "a store has one incarnation");
        engine.delete(numbers[0].clone()).await.unwrap();
    });
    sim.crash(server);
    sim.restart(server);
    let ended = start(&sim, server, variants);
    fed_by_hand(sim, server, by_hand, ended, 0)
}

impl Course {
    /// Has the operation that `held` names take its time.
    fn hold(&mut self, held: Held) {
        let usual = Duration::from_millis(1);
        match held.which {
            // The open, the write, the sync and the rename of `CURRENT.tmp` take a millisecond each,
            // and the step that ends the last of them issues the sync of the directory.
            Long::Switch => {
                until(&mut self.sim, self.server, 0, |event| {
                    matches!(event, TraceEvent::ManifestWritten { number: 2, .. })
                });
                self.sim.run_for(usual * 4 - Duration::from_nanos(1));
            }
            Long::Table => until(&mut self.sim, self.server, 0, |event| {
                matches!(event, TraceEvent::MemtableRotated { .. })
            }),
        }
        self.sim.run_steps(held.step);
        self.sim.set_disk_delay(self.server, held.time, held.time);
        self.sim.run_steps(1);
        self.sim.set_disk_delay(self.server, usual, usual);
    }
}

/// How many entries of 4 KiB fill the memtables where one operation of the old engine takes long.
fn fills_of(seed: u64) -> u64 {
    3 + seed % 4
}

/// The step of `which` on a seed, and a time for it that ends once the install is made: for a table
/// about when the adoption lists the directory, for a switch when the new store is in use. A first run of
/// the seed's `course` finds both. It is the same up to there, for the flusher alone waits for that
/// operation.
fn held(seed: u64, which: Long, course: impl Fn(Variants) -> Course) -> Option<Held> {
    for step in 1..=12 {
        let mut course = course(Variants::correct());
        let time = Duration::from_secs(10);
        course.hold(Held { which, step, time });
        let from = course.sim.now();
        course.sim.run_for(Duration::from_millis(12));
        let ends = |event: &TraceEvent| match which {
            Long::Switch => matches!(event, TraceEvent::CurrentSwitched { manifest: 2 }),
            Long::Table => matches!(event, TraceEvent::SstWritten { number: 1, .. }),
        };
        let server = Some(course.server);
        if course
            .sim
            .trace()
            .iter()
            .any(|record| record.node == server && ends(&record.event))
        {
            continue; // The step issued another operation.
        }
        until(&mut course.sim, course.server, 0, installed);
        let more = match which {
            Long::Switch => 100 + seed % 100,
            Long::Table => 4 + seed % 28,
        };
        let time = course.sim.now() - from + Duration::from_millis(more);
        return Some(Held { which, step, time });
    }
    None
}

/// What the next open says of a store that an install brought, and what it finds: `told` is the last
/// entry that the server acknowledged.
fn reopened(sim: &mut Sim, server: NodeId, told: Index) -> (Found, String) {
    on_node(sim, server, move |env| async move {
        let config = EngineConfig {
            quiesce_on_loss: true,
            ..engine_config(Path::new(SERVER_DIR))
        };
        let right = Variants::correct();
        let order = StartOrder::Correct;
        let started = start_store(&env, 1, &config, right, &prefix(), order).await;
        let (store, recovered) = match started {
            Start::Opened {
                store, recovered, ..
            } => (store, recovered),
            Start::Refused(error) | Start::Failed(error) => {
                return (Found::Refused, error.to_string());
            }
        };
        let last = recovered.log.last().map_or(AT.0, |entry| entry.index);
        let (applied, term) = (store.applied(), store.term());
        let says = format!("applied {applied}, last {last}, term {term}, told {told}");
        let mut keys = 0;
        for index in AT.0 - 7..=AT.0 {
            let key = user_key(format!("k{}", index % 8).as_bytes());
            let value = store.engine().get(&key).await.unwrap();
            keys += usize::from(value == Some(Bytes::from(format!("v{index}"))));
        }
        let found = if applied < AT.0 {
            Found::Old
        } else if last < told || term < TERM || keys < 8 {
            Found::Lacks
        } else {
            Found::Whole
        };
        (found, format!("{says}, {keys} of 8 keys"))
    })
}

/// The server of `course`, until its machine loses its `power` or its process alone ends: some time
/// after it has acknowledged an entry behind the snapshot, and after what was `held` is over.
fn a_store_replaced_at_work(
    seed: u64,
    mut course: Course,
    held: Option<Held>,
    power: bool,
) -> Reopened {
    if let Some(held) = held {
        course.hold(held);
    }
    let Course {
        mut sim,
        server,
        told,
        ended,
    } = course;
    until(&mut sim, server, 0, installed);
    let made = sim.trace_len();
    for _ in 0..400 {
        if told.load(Ordering::SeqCst) > AT.0 || ended.lock().unwrap().is_some() {
            break;
        }
        sim.run_for(Duration::from_millis(5));
    }
    sim.run_for(Duration::from_millis(seed * 13 % 90));
    if let Some(held) = held {
        sim.run_for(held.time);
    }
    let (told, ended) = (told.load(Ordering::SeqCst), ended.lock().unwrap().clone());
    let work = work_at(&sim, server, made);
    let trace = sim.trace();
    let own = trace.iter().filter(|record| record.node == Some(server));
    let events: Vec<_> = own.map(|record| &record.event).collect();
    let refused = events
        .iter()
        .take_while(|event| !matches!(event, TraceEvent::RaftAdopted { .. }))
        .any(|event| matches!(event, TraceEvent::RaftRefused { .. }));
    let retired = events
        .iter()
        .any(|event| matches!(event, TraceEvent::EngineRetired { .. }));
    if power {
        sim.crash(server);
    } else {
        sim.kill(server);
    }
    sim.restart(server);
    let (found, says) = reopened(&mut sim, server, told);
    Reopened {
        work,
        found,
        told,
        ended,
        refused,
        retired,
        says,
    }
}

/// Runs `course` for each of `seeds` on the server as it was, and on the right one, which has to have
/// the installed store with all that it acknowledged, and to stay up. What came of the first.
fn beside_the_right_one(
    seeds: std::ops::Range<u64>,
    course: impl Fn(u64, Variants) -> Reopened,
) -> Vec<Reopened> {
    let as_it_was: Variants = Variant::ReplacedEngineWorksOn.into();
    seeds
        .map(|seed| {
            let right = course(seed, Variants::correct());
            let of = format!("seed {seed}, {:?}: {}", right.work, right.says);
            assert_eq!((right.found, right.ended), (Found::Whole, None), "{of}");
            assert!(
                right.told > AT.0,
                "{of}: it took nothing behind the snapshot"
            );
            let was = course(seed, as_it_was);
            assert_eq!(right.refused, was.refused, "{of}: the store before");
            assert!(!was.retired, "{of}: the server as it was waits for nothing");
            // The flush of a refused store's engine is under way until the server waits for it.
            assert!(
                right.retired || !right.refused,
                "{of}: it waited for nothing"
            );
            was
        })
        .collect()
}

/// How many of `runs` meet `what`, printed under `name`.
fn count(runs: &[Reopened], name: &str, what: impl Fn(&Reopened) -> bool) -> usize {
    let count = runs.iter().filter(|run| what(run)).count();
    println!(
        "the server as it was: {name} on {count} of {} seeds",
        runs.len()
    );
    count
}

/// An install replaces a store whose engine is in a flush or in a compaction. The server ends that work
/// before it puts the new store into the directory, and the store is whole afterwards, with all that was
/// acknowledged behind the snapshot. That holds after a loss of power and after the end of the process
/// alone.
///
/// Under `ReplacedEngineWorksOn`, the server before D-303 (#463), the old engine goes on in the directory
/// of the new store. The server refuses that store at its next open, since the manifest in force is the
/// old engine's and lists tables that are gone, or it ends though its disk is sound, since both engines
/// write `CURRENT.tmp` and one takes the other's.
// D-303: the engine that an install replaces.
#[test]
fn a_store_that_an_install_brings_is_whole_whatever_the_old_engine_was_doing() {
    let runs = beside_the_right_one(0..100, |seed, variants| {
        let course = a_course(seed, variants, 1 + seed % 18, 1 + seed % 3);
        a_store_replaced_at_work(seed, course, None, seed % 2 == 0)
    });
    let flushes = count(&runs, "a flush was under way", |run| {
        run.work == Work::Flush
    });
    let compacts = count(&runs, "a compaction was under way", |run| {
        run.work == Work::Compaction
    });
    assert!(flushes > 20 && compacts > 10, "{flushes}, {compacts}");
    let refused = count(&runs, "the store is refused", |run| {
        run.found == Found::Refused
    });
    let ended = count(&runs, "`run` ended on a sound disk", |run| {
        run.ended.is_some()
    });
    assert!(refused > 20 && ended > 0, "{refused}, {ended}");
    let idle = |run: &&Reopened| run.work == Work::Nothing;
    assert!(
        runs.iter()
            .filter(idle)
            .all(|run| run.found == Found::Whole),
        "an engine with nothing to do harms nothing"
    );
}

/// One operation of the old engine takes long, where each other takes a millisecond. The server waits
/// for it, and the installed store is whole.
///
/// The server as it was loses data then and says nothing. Behind a long sync of its switch the old
/// engine deletes segments of the log by their numbers, and the log is the new store's by then: what that
/// acknowledged is gone. Behind a long creation of its first table, one that the adoption does not know of,
/// it switches to a manifest that lists only tables that are there: the store from before the install
/// is in force again.
// D-303: the engine that an install replaces.
#[test]
fn a_long_operation_of_the_old_engine_costs_the_installed_store_nothing() {
    for (which, harm) in [(Long::Switch, Found::Lacks), (Long::Table, Found::Old)] {
        let runs = beside_the_right_one(0..40, |seed, variants| {
            let course = |variants| a_course(seed, variants, fills_of(seed), 1);
            let held = held(seed, which, course).expect("a step issues the operation");
            a_store_replaced_at_work(seed, course(variants), Some(held), seed % 2 == 0)
        });
        let name = format!("{which:?}: the next open finds {harm:?} and says nothing");
        let harmed = count(&runs, &name, |run| run.found == harm);
        assert!(harmed > 1, "{which:?}: {harmed}");
    }
}

/// The engine of a store that is refused can be at work as well. The engine finds nothing lost and
/// opens, and a flush of what its replay has filled is under way when the store itself refuses. A
/// refused engine begins nothing more (D-044), and it ends what it has begun. Here the last sync
/// of that flush lasts until the server has been fed and uses its new store. The server waits for
/// it before the adoption.
///
/// The server as it was does not, and the refused engine deletes segments of the new log. Mostly
/// the next open refuses that log. On a few seeds what the server acknowledged since then is gone,
/// and nothing says so.
///
/// The seeds are fixed, so the two counts are the same in every run. A change of the schedule
/// draws them anew. If one of them is too small then, these seeds reach the course no more, and
/// that is no fault of the server: what it has to do is asserted on each seed.
// D-303: the engine that an install replaces.
#[test]
fn a_long_operation_of_a_refused_stores_engine_costs_the_installed_store_nothing() {
    let runs = beside_the_right_one(0..200, |seed, variants| {
        let course = |variants| a_refused_course(seed, variants, fills_of(seed));
        let held = held(seed, Long::Switch, course).expect("a step issues the operation");
        let run = a_store_replaced_at_work(seed, course(variants), Some(held), seed % 2 == 0);
        assert!(
            run.refused,
            "seed {seed}: the store it started on is not refused"
        );
        run
    });
    let harmed = count(&runs, "a refused store's engine: lacks, silent", |run| {
        run.found == Found::Lacks
    });
    let refused = count(&runs, "a refused store's engine: refused", |run| {
        run.found == Found::Refused
    });
    assert!(
        harmed > 0 && refused > 50,
        "{harmed} silent, {refused} refused"
    );
}

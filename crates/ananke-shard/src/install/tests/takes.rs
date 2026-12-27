//! Two takes of one range's snapshot at one index and term, on the node: what a late answer
//! or a late chunk of the older take's stream does to the newer one's (SHARD.md §5, D-226).
//!
//! Two takes at one index hold the same keys here, but not always the same tables. A
//! checkpoint of spans seals its tables near `sst_bytes` in key order, the range's Raft state
//! first, and that state holds the snapshot record, which names the take's directory. So
//! where the take's number has a digit more, a table can end one key earlier, and the next
//! one begins with that key. A receiver that puts the newer take's table beside the older
//! take's next one has a store that opens and lacks the key between them.
//!
//! Both ends are real `snapshot` tasks over real stores. The wire between them is in the
//! test's hands: it keeps every chunk and every answer of the older stream, and lets one of
//! them arrive at every place of the newer one.

use ananke_raft::store::{PURPOSE_CONFIG, PURPOSE_META, SnapshotRecord};
use ananke_storage::engine::Variant as EngineVariant;

use super::*;

/// Where both takes are: the index and its term.
pub(super) const AT: (Index, Term) = (30, 2);
/// The numbers of the two takes: the second one's directory has a longer name.
pub(super) const TAKES: [u64; 2] = [9, 10];
/// A table is sealed near so many bytes, so a checkpoint here has several.
const SST_BYTES: u64 = 700;
/// The leader's engine directory.
pub(super) const LEADER_DIR: &str = "/leader";
/// How many user keys the range holds.
const KEYS: usize = 24;
/// More rounds than any stream here has messages. One that goes on longer never ends.
const ROUNDS: usize = 120;

/// The range that both nodes hold.
pub(super) fn range() -> RangeDescriptor {
    described(R2, "k0", "k9", 2)
}

/// The user key numbered `i`.
pub(super) fn name(i: usize) -> String {
    format!("k{i:02}")
}

/// A leader's engine at `dir`, with small tables.
pub(super) fn small_tables(dir: &str) -> ananke_storage::EngineConfig {
    let mut config = ananke_storage::EngineConfig::new(PathBuf::from(dir));
    config.sst_bytes = SST_BYTES;
    config
}

/// The receiver's engine, under `engine`.
fn receivers(engine: EngineVariant) -> ananke_storage::EngineConfig {
    let mut config = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
    config.variant = engine;
    config
}

/// Fills a leader's store with the range. The first key's value has `first` bytes, which
/// moves every place behind it where a table can end.
pub(super) async fn fill<E: Environment>(store: &RaftStore<E>, first: usize) {
    let mut batch = ananke_storage::WriteBatch::new();
    batch.put(store.prefix().descriptor_key(), range().encode());
    for i in 0..KEYS {
        let bytes = if i == 0 { first } else { 40 };
        batch.put(key(&name(i)), Bytes::from(vec![b'v'; bytes]));
    }
    store.engine().write(batch, true).await.expect("the keys");
}

/// Takes the range's snapshot at [`AT`] under `dir` as the server's `apply` task does: the
/// record, the checkpoint of the range's spans without its log, and the format's record.
/// The tables, each with its size.
pub(super) async fn take<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    dir: &str,
    take: u64,
) -> Vec<u64> {
    take_at(env, store, dir, AT, take).await
}

/// The same at `at`.
pub(super) async fn take_at<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    dir: &str,
    at: (Index, Term),
    take: u64,
) -> Vec<u64> {
    let dir = Path::new(dir).join(crate::snapshot::version_name(R2, at.0, take));
    let record = SnapshotRecord {
        last_index: at.0,
        last_term: at.1,
        config: Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
        dir: dir.display().to_string(),
        taken: true,
        take,
    };
    store.record_snapshot(&record).await.expect("the record");
    let prefix = store.prefix();
    let spans = [
        prefix.purpose_span(PURPOSE_META),
        prefix.key(PURPOSE_CONFIG, &[])..prefix.span().end,
        range().start..range().end,
    ];
    let spans: Vec<std::ops::Range<&[u8]>> = spans
        .iter()
        .map(|span| &span.start[..]..&span.end[..])
        .collect();
    let info = store.engine().checkpoint_spans(&spans, &dir).await;
    let tables = info.expect("the checkpoint").tables;
    ananke_raft::format::write_checkpoint_record(env, &dir)
        .await
        .expect("the format's record");
    let mut sizes = Vec::new();
    for table in 1..=tables {
        let path = dir.join(format!("{table:06}.sst"));
        let read = OpenOptions::new().read(true);
        let file = env.fs().open(&path, read).await.expect("a table");
        sizes.push(file.size().await.expect("its size"));
    }
    sizes
}

/// Where the tables of the two takes end, for one length of the first key's value.
#[derive(Clone, Debug)]
struct Layout {
    /// Bytes of the first user key's value.
    first: usize,
    /// Whether a table of the two takes ends at another key: it differs by a whole entry
    /// then, and else by the byte that the newer take's record is longer.
    moved: bool,
    /// The tables of the older take and of the newer one, each with its size.
    tables: [Vec<u64>; 2],
}

/// The layouts for a first value of 1 to 80 bytes. The record holds the directory's whole
/// path, so each is under a name as long as the one that [`case`] uses.
fn layouts() -> Vec<Layout> {
    let (found, _) = on_a_node(|env| async move {
        let mut found = Vec::new();
        for first in 1..=80 {
            let dir = format!("/lead{first:02}");
            assert_eq!(dir.len(), LEADER_DIR.len());
            let prefix = KeyPrefix::group(R2.get());
            let (store, _) = RaftStore::open_dir(env.clone(), small_tables(&dir), prefix)
                .await
                .expect("the store opens");
            fill(&store, first).await;
            let older = take(&env, &store, &dir, TAKES[0]).await;
            let newer = take(&env, &store, &dir, TAKES[1]).await;
            let moved = older.len() != newer.len()
                || older.iter().zip(&newer).any(|(a, b)| a.abs_diff(*b) > 40);
            found.push(Layout {
                first,
                moved,
                tables: [older, newer],
            });
        }
        found
    });
    found
}

/// Every message on its way to `socket`.
pub(super) async fn arriving<E: Environment>(env: &E, socket: &Follower<E>) -> Vec<Message> {
    let mut all = Vec::new();
    loop {
        let recv = std::pin::pin!(socket.recv());
        let timer = std::pin::pin!(env.clock().sleep(Duration::from_millis(20)));
        let Either::Left(Ok((_, frame))) = race(env, recv, timer).await else {
            return all;
        };
        let tagged = crate::frame::decode(&frame).expect("a frame").messages;
        all.extend(tagged.into_iter().map(|tagged| tagged.frame.message));
    }
}

/// What arrives late of the older take's stream.
#[derive(Clone, Copy, Debug)]
enum Late {
    /// Its answer number so-and-so, at the leader.
    Answer(usize),
    /// The same, while the newer stream's own answer is lost.
    AnswerAlone(usize),
    /// Its chunk number so-and-so, at the receiver.
    Chunk(usize),
    /// Its chunk number `chunk`, among restarts of the receiver's process.
    Restarts {
        chunk: usize,
        /// What happens, in order: `c` the chunk arrives, `r` the process starts anew over
        /// what is on the disk, `R` the same, and the answers on their way are lost with it,
        /// `x` the first `gone` files of the staging directory are deleted and no more, as by a
        /// process that dies while it empties the directory.
        how: &'static str,
        gone: usize,
    },
    /// Not of the older stream: the newer one's own answer number `answer`, from before the
    /// receiver's process started anew, at the leader `behind` rounds after that. The answer
    /// that was on its way at the restart comes then as well, unless it is `lost`.
    Own {
        answer: usize,
        behind: usize,
        lost: bool,
    },
    /// Several things at several places, drawn from this number: what [`Event`] lists.
    Drawn(u64),
}

/// What [`Late::Drawn`] draws from: up to four of them in front of every fourth round or so.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    /// A chunk of the older stream arrives, its last one included.
    OlderChunk,
    /// An answer to the older stream arrives.
    OlderAnswer,
    /// A chunk of the newer stream that was sent before arrives again.
    OwnChunk,
    /// An answer to the newer stream that was given before arrives again.
    OwnAnswer,
    /// The receiver's process starts anew.
    Restart,
    /// The same, and the answers on their way are lost with it.
    RestartUnheard,
    /// The answers on their way are lost.
    AnswersLost,
    /// The chunks on their way are lost.
    ChunksLost,
}

/// Every [`Event`]. Chunks of the older stream and restarts are twice as likely as the others:
/// an older table comes to lie beside the newer stream's by several of them at one place.
const EVENTS: [Event; 10] = [
    Event::OlderChunk,
    Event::OlderChunk,
    Event::OlderAnswer,
    Event::OwnChunk,
    Event::OwnAnswer,
    Event::Restart,
    Event::Restart,
    Event::RestartUnheard,
    Event::AnswersLost,
    Event::ChunksLost,
];

/// Numbers from a seed, by xorshift.
struct Draws(u64);

impl Draws {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from((self.0 >> 11) % n as u64).expect("below n")
    }
}

/// How the newer take's stream ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum End {
    /// The receiver holds every key that the leader holds.
    Whole,
    /// The receiver installed, and these keys are not there.
    Lost(Vec<String>),
    /// The leader gave the stream up: it takes a fresh snapshot.
    GivenUp,
    /// It still went after [`ROUNDS`] rounds.
    Never,
}

/// What the receiver of a case has of the range.
// D-225: a node that lost its store gets every user range back through a placeholder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Has {
    /// A replica, which the install replaces.
    Replica,
    /// A placeholder, which holds no state: the install makes the replica.
    Placeholder,
}

/// The receiver of a case, its engine under `engine` and its socket at `port`, as its process
/// starts on what the disk holds.
async fn receiver_at<E: Environment>(
    env: &E,
    engine: EngineVariant,
    port: u16,
    has: Has,
) -> (
    Task<E>,
    Arc<RaftStore<E>>,
    Queue<crate::server::Local>,
    Follower<E>,
) {
    let disk = receivers(engine);
    match has {
        Has::Replica => task_at(env, disk, port, R2, &[range()]).await,
        Has::Placeholder => {
            // The engine is opened through another range's store.
            let started = task_at(env, disk, port, R5, &[]).await;
            lock(&started.0.placeholders).insert(R2);
            started
        }
    }
}

/// What a case came to.
#[derive(Clone, Debug)]
struct Outcome {
    /// How many messages of the older stream arrived in time.
    messages: usize,
    /// How the newer one ended.
    end: End,
    /// Whether the receiver installed, for each time that a stream had ended with a table of
    /// the older take under the name of another one of the newer take.
    older: Vec<bool>,
}

/// The whole file at `path`, or `None` where there is none.
async fn bytes_of<E: Environment>(env: &E, path: &Path) -> Option<Bytes> {
    let options = OpenOptions::new().read(true);
    let file = env.fs().open(path, options).await.ok()?;
    let size = usize::try_from(file.size().await.ok()?).ok()?;
    file.read_at(0, size).await.ok()
}

/// Whether the store staged at `staged` holds the newer take's manifest, and beside it a table
/// of the older take, whole, under a name for which the newer take has another one. It compares
/// the files with the leader's two checkpoints, so it says nothing of what an engine makes of
/// them. A whole stream of the older take is no such store: its manifest is its own.
async fn holds_an_older_table<E: Environment>(env: &E, staged: &Path) -> bool {
    let of = |take| crate::snapshot::version_name(R2, AT.0, take);
    let [older, newer] = TAKES.map(|take| Path::new(LEADER_DIR).join(of(take)));
    let (mut newer_manifest, mut older_table) = (false, false);
    for name in env.fs().read_dir(staged).await.unwrap_or_default() {
        let held = bytes_of(env, &staged.join(&name)).await;
        let is_older = held == bytes_of(env, &older.join(&name)).await;
        let is_newer = held == bytes_of(env, &newer.join(&name)).await;
        if name.extension().is_some_and(|kind| kind == "sst") {
            older_table |= held.is_some() && is_older && !is_newer;
        } else if name.to_string_lossy().starts_with("MANIFEST") {
            newer_manifest |= held.is_some() && is_newer && !is_older;
        }
    }
    newer_manifest && older_table
}

/// [`case_on`] with the engine as it stands: how many messages of the older stream arrived in
/// time, and how the newer one ended.
fn case(
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
    late: Option<(Late, usize)>,
) -> (usize, End) {
    let outcome = case_on(EngineVariant::Correct, variants, layout, chunk, late);
    // D-233: the engine refuses an older table, and the stream that comes again can end whole.
    // So the end alone no longer shows that none was staged.
    let older = &outcome.older;
    assert!(
        older.is_empty(),
        "the correct node staged an older table: {late:?}"
    );
    (outcome.messages, outcome.end)
}

/// [`case_of`] a receiver that has a replica of the range.
fn case_on(
    engine: EngineVariant,
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
    late: Option<(Late, usize)>,
) -> Outcome {
    case_of(Has::Replica, engine, variants, layout, chunk, late)
}

/// One case: the older take is streamed until its last chunk, which is lost with every resend
/// of it, so the leader gives the stream up and takes its snapshot anew at the same index.
/// The newer take is streamed, and in front of its round `place` the message `late` arrives.
///
/// The receiver's engine is under `engine`. Where the engine as it stands refused an older
/// table and the leader gives its stream up, the case goes on as the leader's server does: it
/// takes the snapshot once more and streams that, with nothing late.
///
/// Of a placeholder, whose install the task makes by itself, no older table is told.
fn case_of(
    has: Has,
    engine: EngineVariant,
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
    mut late: Option<(Late, usize)>,
) -> Outcome {
    let layout = layout.clone();
    let (ended, _) = on_a_node(move |env| async move {
        let held = [range()];
        let (mut leader, from, _raft, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &held).await;
        let (mut receiver, mut to, _local, mut answered) =
            receiver_at(&env, engine, 7000, has).await;
        let mut port = 7200;
        for task in [&mut leader, &mut receiver] {
            task.variants = variants;
            task.config.snapshot_chunk = chunk;
        }
        fill(&from, layout.first).await;
        let older = take(&env, &from, LEADER_DIR, TAKES[0]).await;
        assert_eq!(older, layout.tables[0]);
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let (mut chunks, mut answers) = (Vec::new(), Vec::new());
        loop {
            let now = arriving(&env, &sent).await;
            assert_eq!(now.len(), 1, "one chunk at a time");
            chunks.extend(now.clone());
            if matches!(now[0], Message::InstallSnapshot { done: true, .. }) {
                break;
            }
            receiver.chunk(R2, asker(FOLLOWER), now[0].clone()).await;
            let now = arriving(&env, &answered).await;
            assert_eq!(now.len(), 1, "one answer to a chunk");
            leader.response(R2, FOLLOWER, now[0].clone()).await;
            answers.extend(now);
        }
        while leader.sending.contains_key(&(R2, FOLLOWER)) {
            env.clock().sleep(leader.chunk_timeout()).await;
            leader.due().await;
            arriving(&env, &sent).await;
        }
        let newer = take(&env, &from, LEADER_DIR, TAKES[1]).await;
        assert_eq!(newer, layout.tables[1]);
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        // The newer stream's own chunks and answers so far, and how many answers there were
        // when the receiver's process started anew.
        let (mut own_chunks, mut own) = (Vec::<Message>::new(), Vec::<Message>::new());
        let mut before = 0;
        let mut draws = Draws(match late {
            Some((Late::Drawn(seed), _)) => (seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15),
            _ => 1,
        });
        let (mut older_tables, mut fresh) = (Vec::new(), false);
        for round in 0..ROUNDS {
            let mut lost = false;
            let mut chunks_lost = false;
            let mut now = Vec::new();
            // The steps of a restart: `r` and `R` of `Late::Restarts`.
            let mut anew = Vec::new();
            match late {
                Some((Late::Answer(i), place)) if place == round => {
                    leader.response(R2, FOLLOWER, answers[i].clone()).await;
                }
                Some((Late::AnswerAlone(i), place)) if place == round => {
                    leader.response(R2, FOLLOWER, answers[i].clone()).await;
                    lost = true;
                }
                Some((Late::Chunk(i), place)) if place == round => {
                    receiver.chunk(R2, asker(FOLLOWER), chunks[i].clone()).await;
                }
                Some((Late::Restarts { chunk, how, .. }, place)) if place == round => {
                    anew = how.chars().map(|step| (step, chunk)).collect();
                }
                Some((Late::Own { lost, .. }, place)) if place == round => {
                    anew = vec![(if lost { 'R' } else { 'r' }, 0)];
                }
                Some((Late::Drawn(_), _)) if draws.below(4) == 0 => {
                    for _ in 0..=draws.below(4) {
                        match EVENTS[draws.below(EVENTS.len())] {
                            Event::OlderChunk => anew.push(('c', draws.below(chunks.len()))),
                            Event::OlderAnswer => {
                                let answer = answers[draws.below(answers.len())].clone();
                                leader.response(R2, FOLLOWER, answer).await;
                            }
                            Event::OwnChunk if !own_chunks.is_empty() => {
                                let chunk = own_chunks[draws.below(own_chunks.len())].clone();
                                receiver.chunk(R2, asker(FOLLOWER), chunk).await;
                            }
                            Event::OwnAnswer if !own.is_empty() => {
                                let answer = own[draws.below(own.len())].clone();
                                leader.response(R2, FOLLOWER, answer).await;
                            }
                            Event::OwnChunk | Event::OwnAnswer => {}
                            Event::Restart => anew.push(('r', 0)),
                            Event::RestartUnheard => anew.push(('R', 0)),
                            Event::AnswersLost => lost = true,
                            Event::ChunksLost => chunks_lost = true,
                        }
                    }
                }
                _ => {}
            }
            for (step, i) in anew {
                if step == 'c' {
                    receiver.chunk(R2, asker(FOLLOWER), chunks[i].clone()).await;
                } else if step == 'x' {
                    let Some((Late::Restarts { gone, .. }, _)) = late else {
                        unreachable!("only a restart deletes files");
                    };
                    let dir = receiver.plan.staging(R2, FOLLOWER);
                    let names = env.fs().read_dir(&dir).await.unwrap_or_default();
                    for name in names.into_iter().take(gone) {
                        let file = dir.join(name);
                        env.fs().remove_file(&file).await.expect("a staged file");
                    }
                } else {
                    let on_the_way = arriving(&env, &answered).await;
                    own.extend(on_the_way.clone());
                    before = own.len();
                    if step == 'r' {
                        now.extend(on_the_way);
                    }
                    // All that the process knew is gone. The disk stays.
                    drop((receiver, to, answered));
                    (receiver, to, _, answered) = receiver_at(&env, engine, port, has).await;
                    receiver.variants = variants;
                    receiver.config.snapshot_chunk = chunk;
                    port += 10;
                }
            }
            let answered_now = arriving(&env, &answered).await;
            own.extend(answered_now.clone());
            now.extend(answered_now);
            if lost {
                now.clear();
            }
            if let Some((Late::Own { answer, behind, .. }, place)) = late
                && round == place + behind
                && answer < before
            {
                now.push(own[answer].clone());
            }
            let mut idle = now.is_empty();
            for answer in now {
                leader.response(R2, FOLLOWER, answer).await;
            }
            for chunk in arriving(&env, &sent).await {
                idle = false;
                own_chunks.push(chunk.clone());
                if chunks_lost {
                    continue;
                }
                receiver.chunk(R2, asker(FOLLOWER), chunk).await;
                // A placeholder's install is made in the task itself, with the last chunk.
                let mut older = false;
                if has == Has::Replica {
                    let waits = receiver.receiving.get(&(R2, FOLLOWER));
                    if waits.is_none_or(|inbound| inbound.pending.is_none()) {
                        continue;
                    }
                    older = holds_an_older_table(&env, &receiver.plan.staging(R2, FOLLOWER)).await;
                    let decided = receiver.env.decision();
                    receiver.finish(R2, FOLLOWER, r2_repair(), decided).await;
                } else if !lock(&receiver.stores).contains_key(&R2) {
                    continue;
                }
                let said = arriving(&env, &answered).await;
                let whole = said.iter().any(|answer| {
                    matches!(
                        answer,
                        Message::InstallSnapshotResponse {
                            status: SnapshotStatus::Installed,
                            ..
                        }
                    )
                });
                if older {
                    older_tables.push(whole);
                }
                if !whole {
                    own.extend(said.clone());
                    for answer in said {
                        leader.response(R2, FOLLOWER, answer).await;
                    }
                    continue;
                }
                let mut missing = Vec::new();
                for i in 0..KEYS {
                    let user = key(&name(i));
                    let theirs = from.engine().get(&user).await.expect("a read");
                    if to.engine().get(&user).await.expect("a read") != theirs {
                        missing.push(name(i));
                    }
                }
                let end = if missing.is_empty() {
                    End::Whole
                } else {
                    End::Lost(missing)
                };
                return Outcome {
                    messages: answers.len(),
                    end,
                    older: older_tables,
                };
            }
            if idle {
                if !leader.sending.contains_key(&(R2, FOLLOWER)) {
                    let refused = engine == EngineVariant::Correct && !older_tables.is_empty();
                    if refused && !fresh {
                        fresh = true;
                        late = None;
                        take(&env, &from, LEADER_DIR, TAKES[1] + 1).await;
                        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
                        continue;
                    }
                    return Outcome {
                        messages: answers.len(),
                        end: End::GivenUp,
                        older: older_tables,
                    };
                }
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
            }
        }
        Outcome {
            messages: answers.len(),
            end: End::Never,
            older: older_tables,
        }
    });
    ended
}

/// Every late message of the older stream at every place of the newer one: what each case came
/// to.
fn every_place(
    engine: EngineVariant,
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
) -> Vec<(String, Outcome)> {
    let nothing_late = case_on(engine, variants, layout, chunk, None);
    assert_eq!(nothing_late.end, End::Whole, "nothing late: {layout:?}");
    let messages = nothing_late.messages;
    let mut all = Vec::new();
    for i in 0..messages {
        // Twice over: where the newer take's first table is the shorter one, the older one's
        // tail stays behind it, the first install is refused, and the stream starts over.
        for place in 0..2 * messages + 4 {
            for late in [Late::Answer(i), Late::AnswerAlone(i), Late::Chunk(i)] {
                let outcome = case_on(engine, variants, layout, chunk, Some((late, place)));
                all.push((format!("{late:?} in front of round {place}"), outcome));
            }
        }
    }
    all
}

/// The three servers that the two tests below run. The correct one. The one before D-226 as it
/// was found: its streams do not say their take, and its engine takes any whole table for the
/// one that the manifest lists. And that server over the engine as it stands, which compares
/// the two (D-233).
fn servers() -> [(NodeVariants, EngineVariant); 3] {
    let before = NodeVariants::of(&[NodeVariant::StreamOfNoTake]);
    [
        (NodeVariants::correct(), EngineVariant::Correct),
        (before, EngineVariant::OpenIgnoresEntry),
        (before, EngineVariant::Correct),
    ]
}

/// How often the receiver installed a store with an older table, and how often it refused one.
fn older_tables(all: &[(String, Outcome)]) -> (usize, usize) {
    let each = || all.iter().flat_map(|(_, outcome)| &outcome.older);
    let installed = each().filter(|installed| **installed).count();
    (installed, each().count() - installed)
}

/// What the engine as it stands makes of the server before D-226. It installs no older table
/// and loses no key, and where it refused one the receiver has the range whole in the end, by
/// the same take's stream or by a fresh one's. How many it refused.
// D-233
fn the_comparison_keeps_every_key(all: &[(String, Outcome)]) -> usize {
    for (which, outcome) in all {
        let lost = matches!(outcome.end, End::Lost(_));
        assert!(!lost, "a key is gone: {which}: {outcome:?}");
        let whole = outcome.older.is_empty() || outcome.end == End::Whole;
        assert!(whole, "refused and never whole: {which}: {outcome:?}");
    }
    let (installed, refused) = older_tables(all);
    assert_eq!(installed, 0, "an older table was installed");
    refused
}

/// That a follower has the snapshot is true whichever take brought it. So the leader's stream
/// ends at an `Installed` that names another take, or none, which is how a server from before
/// D-226 answers.
// D-226: a stream is known by its take as well.
#[test]
fn an_installed_answer_ends_the_stream_whichever_take_it_names() {
    let (ended, _) = on_a_node(|env| async move {
        let (mut leader, from, _raft, _sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
        fill(&from, 1).await;
        take(&env, &from, LEADER_DIR, TAKES[1]).await;
        let mut ended = Vec::new();
        for named in TAKES.map(take_mark).into_iter().chain([0]) {
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            assert!(leader.sending.contains_key(&(R2, FOLLOWER)), "a stream");
            let answer = snapshot::installed(AT.1, (AT.0, AT.1, named));
            leader.response(R2, FOLLOWER, answer).await;
            ended.push(!leader.sending.contains_key(&(R2, FOLLOWER)));
        }
        ended
    });
    assert_eq!(ended, [true; 3]);
}

/// Every other answer that names another take is about another stream, and the leader does
/// nothing at it: it sends no chunk, counts nothing, waits no longer, and does not end its
/// stream. `Overlaps` would end it: the leader would let the follower wait for a minimum
/// election timeout, and begin again from the first byte. Naming the stream's own take it does.
// D-226: a stream is known by its take as well.
#[test]
fn no_refusal_of_another_take_moves_or_ends_a_stream() {
    /// What the leader counts for its stream, when it sends again, and how far it has come.
    fn stands<E: Environment>(
        leader: &Task<E>,
    ) -> Option<(Counted, ananke_env::Instant, (usize, u64))> {
        let out = leader.sending.get(&(R2, FOLLOWER))?;
        Some((out.counted, out.deadline, out.furthest))
    }
    let (seen, _) = on_a_node(|env| async move {
        let (mut leader, from, raft, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
        fill(&from, 1).await;
        take(&env, &from, LEADER_DIR, TAKES[1]).await;
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        arriving(&env, &sent).await;
        let mut seen = Vec::new();
        for number in TAKES {
            let named = (AT.0, AT.1, take_mark(number));
            for answer in [
                snapshot::ack(AT.1, named, Bytes::new(), 0),
                snapshot::start_over(AT.1, named),
                snapshot::waiting(AT.1, named),
                snapshot::overlaps(AT.1, named),
            ] {
                let was = stands(&leader);
                leader.response(R2, FOLLOWER, answer).await;
                let moved = stands(&leader) != was
                    || !arriving(&env, &sent).await.is_empty()
                    || !leader.overlapped.is_empty()
                    || !raft.is_empty();
                seen.push((moved, leader.sending.contains_key(&(R2, FOLLOWER))));
            }
        }
        seen
    });
    // The older take's four answers, and then the four of the take that is streamed.
    let own = [(true, true), (true, true), (true, true), (true, false)];
    assert_eq!(seen, [[(false, true); 4], own].concat());
}

/// A node that starts anew is sent the chunk that is owed to it, from the middle of a file. What
/// came before that chunk is gone with the assembly. The node says so at once, and stages
/// nothing until the stream begins again.
// D-226: an assembly begins with an empty directory.
#[test]
fn a_chunk_from_the_middle_of_a_file_begins_no_assembly() {
    let (seen, _) = on_a_node(|env| async move {
        let (mut receiver, _to, _local, answered) = task_on(&env, R2, &[range()]).await;
        let dir = receiver.plan.staging(R2, FOLLOWER);
        let mut seen = Vec::new();
        for (offset, done) in [(700, false), (700, true), (0, false), (700, false)] {
            let chunk = Message::InstallSnapshot {
                term: AT.1,
                last_index: AT.0,
                last_term: AT.1,
                take: take_mark(TAKES[0]),
                open: Bytes::new(),
                file: Bytes::from_static(b"000001.sst"),
                offset,
                total: 2000,
                done,
                data: Bytes::from(vec![b'x'; 700]),
            };
            receiver.chunk(R2, asker(FOLLOWER), chunk).await;
            let staged = env.fs().read_dir(&dir).await.unwrap_or_default().len();
            for answer in arriving(&env, &answered).await {
                if let Message::InstallSnapshotResponse { status, offset, .. } = answer {
                    seen.push((status, offset, staged));
                }
            }
        }
        seen
    });
    let (restart, more) = (SnapshotStatus::Restart, SnapshotStatus::More);
    // The second one is the stream's last chunk.
    let refused = [(restart, 0, 0); 2];
    assert_eq!(seen[..2], refused);
    assert_eq!(seen[2..], [(more, 700, 1), (more, 1400, 1)]);
}

/// The first chunk of the file `file` in the stream of the take numbered `take`, from a leader at
/// `term`.
fn first_of(term: Term, take: u64, file: &'static str) -> Message {
    Message::InstallSnapshot {
        term,
        last_index: AT.0,
        last_term: AT.1,
        take: take_mark(take),
        open: Bytes::new(),
        file: Bytes::from_static(file.as_bytes()),
        offset: 0,
        total: 2000,
        done: false,
        data: Bytes::from(vec![b'x'; 700]),
    }
}

/// A file of an older stream lies in the staging directory, in each of the ways in which the
/// task does not hold that stream any more. The next assembly begins with its own file alone,
/// and it does not begin at all while a file stays. So it is as well where the chunk that
/// begins it is its stream's last one: a node that starts anew at the end of a stream is sent
/// that chunk, and the install then waits for the `raft` task beside whatever lies there.
// D-226: an assembly begins with an empty directory.
#[test]
fn no_assembly_begins_beside_a_file_of_an_older_stream() {
    let ways = [
        "displaced",
        "abandoned",
        "started anew",
        "nobody listed the directory",
        "cannot be emptied",
    ];
    for (way, last) in ways.iter().flat_map(|way| [(*way, false), (*way, true)]) {
        let ((begun, names), _) = on_a_node(move |env| async move {
            let held = [range()];
            let (mut receiver, to, _local, mut answered) = task_on(&env, R2, &held).await;
            // One slot, and a second sender beside the first.
            receiver.plan = Snapshots::new("/n1", ServerId(1), 1, NodeVariants::correct());
            let spans = vec![to.prefix().span(), range().start..range().end];
            receiver.plan.host(R2, spans);
            let at = receiver.addrs[&FOLLOWER];
            receiver.addrs.insert(ServerId(2), at);
            let dir = receiver.plan.staging(R2, FOLLOWER);
            let older = first_of(2, TAKES[0], "000001.sst");
            receiver.chunk(R2, asker(FOLLOWER), older).await;
            match way {
                "displaced" => {
                    let next = first_of(3, 1, "000001.sst");
                    receiver.chunk(R2, asker(ServerId(2)), next).await;
                    assert_eq!(receiver.plan.meters().displaced, 1);
                }
                "started anew" => {
                    drop((receiver, to, answered));
                    let disk = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
                    (receiver, _, _, answered) = task_at(&env, disk, 7200, R2, &held).await;
                }
                "cannot be emptied" => {
                    // A directory is not removed as a file is.
                    let stays = dir.join("stays");
                    env.fs().create_dir_all(&stays).await.expect("a directory");
                    let newer = first_of(2, TAKES[1], "000002.sst");
                    receiver.chunk(R2, asker(FOLLOWER), newer).await;
                }
                _ => {
                    let decided = receiver.env.decision();
                    receiver.abandon(R2, FOLLOWER, decided).await;
                    if way != "abandoned" {
                        let elsewhere = Path::new("/elsewhere");
                        receiver.stagings = Stagings::found(elsewhere, to.engine());
                    }
                }
            }
            arriving(&env, &answered).await;
            let mut newer = first_of(4, TAKES[1], "000002.sst");
            if let Message::InstallSnapshot { done, .. } = &mut newer {
                *done = last;
            }
            receiver.chunk(R2, asker(FOLLOWER), newer).await;
            let more = arriving(&env, &answered).await.iter().any(|answer| {
                matches!(
                    answer,
                    Message::InstallSnapshotResponse {
                        status: SnapshotStatus::More,
                        ..
                    }
                )
            });
            let inbound = receiver.receiving.get(&(R2, FOLLOWER));
            let installs = inbound.is_some_and(|inbound| inbound.pending.is_some());
            let names = env.fs().read_dir(&dir).await.expect("a directory");
            ((more, installs), names)
        });
        let begins = way != "cannot be emptied";
        let alone = if begins { "000002.sst" } else { "stays" };
        assert_eq!(
            (begun, names),
            (
                (begins && !last, begins && last),
                vec![PathBuf::from(alone)]
            ),
            "{way}, its last chunk: {last}"
        );
    }
}

/// A leader streams two ranges to a node that takes two streams at once, and is gone behind a
/// chunk that starts its assembly over. Nothing is staged then, and both slots are its own. The
/// next leader of the ranges, at a later term, gets both at its first chunks. A node that asks
/// only what is staged leaves it waiting, for as long as the node runs.
// D-226: a slot remembers the term of its leader.
#[test]
fn a_leader_that_is_gone_holds_no_slot_against_the_ranges_next_leader() {
    // What the old leader's last chunks are: from the middle of a file, to a node that has
    // started anew and holds nothing; of a second take at the index of the first; and of a
    // snapshot at another index, for which nodes started over before D-226 as well.
    for last in ["the middle of a file", "a second take", "another index"] {
        let held = NodeVariants::of(&[NodeVariant::AssemblyHeldForDepartedSender]);
        let before = NodeVariants::of(&[NodeVariant::StreamOfNoTake]);
        for variants in [NodeVariants::correct(), held, before] {
            let ((old, new, meters), _) = on_a_node(move |env| async move {
                let (mut receiver, to, _local, answered) = task_on(&env, R2, &[range()]).await;
                // The second range is one that the node has no replica of yet.
                let ranges = [R2, RangeId(5)];
                lock(&receiver.placeholders).insert(ranges[1]);
                receiver.variants = variants;
                receiver.plan = Snapshots::new("/n1", ServerId(1), 2, variants);
                let spans = vec![to.prefix().span(), range().start..range().end];
                receiver.plan.host(R2, spans);
                let at = receiver.addrs[&FOLLOWER];
                receiver.addrs.insert(ServerId(2), at);
                // The chunks of a leader under `StreamOfNoTake` name no take.
                let named = |term, number: u64| {
                    let number = if variants == before { 0 } else { number };
                    first_of(term, number, "000001.sst")
                };
                for range in ranges {
                    let mut chunk = named(2, TAKES[0]);
                    if last != "the middle of a file" {
                        receiver.chunk(range, asker(FOLLOWER), chunk).await;
                        chunk = named(2, TAKES[1]);
                    }
                    if let Message::InstallSnapshot {
                        offset, last_index, ..
                    } = &mut chunk
                    {
                        match last {
                            "the middle of a file" => *offset = 700,
                            "another index" => *last_index += 1,
                            _ => {}
                        }
                    }
                    receiver.chunk(range, asker(FOLLOWER), chunk).await;
                }
                let said = |all: Vec<Message>| -> Vec<SnapshotStatus> {
                    let status = |answer| match answer {
                        Message::InstallSnapshotResponse { status, .. } => Some(status),
                        _ => None,
                    };
                    all.into_iter().filter_map(status).collect()
                };
                let old = said(arriving(&env, &answered).await);
                for range in ranges {
                    receiver.chunk(range, asker(ServerId(2)), named(3, 1)).await;
                }
                let new = said(arriving(&env, &answered).await);
                (old, new, receiver.plan.meters())
            });
            let (more, restart) = (SnapshotStatus::More, SnapshotStatus::Restart);
            let which = format!("{last}, under {variants}");
            // Under `StreamOfNoTake` the node stages the first two kinds of chunk.
            let staged = variants == before && last != "another index";
            let answer = if staged { more } else { restart };
            assert_eq!(old.last(), Some(&answer), "{which}: the old leader");
            let gives_way = variants == NodeVariants::correct() || staged;
            let answers = if gives_way {
                more
            } else {
                SnapshotStatus::Waiting
            };
            assert_eq!(new, [answers; 2], "{which}: the next leader");
            let displaced = if gives_way { 2 } else { 0 };
            assert_eq!(
                (meters.displaced, meters.receiving),
                (displaced, 2),
                "{which}"
            );
        }
    }
}

/// Where nothing can lie, an assembly makes no file operation to find that out: its first chunk
/// takes as long as its second, on a disk whose every operation takes a millisecond.
// D-226: an assembly begins with an empty directory.
#[test]
fn an_assembly_looks_only_where_something_can_lie() {
    let mut config = ananke_env::sim::SimConfig::new(3);
    config.fs.latency_min = Duration::from_millis(1);
    config.fs.latency_max = Duration::from_millis(1);
    let (took, _) = on_a_node_of(config, |env| async move {
        let (mut receiver, _to, _local, _answered) = task_on(&env, R2, &[range()]).await;
        let mut took = Vec::new();
        // The third chunk is of another take. It starts the assembly over, which empties the
        // directory, and the stream begins again with the fourth.
        for (take, file) in [
            (TAKES[0], "000001.sst"),
            (TAKES[0], "000002.sst"),
            (TAKES[1], "000001.sst"),
            (TAKES[1], "000001.sst"),
            (TAKES[1], "000002.sst"),
        ] {
            let before = env.clock().now();
            let chunk = first_of(2, take, file);
            receiver.chunk(R2, asker(FOLLOWER), chunk).await;
            took.push(env.clock().now().duration_since(before));
        }
        took
    });
    assert!(took[1] > Duration::ZERO, "a chunk is written: {took:?}");
    assert_eq!((took[0], took[3]), (took[1], took[4]), "a look: {took:?}");
}

/// An answer to a chunk of another take is no sign of life: the leader gives its stream up
/// after as many resends as with no answer at all.
// D-226: a stream is known by its take as well.
#[test]
fn an_answer_to_another_take_does_not_keep_a_stream_alive() {
    let (rounds, _) = on_a_node(|env| async move {
        let (mut leader, from, _raft, _sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
        fill(&from, 1).await;
        take(&env, &from, LEADER_DIR, TAKES[1]).await;
        let mut rounds = Vec::new();
        for answered in [false, true] {
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            let mut round = 0;
            while leader.sending.contains_key(&(R2, FOLLOWER)) && round < ROUNDS {
                round += 1;
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
                if answered {
                    let named = (AT.0, AT.1, take_mark(TAKES[0]));
                    let answer = snapshot::ack(AT.1, named, Bytes::new(), 0);
                    leader.response(R2, FOLLOWER, answer).await;
                }
            }
            rounds.push(round);
        }
        rounds
    });
    assert!((2..ROUNDS).contains(&rounds[0]), "given up: {rounds:?}");
    assert_eq!(rounds[0], rounds[1], "the other take's answers kept it");
}

/// How many of `wrong` ended so.
fn count(wrong: &[(String, End)], ended: impl Fn(&End) -> bool) -> usize {
    wrong.iter().filter(|(_, end)| ended(end)).count()
}

/// A process that starts anew does not know whose files lie in its staging directories. A late
/// chunk with a whole table of the older take, between two restarts within the newer take's
/// stream, put that table into the newer take's store. An assembly begins with an empty
/// directory now, also after a crash that came while the directory was emptied. The answers on
/// their way at a restart are lost with it in one form of each order, and heard in the other.
// D-226: an assembly begins with an empty directory.
#[test]
fn a_late_chunk_between_two_restarts_costs_the_newer_takes_install_no_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    let mut orders = vec![("c", 0)];
    orders.extend(["R", "RR", "Rc", "cR", "RcR"].map(|how| (how, 0)));
    orders.extend(["r", "rr", "rc", "cr", "rcr", "Rcr", "rcR"].map(|how| (how, 0)));
    for gone in 1..=3 {
        orders.extend(["RxR", "RcxR", "rxr", "rcxr"].map(|how| (how, gone)));
    }
    let mut all = Vec::new();
    for (how, gone) in orders {
        for bytes in [4096, 300] {
            if bytes == 300 && !["RcR", "RcxR", "rcr", "rcxr"].contains(&how) {
                continue;
            }
            let (messages, _) = case(NodeVariants::correct(), moved, bytes, None);
            let (mut cases, mut wrong) = (0, Vec::new());
            // The one behind those is the older stream's last chunk.
            for chunk in 0..=messages {
                for place in 0..2 * messages + 4 {
                    cases += 1;
                    let late = Late::Restarts { chunk, how, gone };
                    let (_, end) = case(NodeVariants::correct(), moved, bytes, Some((late, place)));
                    if end != End::Whole {
                        wrong.push((format!("{late:?} in front of round {place}"), end));
                    }
                }
            }
            println!(
                "TAKES| restarts {how}, {gone} files gone, chunk {bytes}: {cases} cases, {} lost \
                 keys, {} given up, {} never ended; the first three: {:?}",
                count(&wrong, |end| matches!(end, End::Lost(_))),
                count(&wrong, |end| *end == End::GivenUp),
                count(&wrong, |end| *end == End::Never),
                &wrong[..wrong.len().min(3)],
            );
            all.extend(wrong);
        }
    }
    let lost = count(&all, |end| matches!(end, End::Lost(_)));
    assert_eq!(lost, 0, "a key is gone: {all:?}");
    assert!(all.is_empty(), "a stream that did not end whole: {all:?}");
}

/// The same on a node that has only a placeholder of the range, as a node that lost its store has
/// of every user range (D-225): it stages the stream before it has a replica, and the install
/// makes one.
// D-226: an assembly begins with an empty directory.
#[test]
fn a_late_chunk_between_two_restarts_costs_a_placeholders_install_no_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    // The engine is the one from before D-233, which takes any whole table for the one listed. So
    // a key is gone where an older table was staged, and no refusal hides it.
    let ended = |late| {
        let (engine, correct) = (EngineVariant::OpenIgnoresEntry, NodeVariants::correct());
        let outcome = case_of(Has::Placeholder, engine, correct, moved, 4096, late);
        (outcome.messages, outcome.end)
    };
    let (messages, end) = ended(None);
    assert_eq!(end, End::Whole, "the stream alone");
    let mut wrong = Vec::new();
    for how in ["RcR", "rcr"] {
        // The one behind those that arrived in time is the older stream's last chunk.
        for chunk in 0..=messages {
            for place in 0..2 * messages + 4 {
                let late = Late::Restarts {
                    chunk,
                    how,
                    gone: 0,
                };
                let (_, end) = ended(Some((late, place)));
                if end != End::Whole {
                    wrong.push((format!("{late:?} in front of round {place}"), end));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// What the receiver answered before its process started anew is no longer true of its
/// directory. Such an answer, late or twice, sends the leader to a place in the middle of the
/// stream, and the assembly that has begun again gets no chunk for the files before that place.
/// The install finds that they are missing, and no store is opened without them.
// D-226: an assembly begins with an empty directory.
#[test]
fn an_answer_from_before_a_restart_costs_the_install_no_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    let mut all = Vec::new();
    for bytes in [4096, 300] {
        let (messages, _) = case(NodeVariants::correct(), moved, bytes, None);
        for lost in [false, true] {
            let (mut cases, mut wrong) = (0, Vec::new());
            for place in 1..=messages + 1 {
                for answer in 0..place {
                    for behind in 0..2 * messages + 4 {
                        cases += 1;
                        let late = Late::Own {
                            answer,
                            behind,
                            lost,
                        };
                        let (_, end) =
                            case(NodeVariants::correct(), moved, bytes, Some((late, place)));
                        if end != End::Whole {
                            wrong.push((format!("{late:?}, restarted at round {place}"), end));
                        }
                    }
                }
            }
            println!(
                "TAKES| own answers, chunk {bytes}, the one on its way lost: {lost}: {cases} \
                 cases, {} lost keys, {} given up, {} never ended; the first three: {:?}",
                count(&wrong, |end| matches!(end, End::Lost(_))),
                count(&wrong, |end| *end == End::GivenUp),
                count(&wrong, |end| *end == End::Never),
                &wrong[..wrong.len().min(3)],
            );
            all.extend(wrong);
        }
    }
    all.retain(|(_, end)| *end != End::GivenUp);
    assert!(all.is_empty(), "a key is gone, or no end: {all:?}");
}

/// Orders that nobody wrote down: late chunks and answers of both streams, restarts, losses,
/// several of them within one stream, drawn from a seed. Whatever comes, a store that is
/// installed holds every key. Under the variant that knows a stream by its index and term alone,
/// the same draws lose keys, where the engine takes any whole table for the one listed. The
/// engine as it stands refuses each older table, and no draw loses a key.
// D-226: a stream is known by its take as well, and begins with an empty directory.
// D-233: the variant as it was found, and what the comparison makes of it.
#[test]
fn no_drawn_order_of_late_messages_and_restarts_installs_a_store_without_a_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    let [correct, found, compared] = servers();
    let (mut lost_by_the_variant, mut refused_by_the_comparison) = (0, 0);
    for (bytes, seeds) in [(4096, 6000), (300, 1000)] {
        for server in [correct, found, compared] {
            let mut ends = Vec::new();
            for seed in 0..seeds {
                let late = Late::Drawn(seed);
                let outcome = case_on(server.1, server.0, moved, bytes, Some((late, 0)));
                ends.push((format!("{late:?}"), outcome));
            }
            let (installed, refused) = older_tables(&ends);
            if server == compared {
                refused_by_the_comparison += the_comparison_keeps_every_key(&ends);
            }
            let mut ends: Vec<(String, End)> = ends.into_iter().map(|(d, o)| (d, o.end)).collect();
            let whole = count(&ends, |end| *end == End::Whole);
            let lost = count(&ends, |end| matches!(end, End::Lost(_)));
            let never = count(&ends, |end| *end == End::Never);
            ends.retain(|(_, end)| matches!(end, End::Lost(_) | End::Never));
            println!(
                "TAKES| drawn, chunk {bytes}, {server:?}: {seeds} cases, {whole} whole, {lost} \
                 lost keys, {never} never ended, {installed} older tables installed, {refused} \
                 refused; the first three: {:?}",
                &ends[..ends.len().min(3)],
            );
            if server == found {
                lost_by_the_variant += lost;
            } else {
                assert!(ends.is_empty(), "{server:?}: {ends:?}");
                assert!(whole > 0, "no stream of {seeds} was installed");
            }
            if server == correct {
                assert_eq!(
                    installed + refused,
                    0,
                    "the correct node staged an older table"
                );
            }
        }
    }
    assert!(lost_by_the_variant > 0, "the variant lost no key");
    assert!(refused_by_the_comparison > 0, "no older table was refused");
}

/// The same with one late message of the older stream, at every place of the newer one. The
/// server before D-226 as it was found installs an older table and lacks a key. Over the engine
/// as it stands the same server refuses the table, and has the range whole in the end.
// D-226: a stream is known by its take as well.
// D-233: the variant as it was found, and what the comparison makes of it.
#[test]
fn a_late_message_of_an_older_takes_stream_costs_the_newer_takes_install_no_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved);
    let same = layouts.iter().find(|layout| !layout.moved);
    let (Some(moved), Some(same)) = (moved, same) else {
        panic!("no layout of each kind: {layouts:?}");
    };
    println!("TAKES| another boundary: {moved:?}; the same: {same:?}");
    let [correct, found, compared] = servers();
    let (mut lost_by_the_variant, mut refused_by_the_comparison) = (0, 0);
    for (layout, chunk) in [(moved, 4096), (moved, 300), (same, 4096), (same, 300)] {
        let mut given_up_as_found = Vec::new();
        for server in [correct, found, compared] {
            let all = every_place(server.1, server.0, layout, chunk);
            let cases = all.len();
            let (installed, refused) = older_tables(&all);
            if server == compared {
                refused_by_the_comparison += the_comparison_keeps_every_key(&all);
            }
            let mut wrong: Vec<(String, End)> = all.into_iter().map(|(d, o)| (d, o.end)).collect();
            wrong.retain(|(_, end)| *end != End::Whole);
            let lost = count(&wrong, |end| matches!(end, End::Lost(_)));
            println!(
                "TAKES| boundary moved: {}, chunk {chunk}, {server:?}: {cases} cases, {lost} \
                 lost keys, {} given up, {} never ended, {installed} older tables installed, \
                 {refused} refused; the first ten: {:?}",
                layout.moved,
                count(&wrong, |end| *end == End::GivenUp),
                count(&wrong, |end| *end == End::Never),
                &wrong[..wrong.len().min(10)],
            );
            if server == found {
                given_up_as_found.clone_from(&wrong);
                given_up_as_found.retain(|(_, end)| *end == End::GivenUp);
            }
            if server == found && layout.moved {
                lost_by_the_variant += lost;
            } else if server == found {
                assert_eq!(lost, 0, "one layout, and a key is gone: {wrong:?}");
            } else if server == compared {
                // The leader gives up where it did as found, and nowhere else: there an older
                // table's end stays behind a shorter one, which is no whole table.
                assert_eq!(wrong, given_up_as_found, "{server:?}");
            } else {
                assert!(wrong.is_empty(), "{server:?}: {wrong:?}");
                assert_eq!(
                    installed + refused,
                    0,
                    "the correct node staged an older table"
                );
            }
        }
    }
    assert!(lost_by_the_variant > 0, "the variant lost no key");
    assert!(refused_by_the_comparison > 0, "no older table was refused");
}

/// One stream of the older take as a leader sends it, each chunk and its answer in the test's
/// hands. The two counters are those that a leader ends a stream by.
// D-238
struct Fed {
    sender: Sender,
    counted: Counted,
    /// The bytes of a chunk.
    bytes: usize,
}

impl Fed {
    /// The stream's first chunk is outstanding. The leader's store is made here, too.
    async fn open<E: Environment>(env: &E) -> Self {
        let prefix = KeyPrefix::group(R2.get());
        let (store, _) = RaftStore::open_dir(env.clone(), small_tables(LEADER_DIR), prefix)
            .await
            .expect("the store opens");
        fill(&store, 1).await;
        take(env, &store, LEADER_DIR, TAKES[0]).await;
        Self {
            sender: Self::sender(env).await,
            counted: Counted::default(),
            bytes: 700,
        }
    }

    /// The take's sender, at the stream's first byte.
    async fn sender<E: Environment>(env: &E) -> Sender {
        let dir = Path::new(LEADER_DIR).join(crate::snapshot::version_name(R2, AT.0, TAKES[0]));
        let sender = Sender::open(env, &dir, ServerId(1), AT.0, AT.1, 2).await;
        sender.expect("the take opens").of_take(TAKES[0])
    }

    /// Every chunk of the stream, in its order.
    async fn chunks<E: Environment>(&self, env: &E) -> Vec<Message> {
        let mut sender = Self::sender(env).await;
        let mut chunks = Vec::new();
        loop {
            let chunk = sender.chunk(env, self.bytes).await.expect("a chunk");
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

    /// Sends the chunk outstanding to `receiver` and does with the answer what a leader does.
    /// Whether that was the stream's last chunk, and the step that its answer asked for. `spoilt`
    /// gives a last chunk a file name that is no path, so that it cannot be written.
    async fn step<E: Environment>(
        &mut self,
        env: &E,
        (receiver, answered): (&mut Task<E>, &Follower<E>),
        spoilt: bool,
    ) -> (bool, Step) {
        let mut chunk = self.sender.chunk(env, self.bytes).await.expect("a chunk");
        let mut last = false;
        if let Message::InstallSnapshot { file, done, .. } = &mut chunk {
            last = *done;
            if last && spoilt {
                *file = Bytes::from_static(b"\xff");
            }
        }
        let answers = Self::answers(env, (receiver, answered), chunk).await;
        (last, self.hears(&answers))
    }

    /// Gives `chunk` to `receiver`, which finishes the install that it completes, as the node's
    /// `raft` task has it do. What it answers.
    async fn answers<E: Environment>(
        env: &E,
        (receiver, answered): (&mut Task<E>, &Follower<E>),
        chunk: Message,
    ) -> Vec<Message> {
        receiver.chunk(R2, asker(FOLLOWER), chunk).await;
        let waits = receiver.receiving.get(&(R2, FOLLOWER));
        if waits.is_some_and(|inbound| inbound.pending.is_some()) {
            let decided = receiver.env.decision();
            receiver.finish(R2, FOLLOWER, r2_repair(), decided).await;
        }
        arriving(env, answered).await
    }

    /// Does with the answer to one chunk what a leader does. The step that it asked for.
    fn hears(&mut self, answers: &[Message]) -> Step {
        let [
            Message::InstallSnapshotResponse {
                status,
                file,
                offset,
                ..
            },
        ] = answers
        else {
            panic!("one answer to one chunk: {answers:?}");
        };
        let step = step_for(*status, self.counted.restarts, NodeVariants::correct());
        self.counted = booked(step, self.counted);
        match step {
            Step::Resume => {
                self.sender.on_more(file, *offset);
            }
            Step::Restart => self.sender.restart(),
            _ => {}
        }
        step
    }

    /// Goes on until the stream's last chunk has its answer. The steps on the way, that one last.
    async fn go_on_to_its_last_chunk<E: Environment>(
        &mut self,
        env: &E,
        (receiver, answered): (&mut Task<E>, &Follower<E>),
        spoilt: bool,
    ) -> Vec<Step> {
        let mut steps = Vec::new();
        for _ in 0..ROUNDS {
            let (last, step) = self.step(env, (&mut *receiver, answered), spoilt).await;
            steps.push(step);
            if last {
                return steps;
            }
        }
        panic!("the stream has no end: {steps:?}");
    }
}

/// Where the receiver's store of the range is, and how many of its keys it has.
// D-238
async fn installed<E: Environment>(receiver: &Task<E>) -> Option<(Index, usize)> {
    let store = lock(&receiver.stores).get(&R2).cloned()?;
    let mut keys = 0;
    for i in 0..KEYS {
        let value = store.engine().get(&key(&name(i))).await.expect("a read");
        keys += usize::from(value.is_some());
    }
    Some((store.applied(), keys))
}

/// The last chunk of a stream cannot be written, and the follower has the leader start over. It
/// then takes the stream as one that it has nothing of. It says `Installed` once it has installed
/// the snapshot, and not before. The node before said it to the next chunk, with nothing there,
/// and to the first chunk of every later stream of that snapshot.
// D-238: a last chunk that could not be written completes nothing (#393).
#[test]
fn a_stream_whose_last_chunk_cannot_be_written_is_not_installed_before_it_is_sent_again() {
    on_a_node(|env| async move {
        let (mut receiver, _store, _local, answered) =
            receiver_at(&env, EngineVariant::Correct, 7000, Has::Placeholder).await;
        let mut fed = Fed::open(&env).await;
        let mut steps = fed
            .go_on_to_its_last_chunk(&env, (&mut receiver, &answered), true)
            .await;
        assert_eq!(steps.pop(), Some(Step::Restart), "the last chunk");
        let chunks = steps.len();
        assert!(chunks > 2, "a stream of several chunks: {steps:?}");
        assert_eq!(steps, vec![Step::Resume; chunks], "every chunk before it");
        assert_eq!(installed(&receiver).await, None);

        let mut again = fed
            .go_on_to_its_last_chunk(&env, (&mut receiver, &answered), false)
            .await;
        assert_eq!(again.pop(), Some(Step::Done), "the last chunk, sent again");
        assert_eq!(again, vec![Step::Resume; chunks], "every chunk before that");
        assert_eq!(installed(&receiver).await, Some((AT.0, KEYS)));
    });
}

/// A chunk of a stream that comes ahead of the others, at a receiver that holds no assembly.
#[derive(Clone, Copy, Debug)]
struct Ahead {
    has: Has,
    /// The bytes of a chunk.
    bytes: usize,
    /// Which chunk of the stream it is, from 0.
    late: usize,
    /// How many chunks of the stream the receiver took before its process started anew.
    taken: usize,
    /// Whether the leader hears the answer to the chunk that came ahead.
    heard: bool,
}

/// How the stream ends, and how many restarts its leader has counted by then. The leader goes on
/// from where it was, whatever came ahead.
fn ahead(case: Ahead) -> (End, u32) {
    let (ended, _) = on_a_node(move |env| async move {
        let (mut receiver, mut store, _, mut answered) =
            receiver_at(&env, EngineVariant::Correct, 7000, case.has).await;
        let mut fed = Fed::open(&env).await;
        fed.bytes = case.bytes;
        let chunk = fed.chunks(&env).await[case.late].clone();
        for _ in 0..case.taken {
            let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
            assert_eq!(step, Step::Resume, "{case:?}: the pass before");
        }
        if case.taken > 0 {
            drop((receiver, store, answered));
            (receiver, store, _, answered) =
                receiver_at(&env, EngineVariant::Correct, 7010, case.has).await;
        }
        assert!(receiver.receiving.is_empty(), "{case:?}: an assembly");
        let answers = Fed::answers(&env, (&mut receiver, &answered), chunk).await;
        if case.heard {
            fed.hears(&answers);
        }
        let mut end = End::Never;
        for _ in 0..ROUNDS {
            match fed.step(&env, (&mut receiver, &answered), false).await.1 {
                Step::Resume | Step::Restart => {}
                Step::Done => {
                    let whole = installed(&receiver).await == Some((AT.0, KEYS));
                    end = if whole {
                        End::Whole
                    } else {
                        End::Lost(Vec::new())
                    };
                    break;
                }
                _ => {
                    end = End::GivenUp;
                    break;
                }
            }
        }
        drop(store);
        (end, fed.counted.restarts)
    });
    ended
}

/// Every later file of a stream comes first, once, at a node that holds no assembly: at the
/// stream's beginning, and at every place where the node's process can have started anew. The
/// node begins an assembly with the first byte of any file, so it goes on without the files
/// before that one. The stream still ends installed, within the restarts that its leader allows.
// D-254: the one-group server goes round in a circle there, and begins only with the first file.
#[test]
fn a_file_that_comes_ahead_does_not_keep_a_nodes_stream_from_its_end() {
    for has in [Has::Replica, Has::Placeholder] {
        for bytes in [700, 4096] {
            let (places, _) = on_a_node(move |env| async move {
                let mut fed = Fed::open(&env).await;
                fed.bytes = bytes;
                let chunks = fed.chunks(&env).await;
                let begins =
                    |chunk: &Message| matches!(chunk, Message::InstallSnapshot { offset: 0, .. });
                chunks.iter().map(begins).collect::<Vec<bool>>()
            });
            let mut counted = [0; 3];
            let mut wrong = Vec::new();
            for late in (1..places.len()).filter(|&late| places[late]) {
                for taken in 0..places.len() {
                    for heard in [true, false] {
                        let case = Ahead {
                            has,
                            bytes,
                            late,
                            taken,
                            heard,
                        };
                        let (end, restarts) = ahead(case);
                        if end == End::Whole {
                            counted[restarts as usize] += 1;
                        } else {
                            wrong.push((case, end, restarts));
                        }
                    }
                }
            }
            println!(
                "TAKES| a later file first, {has:?}, {bytes} bytes a chunk, {} chunks: {counted:?} \
                 ended whole with no restart, one and two; {} did not: {:?}",
                places.len(),
                wrong.len(),
                &wrong[..wrong.len().min(6)],
            );
            assert!(wrong.is_empty(), "{:?}", wrong[0]);
            assert!(counted.iter().sum::<u32>() > 0, "no later file came first");
        }
    }
}

mod offices;
mod slots;

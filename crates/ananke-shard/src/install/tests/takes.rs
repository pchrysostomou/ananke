//! Two takes of one range's snapshot at one index and term, on the node: what a late answer
//! or a late chunk of the older take's stream does to the newer one's (SHARD.md §5, D-NNN).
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

use super::*;

/// Where both takes are: the index and its term.
const AT: (Index, Term) = (30, 2);
/// The numbers of the two takes: the second one's directory has a longer name.
const TAKES: [u64; 2] = [9, 10];
/// A table is sealed near so many bytes, so a checkpoint here has several.
const SST_BYTES: u64 = 700;
/// The leader's engine directory.
const LEADER_DIR: &str = "/leader";
/// How many user keys the range holds.
const KEYS: usize = 24;
/// More rounds than any stream here has messages. One that goes on longer never ends.
const ROUNDS: usize = 120;

/// The range that both nodes hold.
fn range() -> RangeDescriptor {
    described(R2, "k0", "k9", 2)
}

/// The user key numbered `i`.
fn name(i: usize) -> String {
    format!("k{i:02}")
}

/// A leader's engine at `dir`, with small tables.
fn small_tables(dir: &str) -> ananke_storage::EngineConfig {
    let mut config = ananke_storage::EngineConfig::new(PathBuf::from(dir));
    config.sst_bytes = SST_BYTES;
    config
}

/// Fills a leader's store with the range. The first key's value has `first` bytes, which
/// moves every place behind it where a table can end.
async fn fill<E: Environment>(store: &RaftStore<E>, first: usize) {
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
async fn take<E: Environment>(env: &E, store: &RaftStore<E>, dir: &str, take: u64) -> Vec<u64> {
    let dir = Path::new(dir).join(crate::snapshot::version_name(R2, AT.0, take));
    let record = SnapshotRecord {
        last_index: AT.0,
        last_term: AT.1,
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
async fn arriving<E: Environment>(env: &E, socket: &Follower<E>) -> Vec<Message> {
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

/// One case: the older take is streamed until its last chunk, which is lost with every resend
/// of it, so the leader gives the stream up and takes its snapshot anew at the same index.
/// The newer take is streamed, and in front of its round `place` the message `late` arrives.
/// How many messages of the older stream arrived in time, and how the newer one ended.
fn case(
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
    late: Option<(Late, usize)>,
) -> (usize, End) {
    let layout = layout.clone();
    let (ended, _) = on_a_node(move |env| async move {
        let held = [range()];
        let (mut leader, from, _raft, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &held).await;
        let (mut receiver, mut to, _local, mut answered) = task_on(&env, R2, &held).await;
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
            receiver.chunk(R2, FOLLOWER, now[0].clone()).await;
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
                    receiver.chunk(R2, FOLLOWER, chunks[i].clone()).await;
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
                                receiver.chunk(R2, FOLLOWER, chunk).await;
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
                    receiver.chunk(R2, FOLLOWER, chunks[i].clone()).await;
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
                    let disk = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
                    (receiver, to, _, answered) = task_at(&env, disk, port, R2, &held).await;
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
                receiver.chunk(R2, FOLLOWER, chunk).await;
                let waits = receiver.receiving.get(&(R2, FOLLOWER));
                if waits.is_none_or(|inbound| inbound.pending.is_none()) {
                    continue;
                }
                let decided = receiver.env.decision();
                receiver.finish(R2, FOLLOWER, r2_repair(), decided).await;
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
                return (answers.len(), end);
            }
            if idle {
                if !leader.sending.contains_key(&(R2, FOLLOWER)) {
                    return (answers.len(), End::GivenUp);
                }
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
            }
        }
        (answers.len(), End::Never)
    });
    ended
}

/// Every late message of the older stream at every place of the newer one: the cases, and
/// those that did not end whole.
fn every_place(
    variants: NodeVariants,
    layout: &Layout,
    chunk: usize,
) -> (usize, Vec<(String, End)>) {
    let (messages, end) = case(variants, layout, chunk, None);
    assert_eq!(end, End::Whole, "nothing late: {layout:?}");
    let mut wrong = Vec::new();
    let mut cases = 0;
    for i in 0..messages {
        // Twice over: where the newer take's first table is the shorter one, the older one's
        // tail stays behind it, the first install is refused, and the stream starts over.
        for place in 0..2 * messages + 4 {
            for late in [Late::Answer(i), Late::AnswerAlone(i), Late::Chunk(i)] {
                cases += 1;
                let (_, end) = case(variants, layout, chunk, Some((late, place)));
                if end != End::Whole {
                    wrong.push((format!("{late:?} in front of round {place}"), end));
                }
            }
        }
    }
    (cases, wrong)
}

/// That a follower has the snapshot is true whichever take brought it. So the leader's stream
/// ends at an `Installed` that names another take, or none, which is how a server from before
/// D-NNN answers.
// D-NNN: a stream is known by its take as well.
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
// D-NNN: a stream is known by its take as well.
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
// D-NNN: an assembly begins with an empty directory.
#[test]
fn a_chunk_from_the_middle_of_a_file_begins_no_assembly() {
    let (seen, _) = on_a_node(|env| async move {
        let (mut receiver, _to, _local, answered) = task_on(&env, R2, &[range()]).await;
        let dir = receiver.plan.staging(R2, FOLLOWER);
        let mut seen = Vec::new();
        for offset in [700, 0, 700] {
            let chunk = Message::InstallSnapshot {
                term: AT.1,
                last_index: AT.0,
                last_term: AT.1,
                take: take_mark(TAKES[0]),
                file: Bytes::from_static(b"000001.sst"),
                offset,
                total: 2000,
                done: false,
                data: Bytes::from(vec![b'x'; 700]),
            };
            receiver.chunk(R2, FOLLOWER, chunk).await;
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
    assert_eq!(seen, [(restart, 0, 0), (more, 700, 1), (more, 1400, 1)]);
}

/// The first chunk of the file `file` in the stream of the take numbered `take`, from a leader at
/// `term`.
fn first_of(term: Term, take: u64, file: &'static str) -> Message {
    Message::InstallSnapshot {
        term,
        last_index: AT.0,
        last_term: AT.1,
        take: take_mark(take),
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
// D-NNN: an assembly begins with an empty directory.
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
            receiver.chunk(R2, FOLLOWER, older).await;
            match way {
                "displaced" => {
                    let next = first_of(3, 1, "000001.sst");
                    receiver.chunk(R2, ServerId(2), next).await;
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
                    receiver.chunk(R2, FOLLOWER, newer).await;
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
            receiver.chunk(R2, FOLLOWER, newer).await;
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
// D-NNN: a slot remembers the term of its leader.
#[test]
fn a_leader_that_is_gone_holds_no_slot_against_the_ranges_next_leader() {
    // What the old leader's last chunks are: from the middle of a file, to a node that has
    // started anew and holds nothing; of a second take at the index of the first; and of a
    // snapshot at another index, for which nodes started over before D-NNN as well.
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
                        receiver.chunk(range, FOLLOWER, chunk).await;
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
                    receiver.chunk(range, FOLLOWER, chunk).await;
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
                    receiver.chunk(range, ServerId(2), named(3, 1)).await;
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
// D-NNN: an assembly begins with an empty directory.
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
            receiver.chunk(R2, FOLLOWER, chunk).await;
            took.push(env.clock().now().duration_since(before));
        }
        took
    });
    assert!(took[1] > Duration::ZERO, "a chunk is written: {took:?}");
    assert_eq!((took[0], took[3]), (took[1], took[4]), "a look: {took:?}");
}

/// An answer to a chunk of another take is no sign of life: the leader gives its stream up
/// after as many resends as with no answer at all.
// D-NNN: a stream is known by its take as well.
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
// D-NNN: an assembly begins with an empty directory.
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

/// What the receiver answered before its process started anew is no longer true of its
/// directory. Such an answer, late or twice, sends the leader to a place in the middle of the
/// stream, and the assembly that has begun again gets no chunk for the files before that place.
/// The install finds that they are missing, and no store is opened without them.
// D-NNN: an assembly begins with an empty directory.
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
/// the same draws lose keys.
// D-NNN: a stream is known by its take as well, and begins with an empty directory.
#[test]
fn no_drawn_order_of_late_messages_and_restarts_installs_a_store_without_a_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    let before = NodeVariants::of(&[NodeVariant::StreamOfNoTake]);
    let mut lost_by_the_variant = 0;
    for (bytes, seeds) in [(4096, 6000), (300, 1000)] {
        for variants in [NodeVariants::correct(), before] {
            let mut ends = Vec::new();
            for seed in 0..seeds {
                let late = Late::Drawn(seed);
                let (_, end) = case(variants, moved, bytes, Some((late, 0)));
                ends.push((format!("{late:?}"), end));
            }
            let whole = count(&ends, |end| *end == End::Whole);
            let lost = count(&ends, |end| matches!(end, End::Lost(_)));
            let never = count(&ends, |end| *end == End::Never);
            ends.retain(|(_, end)| matches!(end, End::Lost(_) | End::Never));
            println!(
                "TAKES| drawn, chunk {bytes}, before the rule: {}: {seeds} cases, {whole} whole, \
                 {lost} lost keys, {never} never ended; the first three: {:?}",
                variants == before,
                &ends[..ends.len().min(3)],
            );
            if variants == before {
                lost_by_the_variant += lost;
            } else {
                assert!(ends.is_empty(), "the correct node: {ends:?}");
                assert!(whole > 0, "no stream of {seeds} was installed");
            }
        }
    }
    assert!(lost_by_the_variant > 0, "the variant lost no key");
}

#[test]
fn a_late_message_of_an_older_takes_stream_costs_the_newer_takes_install_no_key() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved);
    let same = layouts.iter().find(|layout| !layout.moved);
    let (Some(moved), Some(same)) = (moved, same) else {
        panic!("no layout of each kind: {layouts:?}");
    };
    println!("TAKES| another boundary: {moved:?}; the same: {same:?}");
    let before = NodeVariants::of(&[NodeVariant::StreamOfNoTake]);
    let mut lost_by_the_variant = 0;
    for (layout, chunk) in [(moved, 4096), (moved, 300), (same, 4096), (same, 300)] {
        for variants in [NodeVariants::correct(), before] {
            let (cases, wrong) = every_place(variants, layout, chunk);
            let lost = count(&wrong, |end| matches!(end, End::Lost(_)));
            println!(
                "TAKES| boundary moved: {}, chunk {chunk}, before the rule: {}: {cases} cases, \
                 {lost} lost keys, {} given up, {} never ended; the first ten: {:?}",
                layout.moved,
                variants == before,
                count(&wrong, |end| *end == End::GivenUp),
                count(&wrong, |end| *end == End::Never),
                &wrong[..wrong.len().min(10)],
            );
            if variants == before {
                if layout.moved {
                    lost_by_the_variant += lost;
                } else {
                    assert_eq!(lost, 0, "one layout, and a key is gone: {wrong:?}");
                }
            } else {
                assert!(wrong.is_empty(), "the correct node: {wrong:?}");
            }
        }
    }
    assert!(lost_by_the_variant > 0, "the variant lost no key");
}

// The second review's probes.

/// What the leaders send: for each take its mark, its chunks in their order, and its files.
#[derive(Clone, Debug)]
struct Served(Vec<(u32, Vec<Message>, BTreeMap<String, Vec<u8>>)>);

fn served(first: usize, bytes: usize) -> Served {
    let (served, _) = on_a_node(move |env| async move {
        let prefix = KeyPrefix::group(R2.get());
        let (store, _) = RaftStore::open_dir(env.clone(), small_tables(LEADER_DIR), prefix)
            .await
            .expect("the store opens");
        fill(&store, first).await;
        let mut takes = Vec::new();
        for number in [9u64, 10, 99, 100] {
            take(&env, &store, LEADER_DIR, number).await;
            let dir = Path::new(LEADER_DIR).join(crate::snapshot::version_name(R2, AT.0, number));
            let mut sender = Sender::open(&env, &dir, ServerId(1), AT.0, AT.1, 2)
                .await
                .expect("the take opens")
                .of_take(number);
            let mut chunks = Vec::new();
            let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            loop {
                let chunk = sender.chunk(&env, bytes).await.expect("a chunk");
                chunks.push(chunk.clone());
                let Message::InstallSnapshot {
                    file,
                    offset,
                    data,
                    done,
                    ..
                } = chunk
                else {
                    unreachable!("a chunk")
                };
                let name = String::from_utf8(file.to_vec()).expect("a name");
                files.entry(name).or_default().extend_from_slice(&data);
                if done {
                    break;
                }
                sender.on_more(&file, offset + data.len() as u64);
            }
            takes.push((take_mark(number), chunks, files));
        }
        Served(takes)
    });
    served
}

/// The streams that a chunk can be of: its sender, the leader's term, and which take.
const STREAMS: [(u64, Term, usize); 7] = [
    (3, 2, 0),
    (3, 2, 1),
    (3, 4, 1),
    (3, 4, 0),
    (2, 3, 2),
    (2, 3, 3),
    (4, 9, 2),
];
/// The last one is of the leader of the case's last phase alone.
const LAST: usize = STREAMS.len() - 1;
/// The events of one case, over all the lives of its process.
const STEPS: usize = 170;

struct Seen {
    draws: Draws,
    steps: usize,
    crashes: usize,
    restarts: usize,
    refused: usize,
    /// Assemblies that began, with the first byte of a file, where something lay.
    over: usize,
    /// What is wrong.
    wrong: Vec<String>,
    end: Option<&'static str>,
    history: Vec<String>,
    /// Whether the last phase goes: only the newest leader sends, and nothing breaks any more.
    last: bool,
    /// Its rounds, and how many of them were answered with no slot.
    rounds: usize,
    no_slot: usize,
    /// Whether every slot was another leader's as it began.
    full: bool,
}

type Sees = Arc<std::sync::Mutex<Seen>>;

fn draw(seen: &Sees, n: usize) -> usize {
    lock(seen).draws.below(n)
}

/// Every key of the range that the store lacks.
async fn lacks<E: Environment>(store: &RaftStore<E>) -> Vec<String> {
    let mut missing = Vec::new();
    for i in 0..KEYS {
        let read = store.engine().get(&key(&name(i))).await.expect("a read");
        if read.is_none() {
            missing.push(name(i));
        }
    }
    missing
}

/// Chunk number `at` of the stream numbered `stream` arrives. Whether the assembly is that
/// stream's afterwards.
async fn feed<E: Environment>(
    env: &E,
    receiver: &mut Task<E>,
    served: &Served,
    seen: &Sees,
    stream: usize,
    at: usize,
) -> bool {
    let (from, term, take) = STREAMS[stream];
    let from = ServerId(from);
    let mut chunk = served.0[take].1[at].clone();
    let Message::InstallSnapshot {
        term: of, offset, ..
    } = &mut chunk
    else {
        unreachable!("a chunk")
    };
    *of = term;
    let first = *offset == 0;
    let dir = receiver.plan.staging(R2, from);
    let lies = !env.fs().read_dir(&dir).await.unwrap_or_default().is_empty();
    if first && lies && receiver.plan.begins(R2, from) {
        lock(seen).over += 1;
    }
    lock(seen).history.push(format!("{stream}.{at}"));
    receiver.chunk(R2, from, chunk).await;
    receiver
        .plan
        .assembling(R2, from)
        .is_some_and(|held| held.term == term && held.take == served.0[take].0)
}

/// Every file beside an assembly is of the assembly's own take, and what counts as empty is.
async fn holds_one_take<E: Environment>(env: &E, receiver: &Task<E>, served: &Served, seen: &Sees) {
    for from in [FOLLOWER, ServerId(2), ServerId(4)] {
        let dir = receiver.plan.staging(R2, from);
        let names = env.fs().read_dir(&dir).await.unwrap_or_default();
        if !names.is_empty() && !receiver.stagings.may_hold(&dir) {
            let said = format!("{} counts as empty and holds {names:?}", dir.display());
            lock(seen).wrong.push(said);
        }
        let Some(at) = receiver.plan.assembling(R2, from) else {
            continue;
        };
        let (_, _, files) = served
            .0
            .iter()
            .find(|(mark, ..)| *mark == at.take)
            .expect("a take");
        for file in names {
            let read = OpenOptions::new().read(true);
            let open = env.fs().open(&dir.join(&file), read).await.expect("a file");
            let size = open.size().await.expect("its size");
            let size = usize::try_from(size).expect("small");
            let bytes = open.read_at(0, size).await.expect("its bytes");
            let theirs = files.get(file.to_str().expect("a name"));
            let same = theirs.is_some_and(|theirs| {
                bytes.len() <= theirs.len()
                    && bytes
                        .iter()
                        .zip(theirs)
                        .all(|(ours, theirs)| ours == theirs || *ours == 0)
            });
            if !same {
                let said = format!("{}/{} is not of {at:?}", dir.display(), file.display());
                lock(seen).wrong.push(said);
            }
        }
    }
}

/// One life of the receiver's machine: from its start to a power loss, or to the case's end.
async fn life<E: Environment>(env: E, served: Arc<Served>, seen: Sees, cap: usize, anew: bool) {
    let mut port = 7000;
    let senders = [FOLLOWER, ServerId(2), ServerId(4)];
    'process: loop {
        let held = [range()];
        let disk = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
        let (mut receiver, to, _local, _answered) = task_at(&env, disk, port, R2, &held).await;
        port += 10;
        let spans = vec![to.prefix().span(), range().start..range().end];
        receiver.plan = Snapshots::new("/n1", ServerId(1), cap, NodeVariants::correct());
        receiver.plan.host(R2, spans.clone());
        let at = receiver.addrs[&FOLLOWER];
        receiver.addrs.insert(ServerId(2), at);
        receiver.addrs.insert(ServerId(4), at);
        let mut current = draw(&seen, LAST);
        let mut places = [0usize; STREAMS.len()];
        loop {
            if to.applied() >= AT.0 {
                let missing = lacks(&to).await;
                let mut seen = lock(&seen);
                if missing.is_empty() {
                    seen.end = Some("whole");
                } else {
                    seen.end = Some("lost");
                    seen.wrong.push(format!("installed without {missing:?}"));
                }
                return;
            }
            let over = {
                let mut seen = lock(&seen);
                seen.steps += 1;
                seen.steps > STEPS
            };
            if over {
                // The last phase: the range has a new leader, and nobody else sends. Whatever the
                // slots hold, its stream has to come to its end.
                let all = served.0[STREAMS[LAST].2].1.len();
                {
                    let mut seen = lock(&seen);
                    seen.last = true;
                    seen.full = receiver.plan.meters().receiving == cap;
                }
                let mut at = 0;
                for _ in 0..6 * all + 20 {
                    let ours = receiver.receiving.get(&(R2, ServerId(4)));
                    if ours.is_some_and(|inbound| inbound.pending.is_some()) {
                        let decided = receiver.env.decision();
                        receiver.finish(R2, ServerId(4), r2_repair(), decided).await;
                        at = 0;
                    } else {
                        let held = feed(&env, &mut receiver, &served, &seen, LAST, at).await;
                        lock(&seen).rounds += 1;
                        if !held {
                            lock(&seen).no_slot += 1;
                        }
                        at = if held { (at + 1).min(all - 1) } else { 0 };
                    }
                    if to.applied() >= AT.0 {
                        break;
                    }
                    holds_one_take(&env, &receiver, &served, &seen).await;
                    if !lock(&seen).wrong.is_empty() {
                        break;
                    }
                }
                let missing = lacks(&to).await;
                let mut seen = lock(&seen);
                if to.applied() < AT.0 {
                    let slots = format!("{:?}", receiver.plan);
                    seen.wrong
                        .push(format!("the newest leader's stream never ends: {slots}"));
                } else if !missing.is_empty() {
                    seen.wrong.push(format!("installed without {missing:?}"));
                }
                seen.end = Some("the newest leader's");
                return;
            }
            match draw(&seen, 100) {
                0..=66 => {
                    let at = places[current];
                    let held = feed(&env, &mut receiver, &served, &seen, current, at).await;
                    let all = served.0[STREAMS[current].2].1.len();
                    places[current] = if held { (at + 1).min(all - 1) } else { 0 };
                }
                67..=72 => {
                    current = draw(&seen, LAST);
                    if draw(&seen, 2) == 0 {
                        places[current] = 0;
                    }
                }
                73..=85 => {
                    let stream = draw(&seen, LAST);
                    let at = draw(&seen, served.0[STREAMS[stream].2].1.len());
                    feed(&env, &mut receiver, &served, &seen, stream, at).await;
                }
                86..=89 if anew => {
                    let mut seen = lock(&seen);
                    seen.restarts += 1;
                    seen.history.push("restart".to_owned());
                    continue 'process;
                }
                90..=92 => {
                    let from = senders[draw(&seen, 3)];
                    let waits = receiver.receiving.get(&(R2, from));
                    if waits.is_none_or(|inbound| inbound.pending.is_none()) {
                        lock(&seen).history.push(format!("abandon s{}", from.0));
                        let decided = receiver.env.decision();
                        receiver.abandon(R2, from, decided).await;
                    }
                }
                93..=94 => {
                    // As a collection ends the range's streams, and the range comes back.
                    let staged: Vec<PathBuf> = receiver
                        .receiving
                        .keys()
                        .map(|&(range, from)| receiver.plan.staging(range, from))
                        .collect();
                    receiver.plan.forget(R2);
                    receiver.receiving.clear();
                    let empties = draw(&seen, 2) == 0;
                    lock(&seen).history.push(format!("collected, {empties}"));
                    if empties {
                        for dir in staged {
                            let _ = receiver.empty(&dir).await;
                        }
                    }
                    receiver.plan.host(R2, spans.clone());
                }
                _ => {
                    let millis = 1 + draw(&seen, 40);
                    env.clock()
                        .sleep(Duration::from_millis(millis as u64))
                        .await;
                }
            }
            for from in senders {
                let waits = receiver.receiving.get(&(R2, from));
                if waits.is_none_or(|inbound| inbound.pending.is_none()) || draw(&seen, 3) != 0 {
                    continue;
                }
                lock(&seen).history.push(format!("finish s{}", from.0));
                let decided = receiver.env.decision();
                receiver.finish(R2, from, r2_repair(), decided).await;
                if to.applied() >= AT.0 {
                    break;
                }
                lock(&seen).refused += 1;
            }
            if to.applied() < AT.0 {
                holds_one_take(&env, &receiver, &served, &seen).await;
            }
            if !lock(&seen).wrong.is_empty() {
                lock(&seen).end = Some("wrong");
                return;
            }
        }
    }
}

fn drawn(seed: u64, served: &Arc<Served>, crashes: bool) -> Seen {
    let mut config = ananke_env::sim::SimConfig::new(seed);
    config.fs.latency_min = Duration::from_millis(1);
    config.fs.latency_max = Duration::from_millis(2);
    let mut sim = ananke_env::sim::Sim::new(config);
    let node = sim.add_node();
    let fresh = |seed: u64| Seen {
        draws: Draws((seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)),
        steps: 0,
        crashes: 0,
        restarts: 0,
        refused: 0,
        over: 0,
        wrong: Vec::new(),
        end: None,
        history: Vec::new(),
        last: false,
        rounds: 0,
        no_slot: 0,
        full: false,
    };
    let seen: Sees = Arc::new(std::sync::Mutex::new(fresh(seed)));
    let mut when = Draws((seed + 7).wrapping_mul(0x2545_f491_4f6c_dd1d));
    let cap = if seed % 2 == 0 { 1 } else { 2 };
    let anew = !crashes || seed % 3 == 0;
    loop {
        let env = sim.env(node);
        let body = life(env.clone(), served.clone(), seen.clone(), cap, anew);
        env.spawn("life", body);
        // A crash within the store's very first open is not what this is about.
        let least = if lock(&seen).crashes == 0 { 300 } else { 40 };
        let last = lock(&seen).last;
        let lasts = if crashes && !last {
            least + when.below(700)
        } else {
            60_000
        };
        sim.run_for(Duration::from_millis(lasts as u64));
        let mut now = lock(&seen);
        if now.end.is_none() && (!crashes || last) {
            now.end = Some("time");
            now.wrong.push("no time was left".to_owned());
        }
        if now.crashes == 14 {
            now.steps = STEPS;
        }
        if now.end.is_some() {
            break;
        }
        now.crashes += 1;
        now.history.push("CRASH".to_owned());
        drop(now);
        sim.crash(node);
        sim.restart(node);
    }
    std::mem::replace(&mut *lock(&seen), fresh(0))
}

/// Any chunk of any stream at any time: two senders, three terms, four takes, restarts, power
/// losses at any instant, installs that wait, assemblies that are displaced, abandoned or
/// collected. Behind every step the files beside an assembly are held against its take's.
#[test]
fn probe_no_order_mixes_two_takes_or_keeps_the_newest_leader_out() {
    let layouts = layouts();
    let moved = layouts.iter().find(|layout| layout.moved).expect("one");
    for (bytes, crashes) in [(4096, false), (4096, true), (300, false), (300, true)] {
        let served = Arc::new(served(moved.first, bytes));
        let chunks: Vec<usize> = served.0.iter().map(|(_, chunks, _)| chunks.len()).collect();
        let started = std::time::Instant::now();
        let (mut cases, mut steps, mut over, mut refused) = (0u64, 0, 0, 0);
        let (mut lost, mut restarts) = (0, 0);
        let (mut lasts, mut full, mut most, mut rounds) = (0usize, 0usize, 0usize, 0usize);
        let mut ends: BTreeMap<&'static str, usize> = BTreeMap::new();
        let mut wrong = Vec::new();
        while started.elapsed() < Duration::from_secs(100) && wrong.len() < 40 {
            let seen = drawn(cases, &served, crashes);
            steps += seen.steps;
            over += seen.over;
            refused += seen.refused;
            lost += seen.crashes;
            restarts += seen.restarts;
            lasts += usize::from(seen.last);
            full += usize::from(seen.full);
            most = most.max(seen.no_slot);
            rounds += seen.rounds;
            *ends.entry(seen.end.unwrap_or("none")).or_default() += 1;
            if !seen.wrong.is_empty() {
                wrong.push((cases, seen.wrong, seen.history));
            }
            cases += 1;
        }
        println!(
            "PROBE| chunk {bytes}, {chunks:?} chunks a take, power losses {crashes}: {cases} \
             cases, {steps} steps, {restarts} restarts, {lost} power losses, {over} assemblies \
             began over files, {refused} installs refused, ends {ends:?}, {} wrong",
            wrong.len()
        );
        println!(
            "PROBE| {lasts} last phases of {rounds} chunks in all, {full} of them began with every slot taken; the newest \
             leader's chunk began or waited anew at most {most} times"
        );
        for (seed, what, history) in wrong.iter().take(3) {
            println!(
                "PROBE| wrong at seed {seed}: {what:?}; {}",
                history.join(" ")
            );
        }
        assert!(wrong.is_empty(), "files of two takes, or a key lost");
        assert!(
            over > 0 && ends.contains_key("whole") && full > 0,
            "nothing was tried"
        );
    }
}

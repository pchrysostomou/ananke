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
/// How many messages the older stream had, and how the newer one ended.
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
        let (mut receiver, to, _local, answered) = task_on(&env, R2, &held).await;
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
            if matches!(now[0], Message::InstallSnapshot { done: true, .. }) {
                break;
            }
            receiver.chunk(R2, FOLLOWER, now[0].clone()).await;
            chunks.extend(now);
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
        for round in 0..ROUNDS {
            let mut lost = false;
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
                _ => {}
            }
            let mut now = arriving(&env, &answered).await;
            if lost {
                now.clear();
            }
            let mut idle = now.is_empty();
            for answer in now {
                leader.response(R2, FOLLOWER, answer).await;
            }
            for chunk in arriving(&env, &sent).await {
                idle = false;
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
                return (chunks.len(), end);
            }
            if idle {
                if !leader.sending.contains_key(&(R2, FOLLOWER)) {
                    return (chunks.len(), End::GivenUp);
                }
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
            }
        }
        (chunks.len(), End::Never)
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

/// How many of `wrong` ended so.
fn count(wrong: &[(String, End)], ended: impl Fn(&End) -> bool) -> usize {
    wrong.iter().filter(|(_, end)| ended(end)).count()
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

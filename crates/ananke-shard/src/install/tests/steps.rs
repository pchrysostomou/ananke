//! The steps of one snapshot stream (RAFT.md §1, D-NNN): a leader sends one chunk for each step
//! that its follower asks for, and none for a copy of an answer or for an old one.
//!
//! Each end is a real `snapshot` task over a real store. The other end is in the test's hands.
//! The follower's answers come twice, late, or from a follower that has started over; and the
//! leader's chunks come where the follower does not stand.

use super::takes::{AT, LEADER_DIR, ROUNDS, TAKES, arriving, fill, range, small_tables, take};
use super::*;

/// What the follower says when a chunk comes: it is given every chunk so far, the new one last.
type Answers = fn(&[Message]) -> Vec<Message>;

/// The node before D-NNN: a leader sends a chunk for every copy of an answer, and a follower
/// stages a chunk wherever it belongs.
fn every_copy() -> NodeVariants {
    NodeVariants::of(&[NodeVariant::AnswersEveryCopy])
}

/// Where a chunk begins: its file, and the place in it.
fn place(chunk: &Message) -> (Bytes, u64) {
    let Message::InstallSnapshot { file, offset, .. } = chunk else {
        unreachable!("a chunk")
    };
    (file.clone(), *offset)
}

/// What an answer to `chunk` echoes, and the leader's term.
fn echoed(chunk: &Message) -> (Term, snapshot::Echoed) {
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
    (*term, (*last_index, *last_term, *take, *number))
}

/// The answer to `chunk` of a follower that has just staged it.
fn staged(chunk: &Message) -> Message {
    let Message::InstallSnapshot {
        file, offset, data, ..
    } = chunk
    else {
        unreachable!("a chunk")
    };
    let (term, echoed) = echoed(chunk);
    snapshot::ack(term, echoed, file.clone(), offset + data.len() as u64)
}

/// The answer to `chunk` of a follower that has nothing of the stream: with `asks`, the ask to
/// start over, and else the stream's first place.
fn has_nothing(chunk: &Message, asks: bool) -> Message {
    let (term, echoed) = echoed(chunk);
    if asks {
        snapshot::start_over(term, echoed)
    } else {
        snapshot::ack(term, echoed, Bytes::new(), 0)
    }
}

/// A real leader's stream to a follower that `answers` so: where each chunk begins, up to the
/// stream's last chunk or its end before that, in the order in which they came; and how often
/// the leader traced that it went back.
fn streamed(variants: NodeVariants, answers: Answers) -> (Vec<(Bytes, u64)>, usize) {
    let (chunks, trace) = on_a_node(move |env| async move {
        let (mut leader, from, _raft, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
        leader.variants = variants;
        leader.config.snapshot_chunk = 300;
        fill(&from, 1).await;
        take(&env, &from, LEADER_DIR, TAKES[0]).await;
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let mut chunks = Vec::new();
        for _ in 0..ROUNDS {
            for chunk in arriving(&env, &sent).await {
                chunks.push(chunk);
                if matches!(
                    chunks.last(),
                    Some(Message::InstallSnapshot { done: true, .. })
                ) {
                    return chunks;
                }
                for answer in answers(&chunks) {
                    leader.response(R2, FOLLOWER, answer).await;
                }
            }
        }
        chunks
    });
    // The node before D-NNN numbers no chunk, so its frames are what they were.
    let numbers = !variants.contains(NodeVariant::AnswersEveryCopy);
    let numbered = |chunk: &Message| matches!(chunk, Message::InstallSnapshot { number: 1.., .. });
    assert!(chunks.iter().all(|chunk| numbered(chunk) == numbers));
    let back = trace
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RaftSnapshotResumed { .. }));
    (chunks.iter().map(place).collect(), back.count())
}

/// What a real leader streams to a follower that has every chunk and answers each once.
fn undisturbed() -> Vec<(Bytes, u64)> {
    let (plain, back) = streamed(NodeVariants::correct(), |chunks| {
        vec![staged(&chunks[chunks.len() - 1])]
    });
    assert!(plain.len() > 6, "a stream of several chunks: {plain:?}");
    assert_eq!(back, 0, "it never goes back");
    plain
}

/// A real leader sends each chunk once, though every answer comes twice. The node before it sent
/// one chunk more for one copy of the first answer, and the copy stayed in the stream: each
/// further chunk went twice, to the end.
// D-NNN: a stream sends one chunk for each step, not for each copy of an answer.
#[test]
fn a_leader_sends_each_chunk_once_though_its_answers_come_twice() {
    let plain = undisturbed();
    let twice = streamed(NodeVariants::correct(), |chunks| {
        vec![staged(&chunks[chunks.len() - 1]); 2]
    });
    assert_eq!(twice, (plain.clone(), 0), "a chunk for each step");
    let first_twice: Answers =
        |chunks| vec![staged(&chunks[chunks.len() - 1]); if chunks.len() == 1 { 2 } else { 1 }];
    let now = streamed(NodeVariants::correct(), first_twice);
    assert_eq!(now, (plain.clone(), 0));
    let (before, _) = streamed(every_copy(), first_twice);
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
/// again when the follower has gone on to the fourth: the stream goes on. The node before it
/// went back.
// D-NNN: an answer is known by the chunk that it answers.
#[test]
fn a_leader_takes_no_old_answer_for_a_follower_that_started_over() {
    let plain = undisturbed();
    let old: Answers = |chunks| match chunks {
        [first, _, _, fourth] => vec![staged(first), staged(fourth), staged(first)],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    let now = streamed(NodeVariants::correct(), old);
    assert_eq!(now, (plain.clone(), 0));
    let (before, _) = streamed(every_copy(), old);
    let second = before.iter().filter(|sent| **sent == plain[1]).count();
    assert!(second > 1, "the node before it goes back: {before:?}");
}

/// A follower that has started over names the stream's first place in its answer to the chunk
/// outstanding, and a real leader goes back there, once, and says so in the trace. An answer from
/// before that step names a place further on, which the follower has not any more. The leader
/// does not go there.
// D-NNN
#[test]
fn a_leader_goes_back_to_where_its_follower_is_and_stays_there() {
    let plain = undisturbed();
    let over: Answers = |chunks| match chunks {
        [_, _, _, fourth] => vec![has_nothing(fourth, false)],
        [_, _, _, fourth, fifth] => vec![staged(fourth), staged(fifth)],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    let back = [&plain[..4], &plain[..]].concat();
    let now = streamed(NodeVariants::correct(), over);
    assert_eq!(now, (back.clone(), 1));
    let (before, traced) = streamed(every_copy(), over);
    assert_ne!(before, back, "it went on from there");
    assert_eq!(traced, 0, "the node before it traced no step back");
}

/// Copies of one ask to start over are one ask: a real leader starts the stream over once. The
/// node before it counted each, and gave the checkpoint up as unusable at the third.
// D-NNN
#[test]
fn a_leader_starts_a_stream_over_once_for_every_copy_of_an_ask() {
    let plain = undisturbed();
    let asks: Answers = |chunks| match chunks {
        [_, _, _, fourth] => vec![has_nothing(fourth, true); 4],
        _ => vec![staged(&chunks[chunks.len() - 1])],
    };
    let back = [&plain[..4], &plain[..]].concat();
    let (now, _) = streamed(NodeVariants::correct(), asks);
    assert_eq!(now, back);
    let (before, _) = streamed(every_copy(), asks);
    assert_ne!(before, back, "each copy counted");
}

/// What asks nothing changes nothing of a real leader's stream: no chunk goes, the resends that
/// it has counted stay, and so does the time at which the chunk outstanding is sent again. So a
/// follower that is gone is given up as soon as without the copies of its last answer.
// D-NNN
#[test]
fn an_answer_that_asks_nothing_changes_nothing_of_a_stream() {
    let (seen, _) = on_a_node(|env| async move {
        let (mut leader, from, raft, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
        leader.config.snapshot_chunk = 300;
        fill(&from, 1).await;
        take(&env, &from, LEADER_DIR, TAKES[0]).await;
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let mut chunks = arriving(&env, &sent).await;
        for _ in 0..2 {
            let answer = staged(&chunks[chunks.len() - 1]);
            leader.response(R2, FOLLOWER, answer).await;
            chunks.extend(arriving(&env, &sent).await);
        }
        // The third chunk goes a second time, so there is a resend that an answer could clear.
        env.clock().sleep(leader.chunk_timeout()).await;
        leader.due().await;
        chunks.extend(arriving(&env, &sent).await);
        let [first, second, third, again] = &chunks[..] else {
            panic!("three chunks, and the third once more");
        };
        assert_eq!(third, again, "a chunk sent again keeps its number");
        // The two steps onward were the stream's progress, which the core has been told (D-049).
        while raft.remove_first(|_| true).is_some() {}
        let mut seen = Vec::new();
        for (which, answer) in [
            ("a copy of the last answer", staged(second)),
            ("an older one", staged(first)),
            ("an ask from before", has_nothing(second, true)),
            ("an earlier place from before", has_nothing(second, false)),
        ] {
            let stands = |leader: &Task<_>| {
                let out = &leader.sending[&(R2, FOLLOWER)];
                (out.counted, out.deadline, out.furthest)
            };
            let was = stands(&leader);
            assert_eq!(was.0.resends, 1, "the resend is counted");
            leader.response(R2, FOLLOWER, answer).await;
            let sends = arriving(&env, &sent).await.len();
            seen.push((which, stands(&leader) == was, sends, raft.is_empty()));
        }
        seen
    });
    for (which, stands, sends, silent) in seen {
        assert_eq!((stands, sends, silent), (true, 0, true), "{which}");
    }
}

/// What a real follower says to each of these chunks, given as number, file and place, of 700
/// bytes in files of 2,100: the number that it answers, its status, the file and the place that
/// it names; and then how long the first file is in its staging directory, and how many files
/// are there.
fn fed(
    variants: NodeVariants,
    chunks: Vec<(u32, &'static [u8], u64)>,
) -> Vec<(u32, SnapshotStatus, Bytes, u64, u64, usize)> {
    let (seen, _) = on_a_node(move |env| async move {
        let (mut receiver, _to, _local, answered) = task_on(&env, R2, &[range()]).await;
        receiver.variants = variants;
        let dir = receiver.plan.staging(R2, FOLLOWER);
        let mut seen = Vec::new();
        for (number, file, offset) in chunks {
            let chunk = Message::InstallSnapshot {
                term: AT.1,
                last_index: AT.0,
                last_term: AT.1,
                take: take_mark(TAKES[0]),
                file: Bytes::from_static(file),
                offset,
                total: 2100,
                done: false,
                data: Bytes::from(vec![b'x'; 700]),
                number,
            };
            receiver.chunk(R2, FOLLOWER, chunk).await;
            let read = OpenOptions::new().read(true);
            let first = env.fs().open(&dir.join("000001.sst"), read).await;
            let size = first.expect("the table").size().await.expect("its size");
            let files = env.fs().read_dir(&dir).await.expect("the directory").len();
            for answer in arriving(&env, &answered).await {
                let Message::InstallSnapshotResponse {
                    status,
                    file,
                    offset,
                    answers,
                    ..
                } = answer
                else {
                    unreachable!("a follower answers chunks")
                };
                seen.push((answers, status, file, offset, size, files));
            }
        }
        seen
    });
    seen
}

/// A node stages a chunk only where its assembly stands: at the next byte of the file that it is
/// in the middle of, or, between two files, at the start of one that it does not have. It
/// answers any other chunk with that place and stages nothing, so a leader hears where a
/// follower is that has started over. Each answer names the chunk that it answers.
///
/// The node before it staged a chunk wherever it belongs, and said that it stood behind that one:
/// the hole in front of it came out at the stream's end.
// D-NNN: a chunk is staged only where the assembly stands.
#[test]
fn a_chunk_is_staged_only_where_the_assembly_stands() {
    let (one, two, no_path) = (&b"000001.sst"[..], &b"000002.sst"[..], &b"\xff"[..]);
    let (more, restart) = (SnapshotStatus::More, SnapshotStatus::Restart);
    let steps = [
        ((1, one, 0), (more, one, 700, 700, 1)),
        // Past the place, a copy of the first, and another file in the middle of this one.
        ((3, one, 1400), (more, one, 700, 700, 1)),
        ((1, one, 0), (more, one, 700, 700, 1)),
        ((4, two, 0), (more, one, 700, 700, 1)),
        ((2, one, 700), (more, one, 1400, 1400, 1)),
        ((3, one, 1400), (more, one, 2100, 2100, 1)),
        // The file is whole: a copy of its first chunk, and the middle of the next file.
        ((1, one, 0), (more, one, 2100, 2100, 1)),
        ((5, two, 700), (more, one, 2100, 2100, 1)),
        // A chunk that cannot be written: the stream starts over, and the leader hears that what
        // came before is still there.
        ((4, no_path, 0), (restart, &b""[..], 0, 2100, 1)),
        ((5, one, 0), (more, one, 2100, 2100, 1)),
        ((6, two, 0), (more, two, 700, 2100, 2)),
    ];
    let chunks: Vec<_> = steps.iter().map(|(chunk, _)| *chunk).collect();
    let now = fed(NodeVariants::correct(), chunks.clone());
    assert_eq!(now.len(), steps.len(), "one answer to a chunk: {now:?}");
    for (((number, ..), says), got) in steps.into_iter().zip(now) {
        let (status, file, offset, size, files) = says;
        let says = (
            number,
            status,
            Bytes::from_static(file),
            offset,
            size,
            files,
        );
        assert_eq!(got, says, "chunk {number}");
    }
    let before = fed(every_copy(), chunks[..2].to_vec());
    let hole = (3, more, Bytes::from_static(one), 2100, 2100, 1);
    assert_eq!(before[1], hole, "700 bytes are missing in front of it");
}

/// A node that got a whole stream and refuses its install names the stream's last chunk in that
/// answer, in each of the ways to refuse: another replica's span is in the way, the snapshot
/// names no span, and the same two at a node that has a placeholder of the range alone.
// D-NNN: an answer is known by the chunk that it answers.
#[test]
fn a_refused_install_names_the_streams_last_chunk() {
    let refused = [SnapshotStatus::Overlaps, SnapshotStatus::Restart];
    for placeholder in [false, true] {
        for (spanless, status) in [false, true].into_iter().zip(refused) {
            let (answers, _) = on_a_node(move |env| async move {
                let (mut leader, from, _raft, sent) =
                    task_at(&env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
                fill(&from, 1).await;
                if spanless {
                    let mut batch = ananke_storage::WriteBatch::new();
                    batch.delete(from.prefix().descriptor_key());
                    from.engine().write(batch, true).await.expect("no span");
                }
                take(&env, &from, LEADER_DIR, TAKES[0]).await;
                let other = described(R9, "k1", "k2", 2);
                let (mut receiver, _to, _local, answered) = if placeholder {
                    let built = task_on(&env, R9, &[other]).await;
                    lock(&built.0.placeholders).insert(R2);
                    built
                } else {
                    task_on(&env, R2, &[range(), other]).await
                };
                leader.open(R2, FOLLOWER, AT.0, AT.1).await;
                let mut seen = Vec::new();
                for _ in 0..ROUNDS {
                    let Some(chunk) = arriving(&env, &sent).await.pop() else {
                        break;
                    };
                    let Message::InstallSnapshot { number, done, .. } = chunk else {
                        unreachable!("a leader sends chunks")
                    };
                    receiver.chunk(R2, FOLLOWER, chunk).await;
                    if receiver.receiving.contains_key(&(R2, FOLLOWER)) && done {
                        let decided = env.decision();
                        receiver.finish(R2, FOLLOWER, r2_repair(), decided).await;
                    }
                    for answer in arriving(&env, &answered).await {
                        let Message::InstallSnapshotResponse {
                            status, answers, ..
                        } = answer
                        else {
                            continue;
                        };
                        seen.push((number, status, answers));
                        if done {
                            return seen;
                        }
                        leader.response(R2, FOLLOWER, answer).await;
                    }
                }
                seen
            });
            let which = format!("placeholder: {placeholder}, no span: {spanless}");
            let (last, before) = answers.split_last().expect("answers");
            assert!(last.0 > 3, "{which}: a stream of several chunks");
            assert_eq!((last.1, last.2), (status, last.0), "{which}");
            assert!(
                before
                    .iter()
                    .all(|(number, status, answers)| *status == SnapshotStatus::More
                        && answers == number),
                "{which}: {before:?}"
            );
        }
    }
}

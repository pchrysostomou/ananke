//! A stream outlives the office that opened it: the leader's half, and both halves over one stream
//! (D-270, ananke#410).

use std::collections::BTreeSet;

use ananke_raft::snapshot::{Repair, repair_writes};

use super::*;

/// The leader's task, which streams R2's snapshot at [`AT`], and whether it is in office there.
async fn in_office<E: Environment>(
    env: &E,
) -> (
    Task<E>,
    Offices,
    Queue<crate::server::Local>,
    Arc<<E::Net as Network>::Socket>,
) {
    let (mut leader, from, raft, sent) =
        task_at(env, small_tables(LEADER_DIR), 7100, R2, &[range()]).await;
    fill(&from, 1).await;
    take(env, &from, LEADER_DIR, TAKES[0]).await;
    let offices = Offices::default();
    leader.offices = Some(offices.clone());
    (leader, offices, raft, sent)
}

/// The term, the file and the size of the file of each chunk in `sent`.
fn chunks(sent: &[Message]) -> Vec<(Term, Bytes, u64)> {
    let chunk = |message: &Message| match message {
        Message::InstallSnapshot {
            term, file, total, ..
        } => (*term, file.clone(), *total),
        other => panic!("{other:?}"),
    };
    sent.iter().map(chunk).collect()
}

/// The office that opened a stream is over. Nothing is resent, however often the stream falls due,
/// nothing is counted, and no core is told that it was given up. The follower's answer moves it all
/// the same, and has the next chunk sent in the term of the office that is over. The next office's
/// ask has it go on at once, in the new term and from where the follower stands, and in no time at
/// all: no file is read. An answer from the earlier office is no word of the follower to this one,
/// and this office's own is.
// D-270: a stream outlives the office that opened it.
#[test]
fn the_next_office_takes_a_stream_over_without_a_file_operation() {
    on_a_node_with_a_disk(|env| async move {
        let (mut leader, offices, raft, sent) = in_office(&env).await;
        let named = (AT.0, AT.1, take_mark(TAKES[0]));
        let began = env.clock().now();
        offices.set(R2, Some(4));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        assert!(env.clock().now() > began, "an opening reads files");
        let first = chunks(&arriving(&env, &sent).await);
        assert_eq!(first.iter().map(|chunk| chunk.0).collect::<Vec<_>>(), [4]);

        offices.set(R2, None);
        for _ in 0..2 * CHUNK_RESENDS {
            env.clock().sleep(leader.chunk_timeout()).await;
            leader.due().await;
        }
        let ack = |term, (_, file, total): &(Term, Bytes, u64)| {
            snapshot::ack(term, named, file.clone(), *total)
        };
        assert_eq!(arriving(&env, &sent).await, [], "nothing is resent");
        leader.response(R2, FOLLOWER, ack(4, &first[0])).await;
        let second = chunks(&arriving(&env, &sent).await);
        assert_eq!(second.iter().map(|chunk| chunk.0).collect::<Vec<_>>(), [4]);
        // The next office has begun, and its core has not asked yet.
        offices.set(R2, Some(6));
        env.clock().sleep(leader.chunk_timeout()).await;
        leader.due().await;
        assert_eq!(arriving(&env, &sent).await, [], "a stream that waits sends");
        let out = &leader.sending[&(R2, FOLLOWER)];
        assert_eq!(
            out.counted,
            Counted::default(),
            "a stream that waits is counted"
        );
        assert!(raft.is_empty(), "no office is told of it");

        let asked = env.clock().now();
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        assert_eq!(
            env.clock().now(),
            asked,
            "a stream that goes on reads no file"
        );
        let next = chunks(&arriving(&env, &sent).await);
        assert_eq!(next.iter().map(|chunk| chunk.0).collect::<Vec<_>>(), [6]);
        assert_eq!(next[0].1, second[0].1, "the chunk that is outstanding");
        assert_ne!(
            next[0].1, first[0].1,
            "it goes on where the follower stands"
        );

        leader.response(R2, FOLLOWER, ack(4, &first[0])).await;
        assert_eq!(
            arriving(&env, &sent).await,
            [],
            "this office's chunk is on its way"
        );
        leader
            .response(R2, FOLLOWER, snapshot::installed(4, named))
            .await;
        assert!(raft.is_empty(), "an earlier office's answer is no evidence");
        leader.response(R2, FOLLOWER, ack(6, &next[0])).await;
        assert_eq!(raft.count(|_| true), 1, "this office's answer is evidence");
        assert_eq!(chunks(&arriving(&env, &sent).await).len(), 1);
    });
}

/// An ask whose office is over before the task comes to it has a chunk sent all the same, in the
/// term of that office: it led when it asked. So has the next office's, with the same chunk where
/// none was answered. On a slow disk no office may last until its ask is read.
// D-270: a stream outlives the office that opened it.
#[test]
fn an_ask_that_comes_after_its_office_has_one_chunk_sent() {
    on_a_node(|env| async move {
        let (mut leader, offices, raft, sent) = in_office(&env).await;
        let mut files = Vec::new();
        for term in [4, 6] {
            offices.set(R2, Some(term));
            offices.set(R2, None);
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            let sent = chunks(&arriving(&env, &sent).await);
            assert_eq!(sent.iter().map(|chunk| chunk.0).collect::<Vec<_>>(), [term]);
            files.push(sent[0].1.clone());
        }
        assert_eq!(files[0], files[1], "the chunk that is outstanding");
        assert!(raft.is_empty(), "no office is told of it");
    });
}

/// A stream that no office uses pins its checkpoint as a running one does, for [`UNUSED_FOR`]
/// longest election timeouts. Then it ends, and the checkpoint goes. A later take's is left. So a
/// stream ends too when a core asks for another snapshot.
// D-270: a stream outlives the office that opened it.
#[test]
fn a_stream_that_no_office_uses_ends_by_its_time_and_its_checkpoint_goes_with_it() {
    on_a_node(|env| async move {
        let (mut leader, offices, raft, _sent) = in_office(&env).await;
        let store = lock(&leader.stores)[&R2].clone();
        offices.set(R2, Some(4));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let opened = leader.sending[&(R2, FOLLOWER)].used;
        offices.set(R2, None);
        take(&env, &store, LEADER_DIR, TAKES[1]).await;
        let version =
            |take| Path::new(LEADER_DIR).join(crate::snapshot::version_name(R2, AT.0, take));
        let lasts = leader.unused_for();
        env.clock()
            .sleep_until(opened + lasts - Duration::from_millis(1))
            .await;
        leader.due().await;
        leader.sweep(R2, (AT.0, TAKES[1])).await;
        assert!(leader.sending.contains_key(&(R2, FOLLOWER)), "it waits");
        let whole = async |take| {
            let dir = version(take);
            ananke_raft::snapshot::checkpoint_complete(&env, &dir)
                .await
                .expect("read")
        };
        assert!(whole(TAKES[0]).await, "it is pinned");

        env.clock().sleep_until(opened + lasts).await;
        leader.due().await;
        assert!(leader.sending.is_empty(), "its time is over");
        assert!(!whole(TAKES[0]).await, "nothing keeps it");
        assert!(whole(TAKES[1]).await, "the record names it");
        assert!(raft.is_empty(), "no office is told of it");

        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        assert!(leader.sending.contains_key(&(R2, FOLLOWER)), "a stream");
        leader.open(R2, FOLLOWER, AT.0 + 1, AT.1).await;
        assert!(
            leader.sending.is_empty(),
            "the core asks for another snapshot"
        );
    });
}

/// What an earlier office counted against a stream. Resends are of one office: a follower that
/// answered none of the last one's is asked as often in the next. Restarts are of the checkpoint,
/// whatever the office: the answer that spends their bound has the core take its snapshot anew.
// D-270: a stream outlives the office that opened it.
#[test]
fn a_new_office_counts_its_resends_anew_and_the_restarts_of_all_offices() {
    on_a_node(|env| async move {
        let (mut leader, offices, raft, sent) = in_office(&env).await;
        let named = (AT.0, AT.1, take_mark(TAKES[0]));
        for term in [4, 6] {
            offices.set(R2, Some(term));
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            for _ in 0..CHUNK_RESENDS {
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
            }
            let terms: Vec<_> = chunks(&arriving(&env, &sent).await)
                .iter()
                .map(|chunk| chunk.0)
                .collect();
            assert_eq!(terms, [term; 1 + CHUNK_RESENDS as usize]);
        }
        assert!(
            raft.is_empty(),
            "a new office gives the follower up at once"
        );

        for term in 8..=8 + Term::from(STREAM_RESTARTS) {
            offices.set(R2, Some(term));
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            assert!(raft.is_empty(), "the bound is not spent yet");
            let from_the_first = snapshot::start_over(term, named);
            leader.response(R2, FOLLOWER, from_the_first).await;
        }
        assert!(leader.sending.is_empty(), "the restarts of all offices");
        let retakes = |told: &crate::server::Local| {
            let crate::server::Local::Snapshot(told) = told else {
                return false;
            };
            matches!(told, SnapAnswer::Failed { retake: true, .. })
        };
        assert_eq!(raft.count(retakes), 1, "the core takes its snapshot anew");
    });
}

/// How far a stream has come for check quorum is counted from its office's begin. A follower that
/// lost what it had between two offices takes the first chunks again, and each one that it takes
/// keeps the leader in office.
// D-270: a stream outlives the office that opened it.
#[test]
fn a_new_office_counts_the_chunks_that_its_follower_takes_again() {
    on_a_node(|env| async move {
        let (mut leader, offices, raft, sent) = in_office(&env).await;
        let named = (AT.0, AT.1, take_mark(TAKES[0]));
        let last = async || chunks(&arriving(&env, &sent).await).pop().expect("a chunk");
        let ack = |(term, file, total): (Term, Bytes, u64)| snapshot::ack(term, named, file, total);
        offices.set(R2, Some(4));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        for _ in 0..2 {
            let answer = ack(last().await);
            leader.response(R2, FOLLOWER, answer).await;
        }
        assert_eq!(raft.count(|_| true), 2, "each chunk is progress");

        offices.set(R2, Some(6));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let from_the_first = snapshot::start_over(6, named);
        leader.response(R2, FOLLOWER, from_the_first).await;
        let answer = ack(last().await);
        leader.response(R2, FOLLOWER, answer).await;
        assert_eq!(raft.count(|_| true), 3, "the first chunk, taken again");
    });
}

/// A split of the leader's, whose entry its snapshot has behind it.
const SPLIT: OpenSplit = OpenSplit {
    right: R5,
    index: AT.0 - 2,
    term: AT.1,
};

/// Has the stream go on between its two ends until the receiver holds all of it. The place of each
/// chunk that came to the receiver on the way: its file and its offset.
async fn to_the_last_chunk<E: Environment>(
    env: &E,
    (leader, sent): (&mut Task<E>, &Follower<E>),
    (receiver, heard): (&mut Task<E>, &Follower<E>),
) -> Vec<(Bytes, u64)> {
    let mut places = Vec::new();
    loop {
        let chunk = arriving(env, sent).await.pop().expect("a chunk");
        let Message::InstallSnapshot { file, offset, .. } = &chunk else {
            panic!("{chunk:?}");
        };
        places.push((file.clone(), *offset));
        receiver.chunk(R2, asker(FOLLOWER), chunk).await;
        let inbound = receiver.receiving.get(&(R2, FOLLOWER));
        if inbound.is_some_and(|inbound| inbound.pending.is_some()) {
            return places;
        }
        let answer = arriving(env, heard).await.pop().expect("an answer");
        leader.response(R2, FOLLOWER, answer).await;
    }
}

/// A chunk of an office that is over comes to a replica whose own term is a later one by now. It is
/// dropped: nothing of it is staged and nothing is answered, whatever the stream is that it names.
/// What the replica has staged stays. So the same chunk of the sender's next office goes on behind
/// it, and no other chunk of the stream comes twice.
// D-270: a stream outlives the office that opened it.
#[test]
fn a_chunk_of_a_term_below_the_replicas_is_dropped_and_the_next_offices_goes_on() {
    let ((), trace) = on_a_node(|env| async move {
        let (mut leader, offices, _raft, sent) = in_office(&env).await;
        let (mut receiver, to, _asked, heard) =
            receiver_at(&env, EngineVariant::Correct, 7000, Has::Replica).await;
        offices.set(R2, Some(4));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let first = arriving(&env, &sent).await;
        receiver.chunk(R2, asker(FOLLOWER), first[0].clone()).await;
        let staged = holding(&receiver.receiving[&(R2, FOLLOWER)]);
        assert_eq!(staged, chunks(&first)[0].2, "the first file");

        // Another server stands in term 6, and the replica has voted for it.
        offices.set(R2, None);
        let promised = ananke_raft::core::Persist {
            term: 6,
            vote: None,
            truncate_from: None,
            append: Vec::new(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        to.persist(&promised).await.expect("a persist");
        let answer = arriving(&env, &heard).await;
        leader.response(R2, FOLLOWER, answer[0].clone()).await;
        let late = arriving(&env, &sent).await;
        assert_eq!(chunks(&late)[0].0, 4, "the term of the office that is over");
        receiver.chunk(R2, asker(FOLLOWER), late[0].clone()).await;
        assert_eq!(arriving(&env, &heard).await, [], "it is not answered");
        assert_eq!(
            holding(&receiver.receiving[&(R2, FOLLOWER)]),
            staged,
            "nothing of it is staged, and nothing goes"
        );

        offices.set(R2, Some(8));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let places = to_the_last_chunk(&env, (&mut leader, &sent), (&mut receiver, &heard)).await;
        assert_eq!(
            places[0].0,
            chunks(&late)[0].1,
            "the chunk that was dropped"
        );
        let had = &chunks(&first)[0].1;
        assert!(places.iter().all(|place| place.0 != *had), "{places:?}");
        let once: std::collections::BTreeSet<_> = places.iter().collect();
        assert_eq!(once.len(), places.len(), "{places:?}");
    });
    let anew = |event: &TraceEvent| matches!(event, TraceEvent::RaftSnapshotStartOver { .. });
    assert!(!trace.iter().any(|record| anew(&record.event)));
}

/// The names of the open splits are the stream's and not the office's. The split closes at the
/// leader between two offices. The stream names it to the end, also where the receiver lost its
/// assembly between them and hears the names again. So a replica of the parent is asked to apply
/// the split first, which it has to do anyway. A stream that begins now names none.
// D-270: a stream outlives the office that opened it.
#[test]
fn a_stream_over_two_offices_names_the_splits_that_were_open_at_its_opening() {
    for restarts in [false, true] {
        on_a_node(move |env| async move {
            let (mut leader, offices, _raft, sent) = in_office(&env).await;
            let start = async |port| {
                let has = Has::Replica;
                let (mut task, _to, asked, heard) =
                    receiver_at(&env, EngineVariant::Correct, port, has).await;
                task.config.snapshot_chunk = 256;
                (task, asked, heard)
            };
            leader.config.snapshot_chunk = 256;
            let (mut receiver, mut asked, mut heard) = start(7000).await;
            leader.switching.open.set(R2, vec![SPLIT]);
            offices.set(R2, Some(4));
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            let first = arriving(&env, &sent).await;
            // Up to the first chunk from the middle of a file, which is lost.
            let mut chunk = first[0].clone();
            while matches!(chunk, Message::InstallSnapshot { offset: 0, .. }) {
                receiver.chunk(R2, asker(FOLLOWER), chunk).await;
                let answer = arriving(&env, &heard).await;
                leader.response(R2, FOLLOWER, answer[0].clone()).await;
                chunk = arriving(&env, &sent).await[0].clone();
            }

            offices.set(R2, None);
            leader.switching.open.set(R2, Vec::new());
            if restarts {
                drop((receiver, asked, heard));
                (receiver, asked, heard) = start(7200).await;
            }
            offices.set(R2, Some(6));
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            let places =
                to_the_last_chunk(&env, (&mut leader, &sent), (&mut receiver, &heard)).await;
            assert_ne!(places[0].1, 0, "a chunk from the middle of a file");
            let again = chunks(&first)[0].1.clone();
            assert_eq!(places.contains(&(again, 0)), restarts, "{places:?}");
            let mut named = Vec::new();
            while let Some(local) = asked.remove_first(|_| true) {
                if let crate::server::Local::Snapshot(SnapAnswer::Ready { open, .. }) = local {
                    named.push(open);
                }
            }
            assert_eq!(named, [[(SPLIT.index, SPLIT.term)]], "restarts: {restarts}");

            let (range, to) = (R2, FOLLOWER);
            leader.job(SnapJob::Stop { range, to }).await;
            leader.open(R2, FOLLOWER, AT.0, AT.1).await;
            let anew = arriving(&env, &sent).await;
            let Message::InstallSnapshot { open, .. } = &anew[0] else {
                panic!("{anew:?}");
            };
            let open = open_splits::decode(open.clone()).expect("the names");
            assert_eq!(open, [], "a stream that begins now");
        });
    }
}

/// How the store that a leader gets after it lost its own differs from the lost one, and what
/// comes late.
#[derive(Clone, Copy, Debug)]
struct Lost {
    /// Bytes of the first user key's value, which moves every place where a table can end.
    first: usize,
    /// Whether the new store has the range in one table, and so fewer files than the lost one.
    fewer: bool,
    /// How many chunks of the lost take the follower has.
    had: usize,
    /// Whether the follower's last answer about the lost take reaches the new stream.
    late: bool,
    /// Whether the replica left the node and was made there again. Then it is the lost store that
    /// had been repaired once, and the new one has no such record. Otherwise the new one has it.
    back: bool,
}

/// A leader loses its store between two of its offices and gets the range back. Its new store
/// numbers its takes from 1 again, so its take at the same index has the name of the lost one, and
/// the follower goes on in the assembly that it has. The tables of the two takes, how many of the
/// range's keys the follower has in the end, and `None` where it gets none.
async fn over_a_lost_store<E: Environment>(
    env: E,
    (variants, engine): (NodeVariants, EngineVariant),
    lost: Lost,
) -> ([Vec<u64>; 2], Option<(Index, usize)>) {
    let has = Has::Placeholder;
    let (mut receiver, _to, _asked, heard) = receiver_at(&env, engine, 7000, has).await;
    receiver.variants = variants;
    receiver.plan = Snapshots::new(receiver.engine_dir.clone(), receiver.id, 8, variants);
    let mut tables = Vec::new();
    let mut last = None;
    for (dir, port, term, vote) in [
        (LEADER_DIR, 7100, 4, None),
        ("/anewer", 7300, 6, Some(ServerId(1))),
    ] {
        let anew = term == 6;
        let mut disk = small_tables(dir);
        if anew && lost.fewer {
            disk = ananke_storage::EngineConfig::new(PathBuf::from(dir));
        }
        let (mut leader, from, _raft, sent) = task_at(&env, disk, port, R2, &[range()]).await;
        leader.variants = variants;
        fill(&from, lost.first).await;
        let promised = ananke_raft::core::Persist {
            term,
            vote,
            truncate_from: None,
            append: Vec::new(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        from.persist(&promised).await.expect("a persist");
        if anew != lost.back {
            let repair = Repair {
                term,
                vote,
                tail: Vec::new(),
                quarantined: true,
                settled: false,
                votes_again: false,
                incarnation: 77,
            };
            let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
            let (prefix, aside) = (from.prefix(), BTreeSet::new());
            let batch = repair_writes(prefix, &repair, AT.0, AT.1, &voters, &aside);
            from.engine().write(batch, true).await.expect("the repair");
        }
        tables.push(take(&env, &from, dir, TAKES[0]).await);
        let offices = Offices::default();
        offices.set(R2, Some(term));
        leader.offices = Some(offices);
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        if let Some(late) = last.take().filter(|_| lost.late) {
            leader.response(R2, FOLLOWER, late).await;
        }
        for _ in 0..if anew { ROUNDS } else { lost.had } {
            let Some(chunk) = arriving(&env, &sent).await.pop() else {
                break;
            };
            receiver.chunk(R2, asker(FOLLOWER), chunk).await;
            let Some(answer) = arriving(&env, &heard).await.pop() else {
                break;
            };
            last = Some(answer.clone());
            leader.response(R2, FOLLOWER, answer).await;
        }
    }
    let tables = [tables.remove(0), tables.remove(0)];
    (tables, installed(&receiver).await)
}

/// The name of a stream does not tell a new store's take from the lost one's, and nothing goes
/// wrong by it: the follower ends with the whole range, and the stream ends. The new sender sends
/// each file from its first byte. So what stays of the lost take is a table that the new one has
/// not, which no manifest names, the end of a longer one, and the tables that a late answer has
/// the sender pass over.
///
/// The last of these would lose keys: where the lost take's first table ends sooner than the new
/// one's, what lies between is in neither. The engine refuses a table that its manifest does not
/// describe, and the stream starts over. An engine that does not ask lets such a store in.
///
/// Before D-270 the leader's term was part of the name, and kept the two apart.
// D-270: a stream outlives the office that opened it. D-233: the engine compares.
#[test]
fn a_take_under_the_name_of_a_lost_one_is_installed_whole() {
    let one_office = NodeVariants::of(&[NodeVariant::StreamOfOneOffice]);
    let correct = NodeVariants::correct();
    for (server, whole) in [
        ((correct, EngineVariant::Correct), true),
        ((one_office, EngineVariant::Correct), true),
        ((correct, EngineVariant::OpenIgnoresEntry), false),
        ((one_office, EngineVariant::OpenIgnoresEntry), true),
    ] {
        let (mut runs, mut differ, mut wrong) = (0, 0, Vec::new());
        for first in (1..=80).step_by(4) {
            for kind in 0..8 {
                for had in 1..=4 {
                    let lost = Lost {
                        first,
                        fewer: kind & 1 != 0,
                        had,
                        late: kind & 2 != 0,
                        back: kind & 4 != 0,
                    };
                    let ((tables, end), _) =
                        on_a_node(move |env| over_a_lost_store(env, server, lost));
                    let [older, newer] = &tables;
                    runs += 1;
                    differ += usize::from(older != newer);
                    if end.is_none_or(|(_, keys)| keys != KEYS) {
                        assert!(lost.late && lost.back, "{server:?}: {lost:?}: {end:?}");
                        wrong.push((lost, end));
                    }
                }
            }
        }
        let mixed = wrong.len();
        println!("{server:?}: {runs} runs, other tables in {differ}, not whole in {mixed}");
        assert_eq!(differ, runs, "the two takes have other tables in every run");
        assert_eq!(wrong.is_empty(), whole, "{server:?}: {:?}", wrong.first());
    }
}

/// What became of the stream that a follower has a part of, before the next one began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Next {
    /// The sender's replica left its node, and one came back there by an install. Its takes are
    /// numbered from 1 again, so its take has the number of the first one, at a higher index.
    Back,
    /// The core asks for a second take at the same index, and the first one's stream waits.
    Waits,
    /// The same, and the first one's stream was given up.
    GivenUp,
}

/// One order of the two streams.
#[derive(Clone, Copy, Debug)]
struct Order {
    next: Next,
    /// How many chunks of the first stream the follower has.
    had: usize,
    /// In which round of the second stream the first one's outstanding chunk comes, if it comes.
    late: Option<usize>,
    /// Bytes of the first user key's value at the second take. At the first take it has one.
    first: usize,
}

/// The sender's engine directory. The one named `/leader` is the test helper's own.
const SENDER_DIR: &str = "/sender";

/// Fills a store with the range as [`fill`] does, with `mark` in every value.
async fn marked<E: Environment>(store: &RaftStore<E>, first: usize, mark: u8) {
    let mut batch = ananke_storage::WriteBatch::new();
    batch.put(store.prefix().descriptor_key(), range().encode());
    for i in 0..KEYS {
        let bytes = if i == 0 { first } else { 40 };
        batch.put(key(&name(i)), Bytes::from(vec![mark; bytes]));
    }
    store.engine().write(batch, true).await.expect("the keys");
}

/// The store's term is `term` from now.
async fn stands_in<E: Environment>(store: &RaftStore<E>, term: Term) {
    let persist = ananke_raft::core::Persist {
        term,
        vote: None,
        truncate_from: None,
        append: Vec::new(),
        config: None,
        compact_to: None,
        settled: false,
        votes_again: false,
    };
    store.persist(&persist).await.expect("a persist");
}

/// The replica of R2 leaves the node of `task` by the collector, and one comes back there by an
/// install at index 40.
async fn leaves_and_comes_back<E: Environment>(env: &E, task: &mut Task<E>, offices: &Offices) {
    use crate::collection::{Candidate, QuietRanges, RemovalProof};

    let store = lock(&task.stores)[&R2].clone();
    let mut writes = ananke_storage::WriteBatch::new();
    writes.put(store.prefix().descriptor_key(), range().encode());
    store.apply(1, writes).await.expect("an apply");
    let last_contact = env.clock().now();
    let quiet = QuietRanges::silent_since(R2, last_contact);
    task.quiet = Some(Arc::new(std::sync::Mutex::new(quiet)));
    let proof = RemovalProof {
        excluded_at: 4,
        seq: 18,
        open: Vec::new(),
        heir: None,
        candidate: Candidate {
            descriptor: range(),
            node: ServerId(1),
            incarnation: store.incarnation(),
            last_contact,
        },
    };
    assert!(collects(task, proof).await, "the replica leaves its node");
    offices.left(R2);
    assert!(task.sending.is_empty(), "its stream goes with it");
    lock(&task.placeholders).insert(R2);
    task.host_as(R2, true);
    let source = Path::new(SENDER_DIR).join("staging-r2-s3");
    let streamed = described(R2, "k0", "k9", 4);
    checkpoint_of(env, R2, 40, Some(&streamed), &source).await;
    let install = Install {
        range: R2,
        from: FOLLOWER,
        at: Identity {
            term: 5,
            last_index: 40,
            last_term: AT.1,
            take: 0,
        },
        source,
        spans: vec![KeyPrefix::group(R2.get()).span()],
        repair_in_switch: true,
        reopens_engine: false,
        adopted: false,
    };
    task.install_placeholder(R2, asker(FOLLOWER), install).await;
}

/// The index that the follower has applied in the end, and the marks of the range's keys there,
/// `None` for one that it has not. `None` where it has no replica.
async fn over_two_takes<E: Environment>(
    env: E,
    (variants, engine): (NodeVariants, EngineVariant),
    order: Order,
) -> Option<(Index, BTreeSet<Option<u8>>)> {
    let has = Has::Placeholder;
    let (mut receiver, _to, _asked, heard) = receiver_at(&env, engine, 7000, has).await;
    receiver.variants = variants;
    receiver.plan = Snapshots::new(receiver.engine_dir.clone(), receiver.id, 8, variants);
    receiver.config.snapshot_chunk = 256;
    let disk = small_tables(SENDER_DIR);
    let (mut leader, from, _raft, sent) = task_at(&env, disk, 7100, R2, &[range()]).await;
    leader.variants = variants;
    leader.config.snapshot_chunk = 256;
    let offices = Offices::default();
    leader.offices = Some(offices.clone());
    marked(&from, 1, b'v').await;
    stands_in(&from, 4).await;
    take(&env, &from, SENDER_DIR, TAKES[0]).await;
    offices.set(R2, Some(4));
    leader.open(R2, FOLLOWER, AT.0, AT.1).await;
    let mut late = arriving(&env, &sent).await.pop().expect("a chunk");
    for _ in 0..order.had {
        receiver.chunk(R2, asker(FOLLOWER), late).await;
        let answer = arriving(&env, &heard).await.pop().expect("an answer");
        leader.response(R2, FOLLOWER, answer).await;
        late = arriving(&env, &sent).await.pop().expect("a chunk");
    }

    offices.set(R2, None);
    let (at, number) = if order.next == Next::Back {
        leaves_and_comes_back(&env, &mut leader, &offices).await;
        arriving(&env, &sent).await;
        ((45, AT.1), TAKES[0])
    } else {
        (AT, TAKES[1])
    };
    let store = lock(&leader.stores).get(&R2).cloned().expect("a replica");
    marked(&store, order.first, b'w').await;
    stands_in(&store, 8).await;
    take_at(&env, &store, SENDER_DIR, at, number).await;
    if order.next == Next::GivenUp {
        let (range, to) = (R2, FOLLOWER);
        leader.job(SnapJob::Stop { range, to }).await;
    }
    offices.set(R2, Some(8));
    leader.open(R2, FOLLOWER, at.0, at.1).await;
    for round in 0..2 * ROUNDS {
        if order.late == Some(round) {
            receiver.chunk(R2, asker(FOLLOWER), late.clone()).await;
        } else if let Some(chunk) = arriving(&env, &sent).await.pop() {
            receiver.chunk(R2, asker(FOLLOWER), chunk).await;
        } else if leader.sending.is_empty() {
            break;
        } else {
            env.clock().sleep(leader.chunk_timeout()).await;
            leader.due().await;
        }
        for answer in arriving(&env, &heard).await {
            leader.response(R2, FOLLOWER, answer).await;
        }
    }
    let store = lock(&receiver.stores).get(&R2).cloned()?;
    let mut marks = BTreeSet::new();
    for i in 0..KEYS {
        let value = store.engine().get(&key(&name(i))).await.expect("a read");
        marks.insert(value.map(|value| value[0]));
    }
    Some((store.applied(), marks))
}

/// The follower has a part of one take, and the sender goes on with another: of the replica that
/// came back to its node after the first one left it, or a second one at the same index. The
/// follower ends with one of them, whole, wherever the first one's outstanding chunk comes late.
/// So it does with an engine that takes any table for the one that its manifest describes. The
/// stream that waits goes with the replica that leaves.
// D-270: a stream outlives the office that opened it. D-226: a stream is known by its take.
#[test]
fn a_new_replicas_take_and_a_second_take_share_no_file_with_the_first() {
    let one_office = NodeVariants::of(&[NodeVariant::StreamOfOneOffice]);
    let correct = NodeVariants::correct();
    for server in [
        (correct, EngineVariant::Correct),
        (one_office, EngineVariant::Correct),
        (correct, EngineVariant::OpenIgnoresEntry),
        (one_office, EngineVariant::OpenIgnoresEntry),
    ] {
        for next in [Next::Back, Next::Waits, Next::GivenUp] {
            let mut ends = [0; 2];
            for had in [1, 2, 3, 5, 8] {
                for late in [None, Some(0), Some(3), Some(6), Some(9)] {
                    for first in [1, 33] {
                        let order = Order {
                            next,
                            had,
                            late,
                            first,
                        };
                        let (end, _) = on_a_node(move |env| over_two_takes(env, server, order));
                        let whole =
                            |mark| end.as_ref().is_some_and(|end| end.1 == [Some(mark)].into());
                        assert!(whole(b'v') || whole(b'w'), "{server:?}: {order:?}: {end:?}");
                        ends[usize::from(whole(b'w'))] += 1;
                    }
                }
            }
            let [older, newer] = ends;
            println!("{server:?}, {next:?}: the first take in {older} runs, the second in {newer}");
            // A stream that waits goes on, unless it is of one office.
            let goes_on = next == Next::Waits && server.0 == correct;
            assert_eq!(goes_on, older > 0, "{server:?}, {next:?}: {ends:?}");
        }
    }
}

/// An office that asks a second time while its stream runs changes nothing of it: no chunk goes out
/// and no count begins again. And how long a stream waits for an office is counted from its last
/// chunk, so one that ran for longer than that before its office was over waits as long as any.
// D-270: a stream outlives the office that opened it.
#[test]
fn an_office_asks_twice_for_one_stream_and_its_time_is_from_its_last_chunk() {
    on_a_node(|env| async move {
        let (mut leader, offices, _raft, sent) = in_office(&env).await;
        let named = (AT.0, AT.1, take_mark(TAKES[0]));
        offices.set(R2, Some(4));
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        let (_, file, total) = chunks(&arriving(&env, &sent).await)[0].clone();
        env.clock().sleep(leader.chunk_timeout()).await;
        leader.due().await;
        assert_eq!(arriving(&env, &sent).await.len(), 1, "it is resent");
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;
        assert_eq!(arriving(&env, &sent).await, [], "the office has its stream");
        assert_eq!(leader.sending[&(R2, FOLLOWER)].counted.resends, 1);

        let lasts = leader.unused_for();
        env.clock().sleep(lasts).await;
        let last = env.clock().now();
        let answer = snapshot::ack(4, named, file, total);
        leader.response(R2, FOLLOWER, answer).await;
        assert_eq!(arriving(&env, &sent).await.len(), 1, "the second chunk");
        offices.set(R2, None);
        let almost = last + lasts - Duration::from_millis(1);
        env.clock().sleep_until(almost).await;
        leader.due().await;
        assert!(leader.sending.contains_key(&(R2, FOLLOWER)), "it waits");
        env.clock().sleep_until(last + lasts).await;
        leader.due().await;
        assert!(leader.sending.is_empty(), "its time is over");
    });
}

//! A stream outlives the office that opened it: the leader's half (D-NNN, ananke#410).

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
// D-NNN: a stream outlives the office that opened it.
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
// D-NNN: a stream outlives the office that opened it.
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
// D-NNN: a stream outlives the office that opened it.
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

//! A stream that names a split which its receiver holds and has not applied (SHARD.md §5): it
//! waits whole until the split is applied and then ends installed. Its sender counts nothing
//! against it, and its slot waits no longer than any other whose stream stands still.
//!
//! Both ends are real `snapshot` tasks over real stores. The test stands where the receiver's
//! `raft` task does, and says for how long the split is not applied.
// D-262

use super::takes::{
    AT, LEADER_DIR, TAKES, arriving, fill, name, range, small_tables, take, take_at,
};
use super::*;
use crate::server::Local;

/// The leader's split, whose entry its snapshot has behind it.
const SPLIT: OpenSplit = OpenSplit {
    right: RangeId(9),
    index: 28,
    term: 2,
};
/// Another range, and its leader: what asks for the one slot.
const OTHER: (RangeId, ServerId) = (RangeId(5), ServerId(4));
/// How often the split is found not applied, where nobody else asks for the slot: more often than
/// a stream may be told to start over.
const LOOKS: usize = STREAM_RESTARTS as usize + 4;
/// The leader's next office. Its first one is of term 0 here.
const NEXT_OFFICE: Term = 5;
/// More rounds of chunks and answers than any stream here needs.
const ROUNDS: usize = 200;

/// What became of a stream.
#[derive(Debug, Default)]
struct Story {
    /// The entries that each look at the replica's log was for.
    looks: Vec<Vec<(Index, Term)>>,
    /// What the sender was told, but for the `More` of a chunk that is not the last.
    told: Vec<SnapshotStatus>,
    /// How long the complete stream had its slot before it passed on, in chunk timeouts.
    kept: Option<u128>,
    /// How often the sender's core was asked to take a checkpoint again, or to begin again.
    failed: usize,
    /// Whether the receiver has the snapshot's first user key.
    whole: bool,
    /// The receiver's record of P's open splits, and its table's.
    record: [Vec<OpenSplit>; 2],
    /// What the node has open of P once it has started again.
    restarted: Vec<OpenSplit>,
}

/// What stands in a stream's way, or does not.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    /// The split is not applied for [`LOOKS`] looks. The leader has it open no longer after the
    /// first.
    Waits,
    /// The replica stands still at a merge and never applies the split. The leader has it open for
    /// [`LOOKS`] looks.
    StandsStill,
    /// The same, and the leader's list has the split to the end. After [`LOOKS`] looks the leader's
    /// own replica of the right half is past the split.
    StandsStillListed,
    /// As [`Case::StandsStill`], and between the looks two other chunks come late ([`late`]).
    StandsStillCrossed,
    /// The same, and the stream's first chunk comes a second time, right before the last one. Its
    /// answer takes the leader back to the beginning.
    StandsStillTakenBack,
    /// As [`Case::StandsStill`], and each last chunk that asks again comes twice at once.
    StandsStillTwice,
    /// The same, and after the first look the leader's stream ends. It begins another one, from the
    /// checkpoint at this index and of this take, in an office of its own or in this one.
    StandsStillAnew((Index, Term), u64, Option<Term>),
    /// It is not applied until the slot has passed on, which another range asks for.
    Asked,
    /// It is applied, and the node knows that it is closed: its replica of the right half has
    /// applied the entry behind the split's.
    Closed,
}

/// The receiver's replica of the right half, on an engine at `dir`, with `applied` applied.
async fn right_at<E: Environment>(env: &E, dir: &str, applied: Index) -> Arc<RaftStore<E>> {
    let config = ananke_storage::EngineConfig::new(PathBuf::from(dir));
    let prefix = KeyPrefix::group(SPLIT.right.get());
    let opened = RaftStore::open_dir(env.clone(), config, prefix).await;
    let (store, _) = opened.expect("the right half's store opens");
    for index in 1..=applied {
        let nothing = ananke_storage::WriteBatch::new();
        store.apply(index, nothing).await.expect("the entry");
    }
    Arc::new(store)
}

/// A chunk that names no split and comes late, while the stream of P waits. After the first look it
/// is the last one of an earlier take, which ends right before the split. After the second it is
/// one from the middle of the stream that waits.
fn late(look: usize) -> Option<Message> {
    let ((last_index, last_term), take, done) = match look {
        1 => ((SPLIT.index - 1, SPLIT.term), TAKES[0] - 1, true),
        2 => (AT, TAKES[0], false),
        _ => return None,
    };
    Some(Message::InstallSnapshot {
        term: 0,
        last_index,
        last_term,
        take: take_mark(take),
        open: Bytes::new(),
        file: Bytes::from_static(b"CURRENT"),
        offset: 8,
        total: 16,
        done,
        data: Bytes::from_static(b"late"),
    })
}

/// The leader's stream of P, which names the split, to a node with one slot.
fn streamed(case: Case) -> Story {
    let asks = case == Case::Asked;
    let stands_still = !matches!(case, Case::Waits | Case::Asked | Case::Closed);
    on_a_node(move |env| async move {
        let held = [range()];
        let (mut leader, from, core, sent) =
            task_at(&env, small_tables(LEADER_DIR), 7100, R2, &held).await;
        let disk = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
        let (mut receiver, to, asked, heard) = task_at(&env, disk, 7000, R2, &held).await;
        let spans = receiver.plan.hosted_at(R2).expect("hosted").to_vec();
        receiver.plan = Snapshots::new("/n1", ServerId(1), 1, NodeVariants::correct());
        receiver.plan.host(R2, spans);
        lock(&receiver.placeholders).insert(OTHER.0);
        if case == Case::Closed {
            let right = right_at(&env, "/right", SPLIT.index + 1).await;
            lock(&receiver.stores).insert(SPLIT.right, right);
        }
        fill(&from, 40).await;
        // The leader's own record is among the keys that its files hold.
        let mut batch = ananke_storage::WriteBatch::new();
        open_splits::record_into(from.prefix(), &[SPLIT], &mut batch);
        from.engine().write(batch, true).await.expect("the record");
        take(&env, &from, LEADER_DIR, TAKES[0]).await;
        leader.switching.open.set(R2, vec![SPLIT]);
        leader.open(R2, FOLLOWER, AT.0, AT.1).await;

        let mut story = Story::default();
        let (mut complete, mut first) = (None, None);
        let (mut rounds, store) = (0, &from);
        while leader.sending.contains_key(&(R2, FOLLOWER)) {
            rounds += 1;
            assert!(rounds <= ROUNDS, "the stream never ends: {story:?}");
            let mut idle = true;
            for chunk in arriving(&env, &sent).await {
                idle = false;
                let first = first.get_or_insert_with(|| chunk.clone());
                if case == Case::StandsStillTakenBack
                    && complete.is_none()
                    && matches!(chunk, Message::InstallSnapshot { done: true, .. })
                {
                    receiver.chunk(R2, asker(FOLLOWER), first.clone()).await;
                }
                if case == Case::StandsStillTwice && complete.is_some() {
                    receiver.chunk(R2, asker(FOLLOWER), chunk.clone()).await;
                }
                receiver.chunk(R2, asker(FOLLOWER), chunk).await;
            }
            while let Some(local) = asked.remove_first(|_| true) {
                let Local::Snapshot(SnapAnswer::Ready { open, .. }) = local else {
                    continue;
                };
                let named = !open.is_empty();
                story.looks.push(open);
                complete.get_or_insert_with(|| env.clock().now());
                let looks = story.looks.len();
                assert!(looks <= 2 * LOOKS, "the stream waits for ever: {story:?}");
                let (waits, closes) = match case {
                    Case::Waits => (looks <= LOOKS, looks == 1),
                    Case::Asked => (story.kept.is_none(), false),
                    Case::Closed => (false, false),
                    _ => (named, looks == LOOKS),
                };
                if closes && case == Case::StandsStillListed {
                    let right = right_at(&env, "/right-there", SPLIT.index + 1).await;
                    lock(&leader.stores).insert(SPLIT.right, right);
                } else if closes {
                    leader.switching.open.set(R2, Vec::new());
                }
                let (range, from) = (R2, FOLLOWER);
                let job = if waits {
                    SnapJob::SplitFirst {
                        range,
                        from,
                        stands_still,
                    }
                } else {
                    let mut repair = Box::new(r2_repair());
                    repair.term = repair.term.max(to.term());
                    let held = env.decision();
                    SnapJob::Finish {
                        range,
                        from,
                        repair,
                        held,
                    }
                };
                receiver.job(job).await;
                if case == Case::StandsStillCrossed
                    && let Some(chunk) = late(looks)
                {
                    receiver.chunk(R2, asker(FOLLOWER), chunk).await;
                }
                if let Case::StandsStillAnew(at, number, office) = case
                    && looks == 1
                {
                    leader.sending.remove(&(R2, FOLLOWER));
                    leader.plan.sent(R2, FOLLOWER);
                    if (at, number) != (AT, TAKES[0]) {
                        take_at(&env, store, LEADER_DIR, at, number).await;
                    }
                    if let Some(term) = office {
                        let offices = Offices::default();
                        offices.set(R2, office);
                        leader.offices = Some(offices);
                        // The replica has heard of that office from the leader's heartbeats.
                        let heard_of = ananke_raft::core::Persist {
                            term,
                            vote: None,
                            truncate_from: None,
                            append: Vec::new(),
                            config: None,
                            compact_to: None,
                            settled: false,
                            votes_again: false,
                        };
                        to.persist(&heard_of).await.expect("a persist");
                    }
                    leader.open(R2, FOLLOWER, at.0, at.1).await;
                }
            }
            if let Some(complete) = complete
                && asks
                && story.kept.is_none()
            {
                let first = Message::InstallSnapshot {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                    open: Bytes::new(),
                    file: Bytes::from_static(b"CURRENT"),
                    offset: 0,
                    total: 16,
                    done: false,
                    data: Bytes::from_static(b"first"),
                };
                receiver.chunk(OTHER.0, asker(OTHER.1), first).await;
                if !receiver.receiving.contains_key(&(R2, FOLLOWER)) {
                    let kept = env.clock().now().duration_since(complete);
                    story.kept = Some(kept.as_nanos() / receiver.chunk_timeout().as_nanos());
                }
            }
            for answer in arriving(&env, &heard).await {
                let Message::InstallSnapshotResponse { status, .. } = &answer else {
                    panic!("an answer to a chunk: {answer:?}");
                };
                if *status != SnapshotStatus::More {
                    story.told.push(*status);
                }
                idle &= *status == SnapshotStatus::Waiting;
                leader.response(R2, FOLLOWER, answer).await;
            }
            if idle {
                env.clock().sleep(leader.chunk_timeout()).await;
                leader.due().await;
            }
        }
        story.failed =
            core.count(|local| matches!(local, Local::Snapshot(SnapAnswer::Failed { .. })));
        story.whole = to
            .engine()
            .get(&key(&name(0)))
            .await
            .expect("a read")
            .is_some();
        let record = open_splits::recorded(&to).await.expect("the record");
        story.record = [record, receiver.switching.open.of(R2)];

        // The node starts again on what its disk holds of P. Of the right half's replica the crash
        // took back what it had applied last, for that was not synced.
        drop((receiver, to, asked, heard));
        let disk = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
        let (again, to, ..) = task_at(&env, disk, 7300, R2, &held).await;
        let right = right_at(&env, "/right-again", SPLIT.index).await;
        lock(&again.stores).insert(SPLIT.right, right);
        let start = |recorded: Vec<OpenSplit>| {
            let (table, recorded) = (OpenSplits::default(), vec![(R2, recorded)]);
            open_splits::start(&table, recorded, &again.stores, &again.marks);
            table.of(R2)
        };
        // Asked now, the node would not know that the split is closed.
        assert_eq!(start(vec![SPLIT]), [SPLIT]);
        story.restarted = start(open_splits::recorded(&to).await.expect("the record"));
        story
    })
    .0
}

/// The split is not applied for more looks than a stream may be told to start over. Each time that
/// the sender asks, the replica's log is looked at again for the entry that the stream names, and
/// the sender is told to wait. It takes no other checkpoint, and when the split is applied the same
/// stream is installed, with the split on record here. That the leader has the split open no longer
/// changes nothing: the replica makes its own right half all the same.
#[test]
fn a_stream_that_meets_an_open_split_waits_for_it_and_is_installed() {
    let story = streamed(Case::Waits);
    assert_eq!(story.looks, vec![vec![(28, 2)]; LOOKS + 1], "{story:?}");
    let mut told = vec![SnapshotStatus::Waiting; LOOKS];
    told.push(SnapshotStatus::Installed);
    assert_eq!(story.told, told, "{story:?}");
    assert_eq!((story.failed, story.kept), (0, None), "{story:?}");
    assert!(story.whole, "{story:?}");
    assert_eq!(story.record, [vec![SPLIT], vec![SPLIT]], "{story:?}");
    assert_eq!(story.restarted, [SPLIT], "{story:?}");
}

/// The replica stands still at a merge and applies nothing behind it, so it never applies the
/// split. It waits all the same, for its log may be the second copy that the right half has. Then
/// the leader has the split open no longer, since the right half has an entry of its own. The last
/// chunk, which the leader sends again, says so, and the same stream is installed. Nothing is on
/// record here then.
///
/// What closes a split at the leader can leave the leader's list as it is, until the right half has
/// another entry, and a quiet one has none. So the last chunk goes by what the leader's node has of
/// the right half as well.
///
/// Only the last chunk of the stream that waits says what is open now. One from its middle names
/// nothing, and neither does the last one of a take that ends before the split. Where these come
/// late, the stream waits on.
///
/// The leader need not come with that last chunk by itself. A late answer can take it back to the
/// beginning. It can have ended its stream and opened another one, whose first chunk says what was
/// open then. In both it hears that all is here but the last chunk, and sends that. And its next
/// stream can be of a later snapshot. It never comes back to the one that waits, so the later one
/// takes the place, and waits in turn. Later is what was sent later: a leader that lost its store
/// and leads again counts its takes from the beginning, and its checkpoint can end sooner.
///
/// A last chunk that comes twice has the replica's log looked at once.
// D-276
#[test]
fn a_replica_that_stands_still_is_installed_once_the_leader_has_the_split_open_no_longer() {
    for case in [
        Case::StandsStill,
        Case::StandsStillListed,
        Case::StandsStillCrossed,
        Case::StandsStillTakenBack,
        Case::StandsStillTwice,
        Case::StandsStillAnew(AT, TAKES[0], None),
        Case::StandsStillAnew(AT, TAKES[1], None),
        Case::StandsStillAnew((AT.0 + 1, AT.1), TAKES[1], None),
        Case::StandsStillAnew(AT, TAKES[0], Some(NEXT_OFFICE)),
        Case::StandsStillAnew(AT, 1, Some(NEXT_OFFICE)),
        Case::StandsStillAnew((AT.0 - 1, AT.1), 1, Some(NEXT_OFFICE)),
    ] {
        let mut story = streamed(case);
        let mut looks = vec![vec![(28, 2)]; LOOKS];
        looks.push(vec![]);
        assert_eq!(story.looks, looks, "{story:?}");
        let mut told = vec![SnapshotStatus::Waiting; LOOKS];
        told.push(SnapshotStatus::Installed);
        if case == Case::StandsStillTwice {
            // Each second one is told to wait as well, and that is all.
            assert!(story.told.len() > told.len(), "{story:?}");
            story.told.dedup();
            told.dedup();
        }
        assert_eq!(story.told, told, "{story:?}");
        assert_eq!((story.failed, story.kept), (0, None), "{story:?}");
        assert!(story.whole, "{story:?}");
        assert_eq!(story.record, [vec![], vec![]], "{story:?}");
        assert_eq!(story.restarted, [], "{story:?}");
    }
}

/// The node takes one stream at once, and another range asks for the slot while the split is not
/// applied. It gets the slot after ten chunk timeouts, as it would get one whose stream stands
/// still. The stream that waited begins again when the slot is free. That is one restart, and it
/// ends installed with no other checkpoint.
#[test]
fn a_stream_that_waits_for_a_split_gives_its_slot_up_and_is_installed_later() {
    let story = streamed(Case::Asked);
    let kept = story.kept.expect("the slot passes on");
    assert!((10..=12).contains(&kept), "{story:?}");
    let restarts = story
        .told
        .iter()
        .filter(|told| **told == SnapshotStatus::Restart);
    assert_eq!(restarts.count(), 1, "{story:?}");
    assert_eq!(
        story.told.last(),
        Some(&SnapshotStatus::Installed),
        "{story:?}"
    );
    assert_eq!(story.failed, 0, "{story:?}");
    assert!(story.whole, "{story:?}");
    assert_eq!(story.record, [vec![SPLIT], vec![SPLIT]], "{story:?}");
    assert_eq!(story.restarted, [SPLIT], "{story:?}");
}

/// The node knows that the split is closed, and the leader does not: its stream names the split,
/// and its files hold its own record of it. The install leaves the split out and takes the
/// leader's record away, in its switch. So the split stays closed when the node starts again,
/// though the crash took from it what it knew.
#[test]
fn a_closed_split_that_a_stream_still_names_is_not_open_again_after_a_restart() {
    let story = streamed(Case::Closed);
    assert_eq!(
        story.looks,
        [vec![(28, 2)]],
        "the stream names it: {story:?}"
    );
    assert_eq!(story.told, [SnapshotStatus::Installed], "{story:?}");
    assert!(story.whole, "{story:?}");
    assert_eq!(story.record, [vec![], vec![]], "{story:?}");
    assert_eq!(story.restarted, [], "{story:?}");
}

/// A start takes a range's record for what is open, but for a split that the node knows to be
/// closed: its replica of the right half is past the split's entry, or it has left the right
/// half. A replica that stands at the split's entry, and none at all, say nothing.
#[test]
fn a_start_opens_what_is_on_record_but_for_what_the_node_knows_to_be_closed() {
    let mark = Mark {
        excluded_at: 3,
        term: 4,
        vote: None,
    };
    for (applied, left, open) in [
        (None, false, true),
        (Some(SPLIT.index), false, true),
        (Some(SPLIT.index + 1), false, false),
        (None, true, false),
    ] {
        let (found, _) = on_a_node(move |env| async move {
            let stores: std::sync::Mutex<BTreeMap<_, Arc<RaftStore<_>>>> =
                std::sync::Mutex::default();
            if let Some(applied) = applied {
                let right = right_at(&env, "/right", applied).await;
                lock(&stores).insert(SPLIT.right, right);
            }
            let all = [(SPLIT.right, mark)];
            let marks = Marks::as_left(&all[..usize::from(left)]);
            let table = OpenSplits::default();
            open_splits::start(&table, vec![(R2, vec![SPLIT])], &stores, &marks);
            table.of(R2)
        });
        let expected = if open { vec![SPLIT] } else { vec![] };
        assert_eq!(found, expected, "applied {applied:?}, left {left}");
    }
}

/// The first entry of the right half's own closes the split, in the table and on record, and the
/// split's entry does not. Where another holds the parent nothing is written and the split stays
/// open: an install that is under way writes the record too.
#[test]
fn a_split_is_closed_on_record_and_never_under_anothers_hold() {
    let (seen, _) = on_a_node(|env| async move {
        let (task, store, ..) = task_on(&env, R2, &[]).await;
        let later = OpenSplit {
            right: RangeId(8),
            index: 29,
            term: 2,
        };
        let mut batch = ananke_storage::WriteBatch::new();
        open_splits::record_into(store.prefix(), &[SPLIT, later], &mut batch);
        store.engine().write(batch, true).await.expect("the record");
        task.switching.open.set(R2, vec![SPLIT, later]);
        let mut held = Some(task.switching.try_enter(R2).expect("nobody holds P"));
        let mut seen = Vec::new();
        for committed in [29, 28, 29] {
            open_splits::close(&task.switching, &task.stores, SPLIT.right, committed)
                .await
                .expect("the write");
            let on_record = open_splits::recorded(&store).await.expect("the record");
            assert_eq!(on_record, task.switching.open.of(R2), "at {committed}");
            seen.push(on_record);
            // The hold is let go behind the first try.
            drop(held.take());
        }
        (seen, later)
    });
    let (seen, later) = seen;
    assert_eq!(seen, [vec![SPLIT, later], vec![SPLIT, later], vec![later]]);
}

/// A node that had no replica of the range is given one by a snapshot that names an open split. It
/// can lead the range next, so it keeps the name: on its list, and on record in the switch that
/// makes the replica. A start reads it from there.
#[test]
fn a_placeholder_that_is_filled_keeps_the_splits_that_the_stream_named() {
    let split = OpenSplit {
        right: RangeId(8),
        ..SPLIT
    };
    let ((listed, started), _) = on_a_node(move |env| async move {
        let (mut task, _store, _local, _follower) = task_on(&env, R2, &[]).await;
        let named = Inbound {
            open: vec![split],
            ..Inbound::default()
        };
        task.receiving.insert((R9, FOLLOWER), named);
        placeholder_streamed(&mut task, &described(R9, "k1", "k2", 2), 2).await;
        let made = lock(&task.stores).get(&R9).cloned();
        let recorded = open_splits::recorded(&made.expect("the install made it")).await;
        let table = OpenSplits::default();
        let recorded = vec![(R9, recorded.expect("a list"))];
        open_splits::start(&table, recorded, &task.stores, &task.marks);
        (task.switching.open.of(R9), table.of(R9))
    });
    assert_eq!(listed, [split], "the list");
    assert_eq!(started, [split], "the record, as a start reads it");
}

//! What a leader does when its core asks for a snapshot from before its range's last merge.
// D-272, D-208

use super::*;

/// The index of the merge.
const MERGE: Index = 40;

fn before() -> RangeDescriptor {
    described(R2, "k0", "k1", 1)
}

fn after() -> RangeDescriptor {
    RangeDescriptor {
        since: 3,
        ..described(R2, "k0", "k2", 3)
    }
}

/// How the leader's store came past the merge.
#[derive(Clone, Copy, Debug)]
enum By {
    /// It applied the entry.
    Entry,
    /// It was fed a snapshot from behind it.
    Snapshot,
}

/// Puts what the merge's batch writes, with `merged` for the index, into R2's table of `store`.
async fn merges<E: Environment>(store: &RaftStore<E>, merged: &[u8]) {
    let mut batch = ananke_storage::WriteBatch::new();
    let prefix = store.prefix();
    batch.put(prefix.merged_key(), Bytes::copy_from_slice(merged));
    batch.put(prefix.descriptor_key(), after().encode());
    store.engine().write(batch, true).await.expect("the batch");
}

/// Whether `task` streams R2's snapshot at `at`, which lies whole on the disk as take `take`. If it does
/// not, it has asked the core for a new take.
async fn streams<E: Environment>(
    env: &E,
    task: &mut Task<E>,
    local: &Queue<crate::server::Local>,
    at: Index,
    take: u64,
) -> bool {
    let version = PathBuf::from(format!("/n1/snap-r2-{at}-{take}"));
    checkpoint_of(env, R2, at, Some(&before()), &version).await;
    ananke_raft::format::write_checkpoint_record(env, &version)
        .await
        .expect("the version's format record");
    task.open(R2, FOLLOWER, at, 2).await;
    let streams = task.sending.remove(&(R2, FOLLOWER)).is_some();
    task.plan.sent(R2, FOLLOWER);
    let anew = |word: &crate::server::Local| {
        matches!(
            word,
            crate::server::Local::Snapshot(SnapAnswer::Failed {
                range: R2,
                to: FOLLOWER,
                retake: true
            })
        )
    };
    let anew = local.remove_first(anew).is_some();
    assert_eq!(streams, !anew, "{at}: a stream or a new take, and not both");
    streams
}

/// The merge's own index is late enough. It makes no difference how the leader's store came past the
/// merge, nor that the node has started again since.
#[test]
fn a_leader_streams_no_snapshot_from_before_its_ranges_last_merge() {
    for by in [By::Entry, By::Snapshot] {
        let (asked, _) = on_a_node(move |env| async move {
            let (mut task, store, local, _follower) = task_on(&env, R2, &[before()]).await;
            let mut asked = vec![streams(&env, &mut task, &local, MERGE - 1, 1).await];
            match by {
                By::Entry => {
                    merges(&store, &MERGE.to_be_bytes()).await;
                    lock(&task.descriptors).insert(R2, after());
                }
                By::Snapshot => {
                    let at = Identity {
                        term: 2,
                        last_index: MERGE + 5,
                        last_term: 2,
                        take: TAKE,
                    };
                    let config = ananke_storage::EngineConfig::new(PathBuf::from("/leader"));
                    let of_r2 = KeyPrefix::group(R2.get());
                    let leader = RaftStore::open_dir(env.clone(), config, of_r2).await;
                    merges(&leader.expect("its store opens").0, &MERGE.to_be_bytes()).await;
                    let staged = completed(&mut task, R2, at);
                    checkpoint_of(&env, R2, MERGE + 5, Some(&after()), &staged).await;
                    task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                    assert_eq!(lock(&task.descriptors)[&R2], after(), "it is installed");
                    while local.remove_first(|_| true).is_some() {}
                }
            }
            for at in [MERGE - 1, MERGE, MERGE + 1] {
                asked.push(streams(&env, &mut task, &local, at, 2).await);
            }
            drop((task, store));
            let config = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
            let (mut task, _store, local, _follower) =
                task_at(&env, config, 7100, R2, &[after()]).await;
            for at in [MERGE - 1, MERGE, MERGE + 1] {
                asked.push(streams(&env, &mut task, &local, at, 3).await);
            }
            asked
        });
        let since_the_merge = [false, true, true];
        assert!(asked[0], "{by:?}, before the merge");
        assert_eq!(asked[1..4], since_the_merge, "{by:?}, behind it");
        assert_eq!(asked[4..], since_the_merge, "{by:?}, after a start");
    }
}

/// The right half of a merged range that was split again has gained its keys by a merge too, and there
/// is none in its own log. An index that cannot be read holds every snapshot back.
#[test]
fn a_range_without_a_merge_in_its_log_streams_what_it_has() {
    let asked = |merged: Option<&'static [u8]>| {
        let (streams, _) = on_a_node(move |env| async move {
            let (mut task, store, local, _follower) = task_on(&env, R2, &[after()]).await;
            if let Some(merged) = merged {
                merges(&store, merged).await;
            }
            streams(&env, &mut task, &local, MERGE - 1, 1).await
        });
        streams
    };
    assert!(asked(None), "no merge");
    assert!(!asked(Some(&[0xff; 8])), "an index above the snapshot's");
    assert!(!asked(Some(&[0; 7])), "an index that cannot be read");
}

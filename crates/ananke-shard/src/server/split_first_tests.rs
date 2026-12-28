//! What the `raft` task does with the splits that it is told are open (SHARD.md §5). A stream that
//! has completed names them, and so does the answer on which a node may delete its replica. Where
//! the replica holds such a split's entry and has not applied it, the entry goes first: the core
//! hears that it is committed, and is held neither for the install nor for the deletion.
// D-262

use ananke_env::sim::SimEnv;

use super::collection_tests::{X, described, plain, server_one, silent};
use super::*;
use crate::install::tests::on_a_node;

/// Server 1's core of X, which has heard of no commit past the entry at `applied`, 1 or none, and has
/// applied that one. Its log goes on to 6: the entries to 3 are of term 1, the later ones of term 2.
pub(super) fn behind(applied: Index) -> Raft {
    let config = RaftConfig {
        range: X.get(),
        ..RaftConfig::default()
    };
    let entries = (1..=6)
        .map(|index| Entry {
            term: if index <= 3 { 1 } else { 2 },
            index,
            payload: Payload::Noop,
        })
        .collect();
    let mut core = Raft::new(ServerId(1), plain(&[1, 2, 3]), config, 7);
    core.step(Input::Message {
        from: ServerId(2),
        message: Message::AppendEntries {
            term: 2,
            prev_index: 0,
            prev_term: 0,
            entries,
            commit: applied,
            sent: 1,
            settled: false,
        },
        now: 1,
    });
    if applied > 0 {
        core.step(Input::Applied(applied));
    }
    let stands = (core.last_index(), core.commit(), core.applied());
    assert_eq!(stands, (6, applied, applied));
    core
}

/// `core` hears what `host` makes of `local`, which is that the entry at `index` is committed.
fn hears(host: &ServerHost<SimEnv>, core: &mut Raft, local: Local, index: Index, what: &str) {
    let input = host.local_input(local, core);
    let Some(input @ Input::Committed { .. }) = input else {
        panic!("{what}: the core hears of a commit, not {input:?}")
    };
    core.step(input);
    assert_eq!(core.commit(), index, "{what}");
}

/// `host`'s store and `core` apply the log through `last`.
async fn applies(host: &ServerHost<SimEnv>, core: &mut Raft, last: Index) {
    let store = lock(&host.stores)[&X].clone();
    for index in store.applied() + 1..=last {
        let applied = store.apply(index, WriteBatch::new()).await;
        applied.expect("an apply");
    }
    core.step(Input::Applied(last));
}

/// A stream of X has completed. Of the splits that it names, the last one that the replica holds
/// and has not applied goes before the install: the stream is told to wait, no hold is taken, and
/// the core hears of the commit. Once that split is applied, the same answer takes the hold and
/// has the stream installed. A split counts by its index and its term. One that is applied, one
/// where the log has an entry of another term and one past the log's end hold nothing up.
#[test]
fn the_last_split_that_a_stream_names_and_the_replica_has_not_applied_goes_before_the_install() {
    for (what, open, first) in [
        ("no split is named", vec![], None),
        ("the split is applied", vec![(1, 1)], None),
        ("the entry there is another", vec![(3, 2)], None),
        ("the log ends before it", vec![(7, 2)], None),
        ("the log holds it", vec![(3, 1)], Some(3)),
        ("the log holds two", vec![(2, 1), (5, 2)], Some(5)),
        (
            "it holds one of four",
            vec![(1, 1), (3, 1), (5, 1), (7, 2)],
            Some(3),
        ),
    ] {
        on_a_node(move |env| async move {
            let held = described(1, &[1, 2, 3]);
            let (host, _) = server_one(&env, &held, &Queue::new()).await;
            let mut core = behind(1);
            let ready = || {
                Local::Snapshot(SnapAnswer::Ready {
                    range: X,
                    from: ServerId(2),
                    at: Identity {
                        term: 2,
                        last_index: 30,
                        last_term: 2,
                        take: 0,
                    },
                    open: open.clone(),
                })
            };
            let told = || -> Vec<SnapJob> {
                std::iter::from_fn(|| host.snaps.remove_first(|_| true)).collect()
            };
            if let Some(index) = first {
                let work = host.local_core(&ready(), &core);
                assert!(matches!(work, CoreWork::Step), "{what}: no hold is taken");
                assert!(
                    matches!(
                        told()[..],
                        [SnapJob::SplitFirst {
                            range: X,
                            from: ServerId(2),
                            stands_still: false,
                        }]
                    ),
                    "{what}: the stream waits"
                );
                hears(&host, &mut core, ready(), index, what);
                applies(&host, &mut core, index).await;
            }
            let work = host.local_core(&ready(), &core);
            assert!(
                matches!(work, CoreWork::Hold(HeldFor::Install)),
                "{what}: the core is held"
            );
            assert!(
                matches!(told()[..], [SnapJob::Finish { range: X, .. }]),
                "{what}: the stream is installed"
            );
        });
    }
}

/// The same where the replica stands still at a merge below the split. It applies neither, and all
/// the same no hold is taken while the stream names the split: its log may be the second copy that
/// the right half has. The stream waits, and hears that this replica waits in vain. Once the split
/// is named no longer, the core is held and the stream installed.
// D-NNN
#[test]
fn a_replica_that_stands_still_below_a_split_waits_until_the_stream_names_it_no_longer() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = behind(1);
        core.step(Input::Stalled { index: 2 });
        assert!(core.stalled(), "the core has the word");
        let mut looks = |open: &[(Index, Term)]| {
            let ready = || {
                Local::Snapshot(SnapAnswer::Ready {
                    range: X,
                    from: ServerId(2),
                    at: Identity {
                        term: 2,
                        last_index: 30,
                        last_term: 2,
                        take: 0,
                    },
                    open: open.to_vec(),
                })
            };
            let held = matches!(
                host.local_core(&ready(), &core),
                CoreWork::Hold(HeldFor::Install)
            );
            if let Some(input) = host.local_input(ready(), &core) {
                core.step(input);
            }
            let told: Vec<SnapJob> =
                std::iter::from_fn(|| host.snaps.remove_first(|_| true)).collect();
            (held, told)
        };
        for look in 1..=3 {
            let (held, told) = looks(&[(3, 1)]);
            assert!(!held, "no hold is taken at look {look}");
            assert!(
                matches!(
                    told[..],
                    [SnapJob::SplitFirst {
                        range: X,
                        from: ServerId(2),
                        stands_still: true,
                    }]
                ),
                "the stream waits, and hears why, at look {look}"
            );
        }
        let (held, told) = looks(&[]);
        assert!(held, "nothing is named any more");
        assert!(matches!(told[..], [SnapJob::Finish { range: X, .. }]));
    });
}

/// Whether `host` holds `core` for the deletion that `proof` allows, and whether it tells the `apply`
/// task to delete.
fn deletes(host: &ServerHost<SimEnv>, proof: &RemovalProof, core: &Raft) -> (bool, bool) {
    let work = host.local_core(&Local::RemovalVerified(proof.clone()), core);
    let told = (host.jobs).remove_first(|job| matches!(job.work, ApplyWork::Collect(_)));
    (
        matches!(work, CoreWork::Hold(HeldFor::Removal)),
        told.is_some(),
    )
}

/// An answer proves that server 1 is out of X, and names a split that the replica holds and has not
/// applied. The replica is not deleted: its core hears of the commit first. While the split is
/// committed and not applied the deletion waits still, and once it is applied the same proof has
/// the core held and the replica deleted. With no split named that is so at once.
#[test]
fn a_replica_is_deleted_only_after_the_split_that_the_answer_names() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = behind(1);
        let unnamed = silent(&env, &mut host);
        let mut named = unnamed.clone();
        named.open = vec![(3, 1)];
        let asked = |proof: &RemovalProof, core: &Raft| deletes(&host, proof, core);
        assert_eq!(asked(&unnamed, &core), (true, true), "no split is named");
        assert_eq!(asked(&named, &core), (false, false), "the split goes first");
        let proof = Local::RemovalVerified(named.clone());
        hears(&host, &mut core, proof, 3, "the split of the answer");
        assert_eq!(asked(&named, &core), (false, false), "it is not applied");
        applies(&host, &mut core, 3).await;
        assert_eq!(asked(&named, &core), (true, true), "it is applied");
    });
}

/// The same where the replica stands still at a merge below the split. It never applies the split, so
/// the deletion waits while an answer names it, and goes ahead on the first that does not. Whatever
/// else the replica knows to be committed and has not applied, it waits for none of that.
// D-NNN
#[test]
fn a_replica_that_stands_still_is_deleted_once_no_answer_names_a_split_that_it_holds() {
    on_a_node(|env| async move {
        let held = described(1, &[1, 2, 3]);
        let (mut host, _) = server_one(&env, &held, &Queue::new()).await;
        let mut core = behind(1);
        let unnamed = silent(&env, &mut host);
        let mut named = unnamed.clone();
        named.open = vec![(3, 1)];
        core.step(Input::Committed { index: 4, term: 2 });
        assert_eq!((core.commit(), core.applied()), (4, 1));
        let asked = |proof: &RemovalProof, core: &Raft| deletes(&host, proof, core);
        let goes_on = (false, false);
        assert_eq!(asked(&unnamed, &core), goes_on, "it applies what it can");
        core.step(Input::Stalled { index: 2 });
        assert!(core.stalled(), "the core has the word");
        for look in 1..=3 {
            let what = format!("its log may be the right half's second copy, look {look}");
            assert_eq!(asked(&named, &core), (false, false), "{what}");
        }
        assert_eq!(asked(&unnamed, &core), (true, true), "no split is open");
    });
}

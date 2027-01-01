//! What a node has promised of a range while an old replica of another one lies over its keys
//! (SHARD.md §5, Q22, Q27).
//!
//! Server 1 is the node. It holds [`X`], whose span has all the keys of [`R`], and as R's
//! placeholder it has voted for server 3 in [`TERM`]. Until X is gone it has to refuse the snapshot
//! that would make its replica of R. Each step on that way leaves the vote as it was, in memory,
//! which the node's next answer rests on, and on the disk, which its next start reads. So server 2,
//! which asks in the same term, never has a vote too.
// D-255: a node asks at once about an old replica that stands in the way of a new one.

use ananke_env::StartOver;
use ananke_env::sim::SimEnv;

use super::collection_tests::{X, described, server_one, silent, snapshot_task};
use super::*;
use crate::collection::RemovalProof;
use crate::install::tests::{collects, on_a_node, placeholder_streamed};
use crate::round::Stamps;

/// The range that server 1 has no replica of: the upper half of X's keys.
pub(super) const R: RangeId = RangeId(9);

/// The term in which server 1 has voted, and which server 3 then leads.
pub(super) const TERM: Term = 5;

/// What server 1 has promised of R.
const VOTE: Promise = Promise {
    term: TERM,
    vote: Some(ServerId(3)),
};

/// R as its snapshot has it.
pub(super) fn right() -> RangeDescriptor {
    RangeDescriptor {
        range: R,
        start: user_key(b"k5"),
        ..described(2, &[1, 2, 3])
    }
}

/// What server 1 answers `candidate`, which asks for its vote for R in [`TERM`], once what it writes
/// for that is on the disk: the answer's term, and whether it is a vote.
pub(super) async fn asked(
    env: &SimEnv,
    host: &ServerHost<SimEnv>,
    candidate: u64,
) -> Option<(Term, bool)> {
    let answer = host.candidate_asks(&Unheld {
        range: R,
        from: ServerId(candidate),
        sender: None,
        message: Message::RequestVote {
            term: TERM,
            last_index: 40,
            last_term: 2,
            transfer: false,
            asker: None,
        },
        stamps: Stamps {
            decided: env.decision(),
            received: None,
        },
    });
    if let Some(write) = answer.persist {
        write.await.expect("written");
    }
    let mut sent = answer.early.iter().chain(&answer.later);
    sent.find_map(|output| match output {
        Output::Send {
            message: Message::RequestVoteResponse { term, granted, .. },
            ..
        } => Some((*term, *granted)),
        _ => None,
    })
}

/// What server 1 has promised of R in memory, and what a start would find on its disk of every range
/// that it has no replica of.
async fn promised(
    host: &ServerHost<SimEnv>,
    disk: &RaftStore<SimEnv>,
) -> (Promise, Vec<(RangeId, Promise)>) {
    let found = discover_ranges(disk.engine(), &[]).await.expect("a scan");
    (host.switching.promise(R), found.promises)
}

/// Server 1 once it has voted for server 3: its host, its `snapshot` task, its disk through X's
/// store, and the proof that X's group has dropped it.
async fn voted(
    env: &SimEnv,
) -> (
    ServerHost<SimEnv>,
    install::Task<SimEnv>,
    Arc<RaftStore<SimEnv>>,
    RemovalProof,
) {
    let local = Queue::new();
    let (mut host, _) = server_one(env, &described(1, &[1, 2, 3]), &local).await;
    let disk = lock(&host.stores)[&X].clone();
    let (marks, unread) = (Marks::default(), BTreeSet::new());
    let votes = votes::Votes::new(env, disk.clone(), marks, unread, &host.raft);
    host.votes = Some(votes);
    let proof = silent(env, &mut host);
    let task = snapshot_task(env, &host, &local);
    // Until then the node may not have heard a leader that is there.
    env.clock().sleep(Duration::from_secs(1)).await;
    assert_eq!(asked(env, &host, 3).await, Some((TERM, true)));
    (host, task, disk, proof)
}

/// A refused snapshot of R leaves the vote as it was, in memory and on the disk.
#[test]
fn a_refused_snapshot_leaves_the_vote_that_the_node_gave_in_its_range() {
    let ((second, kept), trace) = on_a_node(|env| async move {
        let (host, mut task, disk, _) = voted(&env).await;
        placeholder_streamed(&mut task, &right(), TERM).await;
        let kept = promised(&host, &disk).await;
        (asked(&env, &host, 2).await, kept)
    });
    let refused = trace.iter().filter(|record| {
        let reason = match &record.event {
            TraceEvent::RaftSnapshotStartOver { reason, .. } => Some(reason),
            _ => None,
        };
        reason == Some(&StartOver::Overlaps)
    });
    assert_eq!(refused.count(), 1, "X is in the way of R's snapshot");
    assert_eq!(
        second,
        Some((TERM, false)),
        "after the refusal server 2 asks in the term of server 3's vote"
    );
    assert_eq!(kept, (VOTE, vec![(R, VOTE)]), "in memory and on the disk");
}

/// The deletion of X leaves the vote as it was, in memory and on the disk, and the replica of R that
/// the node makes after it starts in the vote's term with the vote.
#[test]
fn a_deleted_replica_leaves_the_vote_given_behind_it_and_the_new_one_starts_with_that_vote() {
    let ((second, kept, starts), _) = on_a_node(|env| async move {
        let (host, mut task, disk, proof) = voted(&env).await;
        assert!(collects(&mut task, proof).await, "X is deleted");
        let kept = promised(&host, &disk).await;
        let second = asked(&env, &host, 2).await;
        placeholder_streamed(&mut task, &right(), TERM).await;
        let made = lock(&host.stores).get(&R).cloned();
        let starts = made.map(|store| (store.term(), store.vote()));
        (second, kept, starts)
    });
    assert_eq!(
        second,
        Some((TERM, false)),
        "after the deletion server 2 asks in the term of server 3's vote"
    );
    assert_eq!(kept, (VOTE, vec![(R, VOTE)]), "in memory and on the disk");
    assert_eq!(
        starts,
        Some((TERM, VOTE.vote)),
        "the new replica can give no second vote in that term"
    );
}

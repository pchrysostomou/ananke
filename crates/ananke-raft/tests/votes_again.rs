//! The two checks of a store that was built after a loss and votes again (D-315), on traces that are made by hand: it is
//! silent from the loss to the word, and the word does not come before it holds its committed fence.
// D-315: a store that was built after a loss votes again.

use ananke_env::TraceEvent;
use ananke_raft::invariants::{commit_majority, no_vote_after_a_loss, votes_again_behind_a_fence};

/// Server 1 leads term 3, and server 2 is the one whose store is lost.
fn lost() -> TraceEvent {
    TraceEvent::RaftRefused {
        server: 2,
        reason: "the store lost its state".to_owned(),
    }
}

fn fenced(term: u64) -> TraceEvent {
    TraceEvent::RaftFenced {
        server: 1,
        range: 7,
        term,
        follower: 2,
        index: 5,
    }
}

fn committed(server: u64, index: u64) -> TraceEvent {
    TraceEvent::RaftCommit {
        server,
        range: 7,
        term: 3,
        index,
    }
}

fn holds(index: u64, entry_term: u64) -> TraceEvent {
    TraceEvent::RaftAppend {
        server: 2,
        range: 7,
        index,
        entry_term,
        hash: 0,
    }
}

fn again(range: u64) -> TraceEvent {
    TraceEvent::RaftVotesAgain {
        server: 2,
        range,
        term: 3,
        last_index: 5,
    }
}

fn yes(pre: bool) -> TraceEvent {
    TraceEvent::RaftVote {
        server: 2,
        range: 7,
        term: 4,
        candidate: 3,
        granted: true,
        pre,
    }
}

fn leads() -> TraceEvent {
    TraceEvent::RaftLeader {
        server: 2,
        range: 7,
        term: 4,
        last_index: 5,
    }
}

#[test]
fn the_vote_comes_back_behind_a_committed_fence_that_the_store_holds() {
    let right = [lost(), fenced(3), holds(5, 3), committed(1, 5), again(7)];
    votes_again_behind_a_fence(&right).unwrap();
    let covered = TraceEvent::RaftSnapshot {
        server: 2,
        range: 7,
        last_index: 6,
        last_term: 3,
        taken: false,
    };
    votes_again_behind_a_fence(&[lost(), fenced(3), committed(1, 6), covered, again(7)]).unwrap();
    let cut = TraceEvent::RaftTruncate {
        server: 2,
        range: 7,
        from_index: 5,
    };
    let none = "no fence stands behind its loss";
    let open = "its fence is not committed";
    let bare = "the store does not hold its fence";
    let wrong = [
        (vec![lost(), holds(5, 3), committed(1, 5), again(7)], none),
        // The fence of another term says nothing in this one, and one from before the last loss says nothing of it.
        (
            vec![lost(), fenced(2), holds(5, 3), committed(1, 5), again(7)],
            none,
        ),
        (
            vec![
                lost(),
                fenced(3),
                committed(1, 5),
                lost(),
                holds(5, 3),
                again(7),
            ],
            none,
        ),
        (
            vec![lost(), fenced(3), holds(5, 3), committed(1, 4), again(7)],
            open,
        ),
        // Not the leader of the fence knows that it is committed.
        (
            vec![lost(), fenced(3), holds(5, 3), committed(4, 5), again(7)],
            open,
        ),
        (
            vec![lost(), fenced(3), holds(4, 3), committed(1, 5), again(7)],
            bare,
        ),
        // Another entry stands there, or it was cut off, or the lost store held it.
        (
            vec![lost(), fenced(3), holds(5, 2), committed(1, 5), again(7)],
            bare,
        ),
        (
            vec![
                lost(),
                fenced(3),
                holds(5, 3),
                cut,
                committed(1, 5),
                again(7),
            ],
            bare,
        ),
        (
            vec![holds(5, 3), lost(), fenced(3), committed(1, 5), again(7)],
            bare,
        ),
    ];
    for (trace, words) in wrong {
        let why = votes_again_behind_a_fence(&trace).expect_err(words);
        assert!(why.ends_with(words), "{why}, and not {words}: {trace:?}");
    }
}

#[test]
fn a_store_is_silent_from_the_loss_to_the_word() {
    for (does, words) in [
        (yes(false), "gave server 3 its vote in term 4"),
        (yes(true), "gave server 3 its pre-vote in term 4"),
        (leads(), "led term 4"),
    ] {
        no_vote_after_a_loss(&[lost(), again(7), does.clone()]).unwrap();
        for early in [
            vec![lost(), does.clone()],
            // The word of another range, and the word that the store before the last loss had.
            vec![lost(), again(8), does.clone()],
            vec![lost(), again(7), lost(), does.clone()],
        ] {
            let why = no_vote_after_a_loss(&early).expect_err(words);
            assert!(why.contains(words), "{why}: {early:?}");
        }
    }
}

/// Server 2's first store held a joint entry that nobody committed, and was lost. The next one never held it, votes again
/// and leads. Its commits are asked by the voters that its own log names, and not by those of the store before.
#[test]
fn a_leader_on_a_rebuilt_store_is_not_asked_by_the_voters_that_the_lost_one_held() {
    let joint = TraceEvent::RaftConfig {
        server: 2,
        range: 7,
        index: 1,
        old: vec![1, 2, 3],
        new: vec![2, 3, 5],
        joint: true,
        learners: Vec::new(),
    };
    let on = |server| TraceEvent::RaftAppend {
        server,
        range: 7,
        index: 1,
        entry_term: 4,
        hash: 0,
    };
    let commit = TraceEvent::RaftCommit {
        server: 2,
        range: 7,
        term: 4,
        index: 1,
    };
    let both = [joint.clone(), lost(), leads(), on(1), on(3), commit.clone()];
    assert_eq!(commit_majority(&both, 3), Ok(()), "two of three hold it");
    let one = [joint.clone(), lost(), leads(), on(3), commit.clone()];
    assert!(commit_majority(&one, 3).is_err(), "one of three holds it");
    let kept = [joint, leads(), on(1), on(3), commit];
    let why = commit_majority(&kept, 3).expect_err("the store that holds the joint entry leads");
    assert!(why.contains("joint with [2, 3, 5]"), "{why}");
}

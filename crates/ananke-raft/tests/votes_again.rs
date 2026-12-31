//! The two checks of a store that was built after a loss and votes again (D-315), on traces that are made by hand: it is
//! silent from the loss to the word, and the word does not come before it holds its committed fence.
// D-315: a store that was built after a loss votes again.

use ananke_env::TraceEvent;
use ananke_raft::invariants::{
    Traced, commit_majority, no_vote_after_a_loss, votes_again_behind_a_fence,
};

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
        restored: false,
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
    let both = [joint.clone(), lost(), leads(), on(2), on(1), commit.clone()];
    assert_eq!(commit_majority(&both, 3), Ok(()), "two of three hold it");
    let one = [joint.clone(), lost(), leads(), on(2), commit.clone()];
    assert!(commit_majority(&one, 3).is_err(), "one of three holds it");
    let kept = [joint, leads(), on(2), on(1), commit];
    let why = commit_majority(&kept, 3).expect_err("the store that holds the joint entry leads");
    assert!(why.contains("joint with [2, 3, 5]"), "{why}");
}

/// The right half of a split has no word of its own. It votes on a rebuilt store where the split's entry lies behind the
/// index that its parent's word names, and nowhere else.
// D-316
#[test]
fn a_right_half_votes_without_a_word_where_the_split_lies_behind_its_parents() {
    let word = |range, last_index| TraceEvent::RaftVotesAgain {
        server: 2,
        range,
        term: 4,
        last_index,
        restored: false,
    };
    let split = |range, right, index| TraceEvent::RangeSplit {
        range,
        right,
        key: b"m".to_vec().into(),
        index,
    };
    let says = |range| TraceEvent::RaftReseeded { server: 2, range };
    let gone = |range| TraceEvent::RangeRemoved {
        range,
        generation: 2,
        incarnation: 1,
        cause: ananke_env::RangeRemovedCause::Merged,
        kept: None,
    };
    let yes = TraceEvent::RaftVote {
        server: 2,
        range: 9,
        term: 4,
        candidate: 3,
        granted: true,
        pre: false,
    };
    let refused = || TraceEvent::RaftRefused {
        server: 2,
        reason: String::new(),
    };
    let asked = |events: &[(u64, TraceEvent)]| {
        let mut events = events.to_vec();
        events.push((2, yes.clone()));
        let traced = events
            .iter()
            .map(|(node, event)| Traced::new(Some(*node), event));
        no_vote_after_a_loss(traced)
    };
    let right: [Vec<(u64, TraceEvent)>; 4] = [
        vec![(2, refused()), (2, word(7, 5)), (2, split(7, 9, 6))],
        // A crash cut the record of server 2, and another server has it.
        vec![(2, refused()), (2, word(7, 5)), (1, split(7, 9, 6))],
        // The parent is a right half itself, and is gone when its own right half votes.
        vec![
            (2, refused()),
            (2, word(7, 5)),
            (2, split(7, 8, 6)),
            (2, split(8, 9, 1)),
            (2, gone(8)),
        ],
        // Its store says that it was built after a loss, and it has a word of its own.
        vec![
            (2, refused()),
            (2, split(7, 9, 6)),
            (2, says(9)),
            (2, word(9, 7)),
        ],
    ];
    for events in right {
        assert_eq!(asked(&events), Ok(()), "{events:?}");
    }
    let wrong: [Vec<(u64, TraceEvent)>; 5] = [
        // The entry is the last one that the parent held as it was told, or is behind none.
        vec![(2, refused()), (2, word(7, 6)), (2, split(7, 9, 6))],
        vec![(2, refused()), (2, split(7, 9, 6))],
        // The store says that it was built after a loss, and nobody has told it yet.
        vec![
            (2, refused()),
            (2, word(7, 5)),
            (2, split(7, 9, 6)),
            (2, says(9)),
        ],
        // The word is that of another server, or of the store before the last loss.
        vec![(1, refused()), (2, refused()), (1, split(7, 9, 6))],
        vec![
            (2, refused()),
            (2, word(7, 5)),
            (2, split(7, 9, 6)),
            (2, refused()),
        ],
    ];
    for events in wrong {
        let why = asked(&events).expect_err("a vote too early");
        let words = "gave server 3 its vote in term 4 of group 9";
        assert!(why.contains(words), "{why}: {events:?}");
    }
}

/// Range 7 was split under a leader whose node had the numbers from 12 on, and range 12 under one whose node had those
/// from 9 on. So the last right half has a lower number than its parent. Both splits lie behind the word, and it votes.
/// It does not where the first of the two lies before the word, nor where the splits go round in a ring, as only a wrong
/// trace has them: the way up has an end there too.
// D-316: each node takes the numbers of its splits from a lease of its own.
#[test]
fn a_right_half_with_a_lower_number_than_its_parent_votes_by_the_word_above_them() {
    let split = |range, right, index| TraceEvent::RangeSplit {
        range,
        right,
        key: b"m".to_vec().into(),
        index,
    };
    let yes = TraceEvent::RaftVote {
        server: 2,
        range: 9,
        term: 4,
        candidate: 3,
        granted: true,
        pre: false,
    };
    let asked = |splits: [TraceEvent; 2]| {
        let [first, second] = splits;
        // The word was said at index 5, and server 1 has the records of both splits.
        let events = [lost(), again(7), first, second, yes.clone()];
        let on = [2, 2, 1, 1, 2].map(Some);
        no_vote_after_a_loss(
            on.into_iter()
                .zip(&events)
                .map(|(on, it)| Traced::new(on, it)),
        )
    };
    assert_eq!(asked([split(7, 12, 6), split(12, 9, 1)]), Ok(()));
    for (which, splits) in [
        ("before the word", [split(7, 12, 5), split(12, 9, 1)]),
        ("in a ring", [split(12, 9, 6), split(9, 12, 6)]),
    ] {
        let why = asked(splits).expect_err(which);
        let words = "gave server 3 its vote in term 4 of group 9";
        assert!(why.contains(words), "{which}: {why}");
    }
}

/// A start that reads the word from its disk is asked for the fence as its leader is. The disk does not say the leader's
/// term, so a fence of an earlier one will do, and it lies no further than the index that the store keeps.
// D-316
#[test]
fn a_start_that_makes_a_word_up_is_caught() {
    let reads = |term, last_index| TraceEvent::RaftVotesAgain {
        server: 2,
        range: 7,
        term,
        last_index,
        restored: true,
    };
    let behind = [lost(), fenced(3), holds(5, 3), committed(1, 5)];
    let then =
        |more: &[TraceEvent]| votes_again_behind_a_fence([&behind[..], more].concat().iter());
    // The crash cut the word itself, or it is in the trace.
    then(&[reads(3, 5), reads(6, 5)]).unwrap();
    then(&[again(7), reads(6, 5)]).unwrap();
    let none = "by the word on its disk, and no fence stands behind its loss";
    let wrong = [
        (
            vec![lost(), holds(5, 3), committed(1, 5), reads(3, 5)],
            none,
        ),
        ([&behind[..], &[reads(2, 5)]].concat(), none),
        ([&behind[..], &[reads(3, 4)]].concat(), none),
        ([&behind[..], &[lost(), reads(3, 5)]].concat(), none),
        (
            vec![lost(), fenced(3), holds(5, 3), committed(1, 4), reads(3, 5)],
            "and its fence is not committed",
        ),
        (
            vec![lost(), fenced(3), committed(1, 5), reads(3, 5)],
            "and the store does not hold its fence",
        ),
        (
            [&behind[..], &[again(7), reads(3, 6)]].concat(),
            "was said at index 6, and its leader said it at 5",
        ),
    ];
    for (trace, words) in wrong {
        let why = votes_again_behind_a_fence(&trace).expect_err(words);
        assert!(why.ends_with(words), "{why}, and not {words}: {trace:?}");
    }
    // The store votes from that line on, and its right halves by the greater of the two indexes.
    no_vote_after_a_loss(&[lost(), reads(3, 5), yes(false)]).unwrap();
}

//! What check 20 asks of a placeholder that may vote, on traces written by hand (D-251).
//!
//! Node 3 has a placeholder of range 30, for which the nodes 1 and 2 stand. The tests of a
//! placeholder that may not vote are beside the check's other tests, from before it could.

use ananke_env::Environment;
use ananke_env::sim::{Sim, SimConfig};

use super::*;

/// Range 30's vote, or refusal, by node 3.
fn vote(term: u64, candidate: u64, pre: bool) -> TraceRecord {
    record(
        3,
        TraceEvent::RaftVote {
            server: 3,
            range: 30,
            term,
            candidate,
            granted: true,
            pre,
        },
    )
}

/// What node 3 says that it has promised.
fn promised(term: u64, vote: Option<u64>) -> TraceRecord {
    let range = 30;
    record(3, TraceEvent::RangePromised { range, term, vote })
}

/// The replica of range 30 on node 3 says its term, told by a message or not.
fn term(term: u64, role: &'static str, told: bool) -> TraceRecord {
    let received = told.then(|| {
        let mut sim = Sim::new(SimConfig::new(1));
        let node = sim.add_node();
        sim.env(node).decision()
    });
    record(
        3,
        TraceEvent::RaftTerm {
            server: 3,
            range: 30,
            term,
            role,
            received,
        },
    )
}

fn made() -> TraceRecord {
    created(3, 30, b"m", b"z", 1, &[1, 2, 3])
}

/// Node 3 has a placeholder, and gives node 1 its vote in term 2, as the correct node does it.
fn voted() -> Vec<TraceRecord> {
    vec![
        restated(3, &[2]),
        placeholder(3, 30),
        promised(0, None),
        vote(2, 1, true),
        promised(2, Some(1)),
        vote(2, 1, false),
    ]
}

/// Check 20 over [`voted`] and `rest`.
fn after_a_vote(rest: impl IntoIterator<Item = TraceRecord>) -> Result<(), String> {
    let mut records = voted();
    records.extend(rest);
    check_20(&records)
}

/// `outcome` is a violation of check 20, and its words have `says`.
#[track_caller]
fn names(outcome: Result<(), String>, says: &str) {
    let why = outcome.expect_err("check 20 passes");
    assert!(
        why.starts_with("placeholder votes once: ") && why.contains(says),
        "{why}"
    );
}

#[test]
fn a_placeholder_that_has_held_nothing_votes_once_in_each_term_and_over_a_restart() {
    after_a_vote([
        // Asked again, it says yes again, and a later term is another vote.
        vote(2, 1, false),
        vote(3, 2, true),
        promised(3, Some(2)),
        vote(3, 2, false),
        // The node starts again, and has its promise.
        restated(3, &[2]),
        placeholder(3, 30),
        promised(3, Some(2)),
        vote(3, 2, false),
    ])
    .unwrap();
    // A vote was on the disk at a crash, and its record is not in the trace.
    let on_the_disk = [
        restated(3, &[2]),
        placeholder(3, 30),
        promised(3, Some(2)),
        vote(3, 2, false),
    ];
    after_a_vote(on_the_disk).unwrap();
}

#[test]
fn a_vote_that_is_not_the_last_promise_kept_is_named() {
    let last = "the last promise that it has kept is its vote in term 2 to node 1";
    names(after_a_vote([vote(2, 2, false)]), last);
    names(after_a_vote([vote(3, 1, false)]), last);
    names(after_a_vote([vote(1, 1, false)]), last);
    names(
        after_a_vote([vote(2, 2, true)]),
        "having promised its vote in term 2",
    );
    // One that keeps nothing says nothing, and is named by its first pre-vote.
    let silent = [placeholder(3, 30), vote(2, 1, true)];
    names(check_20(&silent), "having said nothing since its start");
    names(
        after_a_vote([restated(3, &[2]), placeholder(3, 30), vote(3, 1, true)]),
        "having said nothing since its start",
    );
}

#[test]
fn a_promise_that_a_restart_has_lost_is_named_before_a_second_candidate_asks() {
    for lost in [promised(0, None), promised(2, None), promised(2, Some(2))] {
        names(
            after_a_vote([restated(3, &[2]), placeholder(3, 30), lost]),
            "and it had promised its vote in term 2 to node 1",
        );
    }
}

/// A vote that lands on the disk after the replica was made takes the replica's own vote away. The
/// node says so as it says any promise, once the write is done.
#[test]
fn a_promise_beside_a_replica_is_named() {
    let goes_on = || {
        [
            made(),
            term(2, "follower", false),
            term(4, "follower", true),
        ]
    };
    after_a_vote(goes_on()).unwrap();
    let words = "says that its placeholder has promised its vote in term 5 to node 2 for range 30, \
                 and it holds a replica of the range";
    let late = goes_on().into_iter().chain([promised(5, Some(2))]);
    names(after_a_vote(late), words);
    // Also where no vote was given before it, and where a start has named the replica.
    names(check_20(&[made(), promised(5, Some(2))]), words);
    names(
        check_20(&[restated(3, &[2, 30]), promised(5, Some(2))]),
        words,
    );
}

#[test]
fn a_node_that_has_held_the_range_or_lost_a_store_votes_for_nobody() {
    let again = [placeholder(3, 30), promised(0, None), vote(9, 1, true)];
    let left = [made(), term(2, "follower", false), removed(3, 30)];
    names(
        after_a_vote(left.into_iter().chain(again.clone())),
        "from its placeholder, having held a replica of the range before",
    );
    let lost = [refused(3), restated(3, &[2])];
    names(
        after_a_vote(lost.into_iter().chain(again)),
        "from its placeholder, having lost a store",
    );
}

#[test]
fn a_replica_goes_on_from_the_promise_of_the_placeholder_before_it() {
    let started = || [made(), term(2, "follower", false)];
    // It votes again for whom the placeholder voted, and stands in a later term.
    let again = [vote(2, 1, false), term(3, "candidate", false)];
    after_a_vote(started().into_iter().chain(again)).unwrap();
    // It starts in a later term, which its stream brought.
    after_a_vote([made(), term(4, "follower", false), vote(4, 2, false)]).unwrap();
    // The node crashed before the trace had the creation. The start says it.
    let recovered = [term(2, "follower", false), restated(3, &[2, 30])];
    after_a_vote(recovered.into_iter().chain([vote(2, 1, false)])).unwrap();

    let had = "had promised its vote in term 2 to node 1";
    let second = [vote(2, 2, false)];
    names(after_a_vote(started().into_iter().chain(second)), had);
    let itself = [term(2, "candidate", false)];
    names(after_a_vote(started().into_iter().chain(itself)), had);
    names(after_a_vote([made(), term(1, "follower", false)]), had);
    // It has forgotten the promise, and starts in term 1 without a word of it.
    let told = "did not say its term before term 2 reached it";
    names(after_a_vote([made(), term(2, "follower", true)]), told);
    names(after_a_vote([made(), vote(2, 1, false)]), told);
}

/// A node that lost a store votes in a range that was made after the loss: its split lies behind the word of its parent
/// there, or of the parent's own parent. Range 30 comes from 2, or from 20, which comes from 2.
// D-326
#[test]
fn a_node_that_lost_a_store_votes_where_its_word_lies_before_the_split() {
    let split = |range, right, index| {
        let key = bytes::Bytes::from_static(b"k");
        let event = TraceEvent::RangeSplit {
            range,
            right,
            key,
            index,
        };
        record(1, event)
    };
    let told = |range, last_index| {
        let event = TraceEvent::RaftVotesAgain {
            server: 3,
            range,
            term: 2,
            last_index,
            restored: false,
        };
        record(3, event)
    };
    let asked = |before: &[TraceRecord]| {
        let mut run = vec![refused(3), restated(3, &[2])];
        run.extend_from_slice(before);
        run.extend([placeholder(3, 30), promised(0, None), vote(9, 1, true)]);
        check_20(&run)
    };
    asked(&[told(2, 5), split(2, 30, 6)]).unwrap();
    asked(&[told(2, 5), split(2, 20, 6), split(20, 30, 3)]).unwrap();
    for (what, before) in [
        ("no word", vec![split(2, 30, 6)]),
        ("no split", vec![told(2, 5)]),
        ("not behind the word", vec![told(2, 6), split(2, 30, 6)]),
        (
            "the parent was there before",
            vec![told(2, 6), split(2, 20, 6), split(20, 30, 9)],
        ),
        (
            "the word of an earlier store",
            vec![told(2, 5), refused(3), restated(3, &[2]), split(2, 30, 6)],
        ),
        (
            "a range that comes from itself",
            vec![split(20, 30, 1), split(30, 20, 1)],
        ),
    ] {
        println!("{what}");
        names(asked(&before), "from its placeholder, having lost a store");
    }
}

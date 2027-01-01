//! What a member does with a new store that asks for a lost one's place, over its real book (D-323). Here the new
//! store of node 3 asks node 1.

use std::time::Duration;

use super::super::super::head::{No, Refused, Take};
use super::super::Rests;
use super::*;

/// Node 1, which goes by `rules` and is settled.
fn settled() -> Book {
    let mut one = listing(1, Variant::Correct, OLD_TWO, OLD_THREE);
    one.counts(Some((0, None)), Instant::ZERO);
    one
}

/// The new store asks by `question`, at `now`. It was decided on when nodes 1 and 2 had had one store each.
fn take(one: &mut Book, question: u64, now: Instant) -> Verdict {
    let head = Head {
        store: NEW_THREE.1,
        counts: [1, 1, 2],
        ..from(3, Kind::Take, 101)
    };
    let take = Take {
        question,
        gone: false,
    };
    one.judge(place(9), &head, &take.encode(), now)
}

/// What the no says that goes to the new store.
fn no(says: Option<(Kind, u64, Bytes)>) -> Option<No> {
    let (_, _, body) = says.filter(|(kind, to, _)| (*kind, *to) == (Kind::Refused, NEW_THREE.1))?;
    Refused::decode(&body).map(|no| no.why)
}

fn answered(verdict: Verdict) -> Option<(Kind, u64, Bytes)> {
    match verdict {
        Verdict::Answer(kind, to, body) => Some((kind, to, body)),
        _ => None,
    }
}

fn writes(one: &Book) -> Option<[(u64, u64); 2]> {
    one.writes(Instant::ZERO).map(|node| two_and_three(&node))
}

/// Node 2 has a new store as well, and the old node 3 tells of it. Neither list lands beside the other one, whichever
/// comes first: node 1 would be alone beside two stores that have nothing.
// D-323
#[test]
fn what_is_taken_and_what_is_told_wait_in_one_line() {
    let old_three = listing(3, Variant::Correct, NEW_TWO, OLD_THREE);
    let mut one = settled();
    assert_eq!(told_by(&mut one, &old_three), Some([NEW_TWO, OLD_THREE]));
    let says = answered(take(&mut one, 70, Instant::ZERO));
    let beside = "a store is taken beside a list that waits for its write";
    assert_eq!(no(says), Some(No::AnotherList), "{beside}");

    let mut one = settled();
    assert_eq!(take(&mut one, 70, Instant::ZERO), Verdict::Done);
    let next = one.writes(Instant::ZERO).expect("taken");
    assert_eq!(two_and_three(&next), [OLD_TWO, NEW_THREE]);
    // The write is under way, and the old store answers.
    told_by(&mut one, &old_three);
    one.wrote(next);
    let beside = "a list lands beside the store that was taken";
    assert_eq!(writes(&one), None, "{beside}");
}

/// Between the packet and the write node 1 hears of yet another store of node 3.
// D-323
#[test]
fn a_store_that_was_taken_is_asked_again_before_the_write() {
    let mut one = settled();
    assert_eq!(take(&mut one, 70, Instant::ZERO), Verdict::Done);
    told_by(&mut one, &listing(2, Variant::Correct, OLD_TWO, (3, 303)));
    let older = "a store is written over a newer one of its node";
    assert_eq!(writes(&one), Some([OLD_TWO, (3, 303)]), "{older}");
    let (at, kind, to, body) = one.decided(Instant::ZERO).expect("a no");
    assert_eq!(
        (at, no(Some((kind, to, body)))),
        (place(9), Some(No::AnotherStore))
    );
    assert!(one.decided(Instant::ZERO).is_none(), "it is said once");
}

// D-323
#[test]
fn a_new_store_hears_that_it_has_its_place_once_that_is_on_the_disk() {
    let mut one = settled();
    let early = "it is said before the write";
    assert_eq!(take(&mut one, 70, Instant::ZERO), Verdict::Done, "{early}");
    assert!(one.decided(Instant::ZERO).is_none(), "{early}");
    let next = one.writes(Instant::ZERO).expect("taken");
    assert_eq!(
        next.peers[&3].at,
        place(9).to_string(),
        "where it asked from"
    );
    one.wrote(next);
    let (at, kind, to, body) = one.decided(Instant::ZERO).expect("an answer");
    assert_eq!((at, kind, to), (place(9), Kind::Here, NEW_THREE.1));
    let here = Here::decode(&body).expect("it reads");
    assert_eq!((here.question, here.list[2].store), (70, NEW_THREE.1));
    assert_eq!(one.places[&3], place(9), "it is asked there");
    // And whoever has it says so at once.
    let again = answered(take(&mut one, 71, Instant::ZERO));
    assert!(matches!(again, Some((Kind::Here, ..))), "{again:?}");
}

/// The number that node 1 has is for an older question than the one of the `Take`.
// D-323
#[test]
fn a_store_is_taken_by_the_number_at_hand() {
    let until = Instant::ZERO + Duration::from_secs(5);
    let counted = |round| {
        let mut one = listing(1, Variant::Correct, OLD_TWO, OLD_THREE);
        one.round = round;
        one.counts(Some((0, Some(Rests { round, until }))), Instant::ZERO);
        one
    };
    let mut one = counted(1);
    let says = take(&mut one, 70, Instant::ZERO);
    assert_eq!(says, Verdict::Done, "no number holds for a new question");
    one.round = 2;
    let rests = Rests { round: 2, until };
    one.counts(Some((0, Some(rests))), Instant::ZERO);
    let early = "the question of a `Take` has not come";
    assert_eq!(hears_of(&mut one, 70, Instant::ZERO), Some(0), "{early}");

    let says = answered(take(&mut counted(1), 70, until));
    let old = "a store is taken by a number that holds no more";
    assert_eq!(no(says), Some(No::Unsettled(None)), "{old}");
}

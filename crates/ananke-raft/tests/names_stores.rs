//! The three messages that name the store that they are for ([`Incarnation`], D-312): what they are on the
//! wire with the number and without it, and what a server's core hears of them.
//!
//! Each rule of [`Message::heard_by`] stands beside the variant that breaks it, on the same message.

use ananke_raft::core::{RaftConfig, Variant, Variants};
use ananke_raft::message::{Frame, Incarnation, Message};
use ananke_raft::types::{Entry, Payload, ServerId};
use bytes::Bytes;

/// The store that this server runs on, and the one that its node had before.
const MINE: u64 = 0x0102_0304_0506_0708;
const BEFORE: u64 = 7;

fn request(asker: Option<Incarnation>) -> Message {
    Message::RequestVote {
        term: 5,
        last_index: 9,
        last_term: 4,
        transfer: true,
        asker,
    }
}

fn answer(asker: Option<Incarnation>) -> Message {
    Message::RequestVoteResponse {
        term: 5,
        granted: true,
        asker,
    }
}

fn entries() -> Vec<Entry> {
    vec![Entry {
        term: 5,
        index: 10,
        payload: Payload::Command(Bytes::from_static(b"x")),
    }]
}

fn append(settled: bool) -> Message {
    Message::AppendEntries {
        term: 5,
        prev_index: 9,
        prev_term: 4,
        entries: entries(),
        commit: 8,
        sent: 3,
        settled,
    }
}

fn word(store: u64) -> Message {
    word_that(store, false)
}

/// The word to the store with this number, and whether it says that this store holds its fence (D-315).
fn word_that(store: u64, holds: bool) -> Message {
    Message::SettledAppend {
        store: Incarnation(store),
        holds,
        term: 5,
        prev_index: 9,
        prev_term: 4,
        entries: entries(),
        commit: 8,
        sent: 3,
    }
}

fn bytes_of(message: Message) -> Vec<u8> {
    let from = ServerId(2);
    Frame { from, message }.encode().to_vec()
}

/// The fields as numbers of eight bytes, the least first, behind the kind.
fn bytes(kind: u8, numbers: &[u64]) -> Vec<u8> {
    let numbers = numbers.iter().flat_map(|number| number.to_le_bytes());
    std::iter::once(kind).chain(numbers).collect()
}

/// Without a number each of the three is, byte for byte, the frame of the versions before D-312. With one it has
/// another kind and the number behind the same body.
#[test]
fn the_number_stands_behind_the_body_of_before_and_the_kind_says_that_it_is_there() {
    let ask = [bytes(3, &[2, 5, 9, 4]), vec![1]].concat();
    let yes = [bytes(4, &[2, 5]), vec![1]].concat();
    assert_eq!(bytes_of(request(None)), ask, "a request without a number");
    assert_eq!(bytes_of(answer(None)), yes, "an answer without a number");
    let (plain, told) = (bytes_of(append(false)), bytes_of(append(true)));
    assert_eq!(plain[..49], bytes(5, &[2, 5, 9, 4, 8, 3]), "an append");
    assert_eq!(
        (told[0], &told[1..]),
        (10, &plain[1..]),
        "a word without a number"
    );
    let mine = Some(Incarnation(MINE));
    let old = [
        (ask, request(mine), 12),
        (yes, answer(mine), 13),
        (told.clone(), word(MINE), 14),
        (told, word_that(MINE, true), 15),
    ];
    for (before, message, kind) in old {
        let after = [&[kind], &before[1..], &MINE.to_le_bytes()].concat();
        assert_eq!(
            bytes_of(message),
            after,
            "kind {kind} is not the old body and the number"
        );
    }
}

/// Every form is read back as it was written, whatever the reader's switch is, and a frame that is cut anywhere
/// or a byte longer is refused.
#[test]
fn each_form_is_read_back_and_a_cut_or_longer_frame_is_refused() {
    let mine = Some(Incarnation(MINE));
    let forms = [
        request(None),
        request(mine),
        answer(None),
        answer(mine),
        append(false),
        append(true),
        word(MINE),
        word_that(MINE, true),
    ];
    for message in forms {
        let whole = bytes_of(message.clone());
        let read = |bytes: &[u8]| Frame::decode(Bytes::copy_from_slice(bytes));
        assert_eq!(
            read(&whole).expect("a whole frame is read").message,
            message
        );
        for len in 0..whole.len() {
            assert!(
                read(&whole[..len]).is_err(),
                "{message:?} is read when cut to {len} bytes"
            );
        }
        let longer = [&whole[..], &[0]].concat();
        assert!(
            read(&longer).is_err(),
            "{message:?} is read with a byte too many"
        );
    }
}

fn heard(message: Message, names_stores: bool, variant: Variant) -> Option<Message> {
    let config = RaftConfig {
        names_stores,
        variants: Variants::of(&[variant]),
        ..RaftConfig::default()
    };
    message.heard_by(&config, || MINE)
}

/// A candidate that named its store counts the answer that gives its number back and no other: not a late yes to
/// the store that its node had before, and not one without a number.
#[test]
fn a_candidate_hears_only_the_answer_that_is_for_its_own_store() {
    let (mine, before) = (
        answer(Some(Incarnation(MINE))),
        answer(Some(Incarnation(BEFORE))),
    );
    let of = |message: &Message, variant| heard(message.clone(), true, variant);
    for variant in [
        Variant::Correct,
        Variant::VoteForAnotherStoreCounts,
        Variant::VoteForNoStoreCounts,
    ] {
        assert_eq!(
            of(&mine, variant),
            Some(mine.clone()),
            "{variant:?}: its own answer"
        );
    }
    assert_eq!(
        of(&before, Variant::Correct),
        None,
        "a late yes for the store before counts"
    );
    let late = of(&before, Variant::VoteForAnotherStoreCounts);
    assert_eq!(late, Some(before), "the variant counts the late yes");
    let bare = answer(None);
    assert_eq!(
        of(&bare, Variant::Correct),
        None,
        "an answer without a number counts"
    );
    let taken = of(&bare, Variant::VoteForNoStoreCounts);
    assert_eq!(
        taken,
        Some(bare),
        "the variant counts an answer without a number"
    );
}

/// The word is taken by the store that it names. Another one takes the append without it, and so it is with a word
/// that names no store.
#[test]
fn a_store_takes_the_word_that_names_it_and_the_append_in_any_case() {
    let of = |message, variant| heard(message, true, variant);
    assert_eq!(
        of(word(MINE), Variant::Correct),
        Some(append(true)),
        "its own word"
    );
    let other = of(word(BEFORE), Variant::Correct);
    assert_eq!(
        other,
        Some(append(false)),
        "the word for the store before is taken"
    );
    let taken = of(word(BEFORE), Variant::WordForAnotherStoreTaken);
    assert_eq!(
        taken,
        Some(append(true)),
        "the variant takes the word for the store before"
    );
    let bare = of(append(true), Variant::Correct);
    assert_eq!(
        bare,
        Some(append(false)),
        "a word without a number is taken"
    );
    assert_eq!(
        of(append(false), Variant::Correct),
        Some(append(false)),
        "an append"
    );
}

/// Where the word gives a store its vote back (D-315), only the one is taken that says that the store holds its fence, and
/// by the store that it names. Where it does not, both say the same.
#[test]
fn where_a_store_votes_again_only_the_word_that_it_holds_its_fence_is_taken() {
    let taken = |rebuilt_stores_vote, message: Message| {
        let config = RaftConfig {
            names_stores: true,
            rebuilt_stores_vote,
            ..RaftConfig::default()
        };
        message.heard_by(&config, || MINE) == Some(append(true))
    };
    assert!(taken(true, word_that(MINE, true)), "its own word");
    assert!(
        !taken(true, word(MINE)),
        "a word that says less gives a vote"
    );
    assert!(
        !taken(true, word_that(BEFORE, true)),
        "the word for the store before gives a vote"
    );
    assert!(
        taken(false, word(MINE)) && taken(false, word_that(MINE, true)),
        "a store that does not vote again takes both"
    );
}

/// Without the switch nothing is dropped that was taken before D-312.
#[test]
fn where_the_messages_name_no_stores_each_is_heard_as_it_is() {
    for message in [request(None), answer(None), append(false), append(true)] {
        let same = heard(message.clone(), false, Variant::Correct);
        assert_eq!(
            same,
            Some(message),
            "a message of before is not heard as it is"
        );
    }
}

use super::*;

fn head(kind: Kind) -> Head {
    Head {
        kind,
        cluster: 0x5f3a_9c0d_11e2_b7a4,
        node: 3,
        store: 0x91ab_03c2_d4e5_f607,
        run: Run {
            count: 17,
            random: 0x9c0d_11e2,
        },
        to: 0x77e0_a1b2_c3d4_e5f6,
        counts: [1, 2, 3],
    }
}

fn here() -> Here {
    let listed = |node| Listed {
        node,
        count: 1,
        store: 70 + node,
        heard: (node != 2).then_some(1500),
    };
    Here {
        question: 0x0102_0304_0506_0708,
        is: Is::Stands(Standing::Joining(Order::Init)),
        reads: FORM,
        given_up: true,
        founding: 0x1a2b_3c4d,
        unsettled: Some(4),
        list: [listed(1), listed(2), listed(3)],
        beyond: Some(vec![
            Beyond {
                listed: listed(4),
                at: Some(SocketAddr::from(([10, 0, 0, 4], 7101))),
            },
            Beyond {
                listed: listed(5),
                at: None,
            },
        ]),
    }
}

/// What a version of before D-327 reads of a `Here`, with the places of each number written out: the question, the
/// state, what it reads, whether it has given up, the digest, the ranges, and node, count, store and time of each.
// D-327
fn read_before(body: &[u8]) -> Option<(u64, u8, u8, u8, u32, u32, Vec<(u64, u16, u64, u32)>)> {
    let body = body.get(..85)?;
    let long = |at: usize| u64::from_le_bytes(body[at..at + 8].try_into().expect("eight"));
    let four = |at: usize| u32::from_le_bytes(body[at..at + 4].try_into().expect("four"));
    let two = |at: usize| u16::from_le_bytes([body[at], body[at + 1]]);
    let listed = |at: usize| (long(at), two(at + 8), long(at + 10), four(at + 18));
    let list = [19, 41, 63].map(listed).to_vec();
    Some((
        long(0),
        body[8],
        body[9],
        body[10],
        four(11),
        four(15),
        list,
    ))
}

/// A node of before reads the list of a new one as it reads its own, whatever lines stand behind it. And a new one reads
/// that of a node of before, and sees that it says nothing of the nodes beyond the three.
// D-327
#[test]
fn a_here_is_read_by_the_version_before_and_the_other_way_round() {
    let before = Here {
        beyond: None,
        ..here()
    };
    let none = Here {
        beyond: Some(Vec::new()),
        ..here()
    };
    let said = (0x0102_0304_0506_0708, 1, 1, 1, 0x1a2b_3c4d, 4);
    let (one, two, three) = ((1, 1, 71, 1500), (2, 1, 72, NONE), (3, 1, 73, 1500));
    let (question, is, reads, given_up, founding, unsettled) = said;
    let list = vec![one, two, three];
    let whole = Some((question, is, reads, given_up, founding, unsettled, list));
    for new in [here(), none.clone(), before.clone()] {
        assert_eq!(read_before(&new.encode()), whole, "{new:?}");
    }
    assert_eq!(before.encode().len(), 85, "as long as before");
    assert_eq!(Here::decode(&before.encode()), Some(before));
    assert_eq!(none.encode().len(), 87, "two bytes say that there is none");
    assert_eq!(Here::decode(&none.encode()), Some(none));
}

/// The bytes are fixed: a node of another version reads them.
#[test]
fn a_head_has_these_52_bytes() {
    let packet = head(Kind::Carried).seal(b"");
    let numbers = [
        &[0x60, 0][..],
        &0x5f3a_9c0d_11e2_b7a4_u64.to_le_bytes(),
        &3_u64.to_le_bytes(),
        &0x91ab_03c2_d4e5_f607_u64.to_le_bytes(),
        &17_u32.to_le_bytes(),
        &0x9c0d_11e2_u32.to_le_bytes(),
        &0x77e0_a1b2_c3d4_e5f6_u64.to_le_bytes(),
        &[1, 0, 2, 0, 3, 0],
    ]
    .concat();
    assert_eq!(packet[..48], numbers, "the numbers of the head");
    assert_eq!(packet[48..], crc32c(&numbers).to_le_bytes(), "its sum");
    assert_eq!(packet.len(), HEAD_LEN);
}

#[test]
fn a_packet_is_read_as_it_was_written() {
    for kind in Kind::ALL {
        for body in [&b""[..], b"x", &[7; 300]] {
            let packet = head(kind).seal(body);
            let whole = Read::Whole(head(kind), Bytes::copy_from_slice(body));
            assert_eq!(Head::read(&packet), whole);
        }
    }
}

/// Every byte of the head, and of the body of the identity's own kinds. The body of a carried packet has
/// the checks that it has without a head.
#[test]
fn a_changed_or_cut_packet_is_not_read() {
    for kind in Kind::ALL {
        let packet = head(kind).seal(&here().encode());
        let covered = match kind {
            Kind::Carried => HEAD_LEN,
            _ => packet.len(),
        };
        for at in 0..covered {
            for change in 1..=255_u8 {
                let mut changed = packet.to_vec();
                changed[at] ^= change;
                let later = at == 0 && LATER.contains(&changed[0]);
                let expected = if later { Read::Later } else { Read::Nothing };
                let read = Head::read(&changed.into());
                assert_eq!(read, expected, "{kind:?}: byte {at} changed by {change}");
            }
            let cut = Head::read(&packet.slice(..at));
            assert_eq!(cut, Read::Nothing, "{kind:?}: cut at byte {at}");
        }
    }
}

#[test]
fn a_later_version_is_told_from_a_stranger() {
    for tag in LATER {
        let read = Head::read(&Bytes::copy_from_slice(&[tag, 1, 2]));
        assert_eq!(read, Read::Later, "the form {tag:#x}");
    }
    for kind in 9..=255_u8 {
        let mut packet = head(Kind::Ask).seal(b"later").to_vec();
        packet[1] = kind;
        let sum = sum(kind, &packet[..SUM_AT], b"later");
        packet[SUM_AT..HEAD_LEN].copy_from_slice(&sum.to_le_bytes());
        assert_eq!(Head::read(&packet.into()), Read::Later, "the kind {kind}");
    }
}

/// The packets of today begin with other bytes, so none of them is taken for one with a head.
#[test]
fn no_packet_without_a_head_begins_like_one() {
    use crate::{client, frame};
    let first = [
        frame::VERSION,
        frame::VERSION_FOR_ONE,
        0x40,
        0x41,
        client::RANGED_REQUEST_TAG,
        client::RANGED_RESPONSE_TAG,
        client::COLLECTION_READ_TAG,
    ];
    for byte in first {
        let read = Head::read(&Bytes::from(vec![byte; 80]));
        assert_eq!(read, Read::Nothing, "{byte:#x}");
    }
}

#[test]
fn a_body_is_read_with_bytes_behind_it_and_not_cut() {
    let whole = here().encode();
    // Two lines of 22 bytes, each with the length of its address, and one address.
    assert_eq!(whole.len(), HERE_LEN + 2 + 2 * 23 + "10.0.0.4:7101".len());
    let longer = [&whole[..], b"later"].concat();
    assert_eq!(Here::decode(&whole), Some(here()));
    assert_eq!(Here::decode(&longer), Some(here()), "bytes behind it");
    for at in (0..whole.len()).filter(|at| *at != HERE_LEN) {
        assert_eq!(Here::decode(&whole[..at]), None, "cut at byte {at}");
    }
    let unknown = Here {
        unsettled: None,
        ..here()
    };
    assert_eq!(Here::decode(&unknown.encode()), Some(unknown));
    assert_eq!(asked(&[&ask(77)[..], b"later"].concat()), Some(77));
    assert_eq!(asked(&ask(77)[..7]), None);
}

/// A new store asks for its place with 9 bytes, and the no to it has 13.
// D-319
#[test]
fn a_take_and_the_no_to_it_are_read_with_bytes_behind_them_and_not_cut() {
    for gone in [false, true] {
        let take = Take { question: 77, gone };
        let whole = take.encode();
        assert_eq!(whole.len(), 9);
        let longer = [&whole[..], b"later"].concat();
        assert_eq!(Take::decode(&longer), Some(take), "bytes behind it");
        for at in 0..whole.len() {
            assert_eq!(Take::decode(&whole[..at]), None, "cut at byte {at}");
        }
    }
    let unsettled = [None, Some(0), Some(7)].map(No::Unsettled);
    for why in [No::NoMember, No::AnotherStore, No::AnotherList]
        .into_iter()
        .chain(unsettled)
    {
        let no = Refused { question: 77, why };
        let whole = no.encode();
        assert_eq!(whole.len(), 13);
        let longer = [&whole[..], b"later"].concat();
        assert_eq!(Refused::decode(&longer), Some(no), "bytes behind it");
        for at in 0..whole.len() {
            assert_eq!(Refused::decode(&whole[..at]), None, "cut at byte {at}");
        }
        let mut later = whole.to_vec();
        later[8] = 4;
        assert_eq!(Refused::decode(&later), None, "a reason of a later version");
    }
}

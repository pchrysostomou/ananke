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
    }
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
    assert_eq!(whole.len(), HERE_LEN);
    let longer = [&whole[..], b"later"].concat();
    assert_eq!(Here::decode(&whole), Some(here()));
    assert_eq!(Here::decode(&longer), Some(here()), "bytes behind it");
    for at in 0..HERE_LEN {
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

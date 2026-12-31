//! `NODE` with every byte cut and every byte changed, and what a later version has written.

use super::*;

/// What a node of the first three has in its file.
fn node(standing: Standing) -> NodeFile {
    let peer = |node: u64| Peer {
        count: node,
        store: 0x77e0_a1b2_c3d4_e5f0 + node,
        run: Run {
            count: 40 + node,
            random: 0x03fa_77b0,
        },
        at: format!("10.0.0.{node}:7101"),
    };
    NodeFile {
        node: 3,
        cluster: 0x5f3a_9c0d_11e2_b7a4,
        store: 0x77e0_a1b2_c3d4_e5f3,
        count: 3,
        run: Run {
            count: 43,
            random: 0x03fa_77b0,
        },
        standing,
        rebuilt: standing == Standing::Joining(Order::Replace),
        founding: 0x1a2b_3c4d,
        peers: (1..=3).map(|node| (node, peer(node))).collect(),
        gave_up: vec![0x81c0_de55_11aa_9f02],
    }
}

/// `bytes` with one bit changed in the byte at `at`.
fn changed(bytes: &[u8], at: usize, bit: u32) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    bytes[at] ^= 1 << bit;
    bytes
}

#[test]
fn a_file_says_what_was_written() {
    let mut all: Vec<NodeFile> = Order::ALL
        .into_iter()
        .map(|order| node(Standing::Joining(order)))
        .collect();
    all.push(node(Standing::Member));
    let mut alone = node(Standing::Member);
    alone.peers.clear();
    alone.gave_up.clear();
    all.push(alone);
    let mut far = node(Standing::Member);
    far.peers.get_mut(&1).unwrap().at = "a".repeat(AT_MAX);
    all.push(far.clone());
    for node in all {
        let bytes = node.encode();
        assert_eq!(read(&bytes, Variant::Correct), Read::Whole(node));
    }
    // An address that the file has no room for, or that has a blank in it, is not read back, so
    // nobody writes it.
    for at in [
        "a".repeat(AT_MAX + 1),
        "a b".into(),
        "a\tb".into(),
        "".into(),
    ] {
        far.peers.get_mut(&1).unwrap().at = at;
        assert_eq!(read(&far.encode(), Variant::Correct), Read::Damaged);
    }
}

#[test]
fn a_start_counts_itself_and_draws_a_number() {
    let next = node(Standing::Member).started(7);
    let run = Run {
        count: 44,
        random: 7,
    };
    assert_eq!((next.run, next.peers[&3].run), (run, run));
    assert_eq!(next.peers[&1], node(Standing::Member).peers[&1]);
}

#[test]
fn a_file_cut_at_any_byte_is_whole_with_one_copy_and_damaged_without() {
    let node = node(Standing::Member);
    let bytes = node.encode();
    let copy = bytes.len() / 2;
    for cut in 0..bytes.len() {
        let expected = if cut < copy {
            Read::Damaged
        } else {
            Read::Whole(node.clone())
        };
        assert_eq!(read(&bytes[..cut], Variant::Correct), expected, "cut {cut}");
    }
}

#[test]
fn a_changed_byte_in_one_copy_leaves_the_other_and_in_both_leaves_none() {
    let node = node(Standing::Joining(Order::Init));
    let bytes = node.encode();
    let copy = bytes.len() / 2;
    let mut later = 0;
    for at in 0..copy {
        for bit in 0..8 {
            for harmed in [changed(&bytes, at, bit), changed(&bytes, copy + at, bit)] {
                let read = read(&harmed, Variant::Correct);
                assert_eq!(read, Read::Whole(node.clone()), "byte {at}, bit {bit}");
            }
            let both = changed(&changed(&bytes, at, bit), copy + at, bit);
            match read(&both, Variant::Correct) {
                Read::Damaged => {}
                // The digit of the form itself.
                Read::Later(form) => {
                    assert_eq!((at, form > FORM), (FIRST.len(), true), "bit {bit}");
                    later += 1;
                }
                Read::Whole(read) => panic!("byte {at}, bit {bit}: {read:?}"),
            }
        }
    }
    assert!(later > 0, "no change made the form a higher one");
}

#[test]
fn what_a_later_version_wrote_is_never_called_damaged() {
    let whole = node(Standing::Member);
    let copy = String::from_utf8(whole.encode()).unwrap();
    let copy = &copy[..copy.len() / 2];
    let second = copy.replace("ananke node 1\n", "ananke node 2\n");
    let text = &second[..second.find(SUM).unwrap()];
    let good = format!("{text}{SUM}{:08x}\n", crc32c(text.as_bytes()));
    let files = [
        (good.repeat(2), 2),
        (second.repeat(2), 2),
        ("ananke node 2\nin a form\nthat nobody knows".to_owned(), 2),
        ("ananke node 12 with more on the line\n".to_owned(), 12),
        ("ananke node 2".to_owned(), 2),
        ("ananke node 99999999999999999999\n".to_owned(), u32::MAX),
    ];
    for (file, form) in files {
        let bytes = file.as_bytes();
        assert_eq!(read(bytes, Variant::Correct), Read::Later(form), "{file}");
        assert_eq!(read(bytes, Variant::LaterIsDamaged), Read::Damaged);
    }
    // One whole copy of this form counts, whatever the other one says.
    let mixed = format!("{second}{copy}");
    assert_eq!(read(mixed.as_bytes(), Variant::Correct), Read::Whole(whole));
}

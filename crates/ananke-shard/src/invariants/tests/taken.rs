//! What check 8 says of a replica that a merge took, where a crash cut the record of it (D-NNN), on
//! traces written by hand.
//!
//! Range 2 splits at `k`, index 5, and range 3 is its right half. Each is at generation 2 on nodes
//! 1, 2 and 3. Then range 2 takes range 3 in again, at index 10, and is `[a, z)` at generation 3.

use super::*;

fn split_everywhere() -> Vec<TraceRecord> {
    let mut records = Vec::new();
    for node in 1..=3 {
        records.extend([stated(node, 2, 4, b"a", b"z", 1), restated(node, &[2])]);
        records.extend(split_records(node, 2, 5, 1, b"k", b"a", b"z", 1, 3));
    }
    records
}

/// What `node` traces of the merge, in the order of the apply.
fn merges(node: u64) -> Vec<TraceRecord> {
    let merged = TraceEvent::RangeMerged {
        range: 2,
        right: 3,
        begun: 7,
        index: 10,
        right_index: 8,
        right_generation: 2,
        right_applied: 8,
    };
    let removed = TraceEvent::RangeRemoved {
        range: 3,
        generation: 2,
        incarnation: 5,
        cause: ananke_env::RangeRemovedCause::Merged,
        kept: None,
    };
    vec![
        record(node, merged),
        record(node, removed),
        stated(node, 2, 10, b"a", b"z", 3),
        applied(node, 2, 10, b"b", ApplyEffect::Took),
    ]
}

/// `node` crashes and starts, and states these of its replicas: range, start, end, generation.
fn starts_with(node: u64, ranges: &[(u64, &[u8], &[u8], u64)]) -> Vec<TraceRecord> {
    let mut records = vec![crashed(node), recovered(node, 2, 10)];
    for (range, start, end, generation) in ranges {
        records.push(stated(node, *range, 10, start, end, *generation));
    }
    let names: Vec<u64> = ranges.iter().map(|(range, ..)| *range).collect();
    records.push(restated(node, &names));
    records
}

/// The records fed one by one, with the verdict asked after each: the first violation.
fn first_word(records: &[TraceRecord]) -> Option<String> {
    let mut owners = OneOwnerPerKey::default();
    records.iter().find_map(|record| {
        owners.push(record);
        owners.verdict().err()
    })
}

fn passes(what: &str, records: &[TraceRecord]) {
    assert_eq!(first_word(records), None, "{what}");
}

fn is_named(what: &str, records: &[TraceRecord], word: &str) {
    let said = first_word(records).unwrap_or_else(|| panic!("{what}: nothing said"));
    assert!(said.contains(word), "{what}: {said}");
}

const LOST: &str = "it holds no replica of the right half 3";
const WIDE: (u64, &[u8], &[u8], u64) = (2, b"a", b"z", 3);

/// The nodes apply the merge in any order, and a crash cuts what one of them traces of it, after
/// any of the four records. That node starts with range 2 over the keys of range 3.
#[test]
fn a_merge_whose_records_a_crash_cut_took_the_right_range() {
    for order in [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ] {
        for cut in 1..=3 {
            for kept in 0..=4 {
                let mut records = split_everywhere();
                for node in order {
                    let mut of = merges(node);
                    if node == cut {
                        of.truncate(kept);
                        of.extend(starts_with(node, &[WIDE]));
                    }
                    records.extend(of);
                }
                // Its next start says the same.
                records.extend(starts_with(cut, &[WIDE]));
                passes(&format!("{order:?}, node {cut} after {kept}"), &records);
            }
        }
    }
}

/// A crash cuts the start too, after it stated range 2. And range 2 can have split again before
/// the crash, which cut that as well.
#[test]
fn a_cut_start_and_a_later_split_change_nothing_of_it() {
    let mut twice = split_everywhere();
    twice.extend(starts_with(1, &[WIDE]).into_iter().take(3));
    twice.extend(starts_with(1, &[WIDE]));
    passes("a start cut and another", &twice);

    let mut split = split_everywhere();
    split.extend(starts_with(1, &[(2, b"a", b"p", 4), (4, b"p", b"z", 4)]));
    passes("split at p after the merge", &split);
}

/// Node 1 is given range 2 from after the merge by an install, whose switch also takes range 3
/// away. A crash cuts everything behind the switch. Range 2 ended at `p` by then, inside of what
/// range 3 had. No apply leaves that without a replica over the other keys.
#[test]
fn an_install_takes_the_right_range_by_its_first_key() {
    let mut records = split_everywhere();
    let switch = TraceEvent::SpanInstalled {
        manifest: 9,
        spans: vec![raft_span(2), raft_span(3), (user_key(b"a"), user_key(b"z"))],
        seq: 70,
        removed: vec![],
        rewritten: vec![],
        added: vec![(8, user_key(b"a"), user_key(b"o"))],
        repair: None,
    };
    records.push(record(1, switch));
    records.extend(starts_with(1, &[(2, b"a", b"p", 4)]));
    passes("an install", &records);

    let mut applied = split_everywhere();
    applied.extend(starts_with(1, &[(2, b"a", b"p", 4)]));
    is_named("no install", &applied, LOST);
}

/// Range 3 is gone from node 1, and what the node states is not what a merge leaves.
#[test]
fn a_right_range_that_no_merge_took_is_lost() {
    let mut narrow = split_everywhere();
    narrow.extend(starts_with(1, &[(2, b"a", b"k", 2)]));
    is_named("range 2 as before", &narrow, LOST);

    let mut later = split_everywhere();
    later.push(stated(1, 3, 6, b"k", b"z", 5));
    later.extend(starts_with(1, &[WIDE]));
    is_named("not above the right range's generation", &later, LOST);

    let mut own = split_everywhere();
    own.push(stated(1, 2, 6, b"a", b"k", 5));
    own.extend(starts_with(1, &[(2, b"a", b"z", 5)]));
    is_named("not above its own generation", &own, LOST);

    let mut cut = split_everywhere();
    cut.push(stated(1, 2, 6, b"a", b"k", 5));
    cut.extend(starts_with(1, &[(2, b"a", b"z", 5)]).into_iter().take(3));
    cut.extend(starts_with(1, &[(2, b"a", b"z", 5)]));
    is_named("nor in the start after a cut one", &cut, LOST);
}

/// Node 1 has range 2 over the keys of range 3, and still has range 3: because the merge left it
/// there, because range 2 took them before it applied the merge, or at a start.
#[test]
fn a_node_that_keeps_both_ranges_has_two_owners() {
    let mut kept = split_everywhere();
    kept.extend(
        merges(1)
            .into_iter()
            .filter(|record| !matches!(record.event, TraceEvent::RangeRemoved { .. })),
    );
    is_named(
        "the merge left it",
        &kept,
        "overlaps its replica of range 3",
    );

    let mut early = split_everywhere();
    early.push(stated(1, 2, 9, b"a", b"z", 3));
    is_named(
        "before the merge",
        &early,
        "overlaps its replica of range 3",
    );

    let mut both = split_everywhere();
    both.extend(starts_with(1, &[WIDE, (3, b"k", b"z", 2)]));
    is_named("at a start", &both, "overlaps its replica of range 2");
}

/// Before the batch the node marks range 3 as left for good. A crash right behind the mark leaves
/// it with both ranges, and it applies the merge again. One behind the batch leaves it with the
/// mark and without range 3.
#[test]
fn a_mark_of_the_right_range_is_written_before_the_merge() {
    let for_good = [(3, u64::MAX)];
    let mut marked = split_everywhere();
    marked.extend(starts_with(1, &[(2, b"a", b"k", 2), (3, b"k", b"z", 2)]));
    marked.pop();
    marked.push(restated_leaving(1, &[2, 3], &for_good));
    marked.extend(merges(1));
    passes("behind the mark", &marked);

    let mut taken = split_everywhere();
    taken.extend(starts_with(1, &[WIDE]));
    taken.pop();
    taken.push(restated_leaving(1, &[2], &for_good));
    passes("behind the batch", &taken);
}

//! What check 18 asks of the right half of a split where a node without a vote is the first to
//! apply it (D-NNN), on traces written by hand. Range 2 is `[a, z)` on nodes 1, 2 and 3. Its split
//! at index 9 leaves it `[a, m)` and makes range 6 `[m, z)`. Nodes 4 and 5 have no vote in it: they
//! apply the split and make nothing.

use super::lineage::{ends, lineage};
use super::nonvoter::appended;
use super::*;

const NOTHING_MADE: &str = "descriptor lineage: range 2's split at index 9 traced no creation of \
                            its right half 6 at that index";
const OTHER: &str = "descriptor lineage: right half 6's creation at index 9 is ";

/// The records before the split, and then each node's apply of it: with a right half made there,
/// or without.
fn applied_by(nodes: &[(u64, bool)]) -> Vec<TraceRecord> {
    let mut records = before_a_split();
    records.extend(
        nodes
            .iter()
            .flat_map(|(node, makes_it)| a_split_on(*node, *makes_it)),
    );
    records
}

#[test]
fn a_right_half_is_asked_after_once_a_voter_has_applied_the_split() {
    let mut records = applied_by(&[(4, false), (5, false), (1, true), (2, true)]);
    lineage(&records, None);
    ends(&records, Ok(0));
    assert_eq!(folded(&records).splits_without_a_voter(), 0);
    // What the first voter makes is judged like any other.
    records.truncate(records.len() - 4);
    let made = records.len() - 2;
    if let TraceEvent::RangeCreated { generation, .. } = &mut records[made].event {
        *generation += 1;
    }
    lineage(&records, Some(OTHER));
}

#[test]
fn a_split_that_no_voter_has_applied_is_counted_and_its_right_half_not_judged() {
    let records = applied_by(&[(4, false), (5, false)]);
    lineage(&records, None);
    ends(&records, Ok(0));
    assert_eq!(folded(&records).splits_without_a_voter(), 1);
    // What the split leaves its own range is asked at the first apply of all.
    let mut wrong = applied_by(&[(4, false)]);
    let own = wrong.len() - 2;
    if let TraceEvent::RangeDescriptor { generation, .. } = &mut wrong[own].event {
        *generation += 1;
    }
    let words = "descriptor lineage: range 2's value at its split's index 9 is ";
    lineage(&wrong, Some(words));
}

#[test]
fn a_voter_that_applies_a_split_and_has_no_right_half_is_caught() {
    for others in [&[][..], &[(4, false)], &[(4, false), (5, false)]] {
        for voter in 1..=3 {
            let records = applied_by(&[others, &[(voter, false)]].concat());
            lineage(&records, Some(NOTHING_MADE));
        }
    }
    // It may have it from an install, once another voter has made it.
    lineage(&applied_by(&[(4, false), (1, true), (2, false)]), None);
}

#[test]
fn a_voter_without_a_right_half_is_not_forgotten_while_the_split_waits() {
    // Nobody has traced the apply of the configuration below the split.
    let mut records = before_a_split();
    records.extend(appended(8, 17, &[1, 2, 3], &[]));
    records.extend(a_split_on(4, false));
    ends(&records, Ok(0));
    let right = [&records[..], &a_split_on(1, true)].concat();
    ends(&right, Ok(0));
    records.extend(a_split_on(1, false));
    records.extend(a_split_on(2, true));
    lineage(&records, None);
    ends(&records, Err(NOTHING_MADE));
}

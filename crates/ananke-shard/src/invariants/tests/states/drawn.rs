//! Runs in which a crash cut changes of a range's state, drawn and by hand. Checks 7, 9 and 18 let
//! the right ones pass at every record and where they end, and name the one that lost a state
//! (D-NNN).

use super::*;

fn range_2_on_three_nodes() -> Vec<TraceRecord> {
    let mut records: Vec<_> = (1..=3)
        .map(|node| created(node, 2, b"a", b"k", 1, &[1, 2, 3]))
        .collect();
    records.extend((1..=3).map(|node| restated(node, &[2])));
    records
}

/// Range 2 merges from 4 on. A crash cuts the put at 6 on nodes 2 and 3. Node 2 shows the range
/// merging at 7, and node 3 traces 7 and 8, two puts. Node 1 states it live at 8.
#[test]
fn a_state_lost_above_the_last_index_that_shows_it_is_named() {
    let state = merging(4);
    let mut records = range_2_on_three_nodes();
    records.extend(five_entries(&[1, 2, 3], &state));
    records.extend(restarts(3, 6, &state));
    records.extend([7, 8].map(|index| puts(3, index, &state)));
    records.extend(restarts(2, 7, &state));
    assert_eq!(all(&records), Ok(()));
    records.extend(restarts(1, 8, &RangeState::Live));
    let said = all(&records);
    assert!(said.is_err(), "nobody names the lost state: {said:?}");
}

//! What check 18 says of a range whose state changes, and of one that takes another in (D-256),
//! on traces written by hand.
//!
//! Range 2 is `[a, z)`, or `[a, m)` where it takes range 3 in, which is `[m, z)`. A node can have
//! a change of the state on its disk when it crashes, and go on from it before any replica has
//! traced it.

use super::restated::others_have;
use super::states::{frozen, judged, merging};
use super::*;

const L: u64 = 2;
const R: u64 = 3;
const LIVE: RangeState = RangeState::Live;

/// A range's span and its generation.
type Shape = (&'static [u8], &'static [u8], u64);
const WHOLE: Shape = (b"a", b"z", 1);

const SPLIT: &str = "descriptor lineage: range 2's value at its split's index 8";
const NOT_LIVE: &str = "descriptor lineage: range 2 split at index 8 while it was ";
const VOTERS: &str = "descriptor lineage: range 2's final configuration at index 8";
const MERGE: &str = "descriptor lineage: range 2's value at its merge's index 6";
const ATTEMPT: &str = "descriptor lineage: range 2 took range 3 in at index 6";
const STATE: &str = "descriptor lineage: range 2's value at index";

fn shows(node: u64, range: u64, index: u64, of: Shape, state: &RangeState) -> TraceRecord {
    let mut shown = stated(node, range, index, of.0, of.1, of.2);
    if let TraceEvent::RangeDescriptor { state: held, .. } = &mut shown.event {
        *held = state.clone();
    }
    shown
}

fn with_voters(mut shown: TraceRecord, of: &[u64]) -> TraceRecord {
    if let TraceEvent::RangeDescriptor { voters, .. } = &mut shown.event {
        *voters = of.to_vec();
    }
    shown
}

fn applies(node: u64, range: u64, index: u64, effect: ApplyEffect) -> TraceRecord {
    let mut apply = applied(node, range, index, b"", effect);
    if let TraceEvent::RaftApply { key, .. } = &mut apply.event {
        *key = None;
    }
    apply
}

fn nothing(node: u64, range: u64, index: u64) -> TraceRecord {
    applies(node, range, index, ApplyEffect::None)
}

/// `node` applies the entry at `index`, which leaves `range` so.
fn changes(node: u64, range: u64, index: u64, of: Shape, state: &RangeState) -> Vec<TraceRecord> {
    let value = shows(node, range, index, of, state);
    vec![value, applies(node, range, index, ApplyEffect::Took)]
}

/// Range 2 is in `before` from index 4, as node 2 traces it.
fn from_4(before: &RangeState) -> Vec<TraceRecord> {
    let mut records = before_a_split();
    // The attempt that a frozen range is let go from.
    let abort = TraceEvent::RangeMergeAborted {
        range: 4,
        right: 2,
        begun: 9,
        index: 12,
    };
    records.push(record(2, abort));
    records.push(created(2, 2, b"a", b"z", 1, &[1, 2, 3]));
    records.push(restated(2, &[2]));
    records.extend((1..=3).map(|index| nothing(2, 2, index)));
    if *before == LIVE {
        records.push(nothing(2, 2, 4));
    } else {
        records.extend(changes(2, 2, 4, WHOLE, before));
    }
    records
}

fn leads(node: u64, last_index: u64) -> TraceRecord {
    let event = TraceEvent::RaftLeader {
        server: node,
        range: 2,
        term: 3,
        last_index,
    };
    record(node, event)
}

/// Node 1 crashes with the entry at 6 on its disk, which leaves the range in `after`, and leads.
fn cut(before: &RangeState, after: &RangeState) -> Vec<TraceRecord> {
    let mut records = from_4(before);
    records.extend([
        crashed(1),
        recovered(1, 2, 6),
        shows(1, 2, 6, WHOLE, after),
        restated(1, &[2]),
        leads(1, 6),
    ]);
    records
}

/// Node 3 gets range 2 by an install at index 7, whose record does not say the state, and leads.
fn installed(before: &RangeState) -> Vec<TraceRecord> {
    let mut records = from_4(before);
    records.extend([
        leased(1, 3, run_of(3), 20, 29, 2),
        installed_as_created(3, 2, 7, b"a", b"z", 1),
        restated(3, &[2]),
        leads(3, 7),
    ]);
    records
}

/// Node 2 traces the entries at 5 and 6. The second leaves the range in `after`.
fn traced(after: &RangeState) -> Vec<TraceRecord> {
    let mut records = vec![nothing(2, 2, 5)];
    records.extend(changes(2, 2, 6, WHOLE, after));
    records
}

/// [`judged`], for check 18 alone.
pub(super) fn lineage(records: &[TraceRecord], words: Option<&str>) {
    let mut checker = Checker::new(true);
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        assert_eq!(checker.verdict_of(Fold::DescriptorAgreement), Ok(()));
        let verdict = checker.verdict_of(Fold::SplitLineage);
        match words.filter(|_| at + 1 == records.len()) {
            None => assert_eq!(verdict, Ok(()), "at record {at}, {record:?}"),
            Some(words) => {
                let said = verdict.expect_err(words);
                assert!(said.starts_with(words), "{said}");
            }
        }
    }
}

/// What check 18 says of a run that ends after `records`: that it passes, with so many statements
/// and changes above a cut change of the state, or a violation with these words.
pub(super) fn ends(records: &[TraceRecord], end: Result<usize, &str>) {
    let checker = folded(records);
    let verdict = checker.ended_of(Fold::SplitLineage);
    match end {
        Ok(cut) => assert_eq!((verdict, checker.cut_states()), (Ok(()), cut)),
        Err(words) => {
            let said = verdict.expect_err(words);
            assert!(said.starts_with(words), "{said}");
        }
    }
}

/// `records` pass so far, and if the run ended here it would end so. With `rest` they are right,
/// and nothing waits.
fn waits(mut records: Vec<TraceRecord>, end: Result<usize, &str>, rest: Vec<TraceRecord>) {
    lineage(&records, None);
    ends(&records, end);
    records.extend(rest);
    lineage(&records, None);
    ends(&records, Ok(0));
}

#[test]
fn a_split_or_new_voters_above_a_cut_abort_or_unfreeze_wait_for_it() {
    let split = |generation| {
        let mut records = others_have(1, 2, 8, 3);
        records.extend(split_records(1, 2, 8, 3, b"m", b"a", b"z", generation, 6));
        records
    };
    let voters = |of: &[u64]| {
        let mut records = a_committed_configuration(7, 77, &[1, 2, 3], &[1, 2, 4], true);
        records.extend(a_committed_configuration(8, 88, &[1, 2, 4], &[], false));
        records.insert(5, with_voters(shows(1, 2, 8, (b"a", b"z", 2), &LIVE), of));
        records
    };
    for (right, waiting, wrong, words) in [
        (split(1), 2, split(2), SPLIT),
        (voters(&[1, 2, 4]), 3, voters(&[1, 2, 5]), VOTERS),
    ] {
        for before in [merging(4), frozen(4)] {
            let begin = cut(&before, &LIVE);
            let mut records = [begin.clone(), right.clone()].concat();
            waits(records.clone(), Ok(waiting), traced(&LIVE));
            records.extend(traced(&LIVE));
            judged(&records, None);
            assert_eq!(all(&records), Ok(()));
            let mut records = [begin, wrong.clone()].concat();
            ends(&records, Err(words));
            records.extend(traced(&LIVE));
            lineage(&records, Some(words));
        }
    }
}

#[test]
fn a_split_by_an_installed_replica_is_judged_at_once_above_a_live_value_alone() {
    let split = |generation| split_records(3, 2, 8, 3, b"m", b"a", b"z", generation, 20);
    // The replica was made at 7, so the change that it did not name can lie there too.
    let rest = [traced(&LIVE), vec![nothing(2, 2, 7)]].concat();
    for before in [merging(4), frozen(4)] {
        let records = [installed(&before), split(1)].concat();
        waits(records, Ok(1), rest.clone());
        let mut records = [installed(&before), split(2)].concat();
        ends(&records, Err(SPLIT));
        records.extend(rest.clone());
        lineage(&records, Some(SPLIT));
    }
    lineage(&[installed(&LIVE), split(1)].concat(), None);
    lineage(&[installed(&LIVE), split(2)].concat(), Some(SPLIT));
}

#[test]
fn a_split_takes_a_live_range_alone() {
    let split = |node, right, left: &RangeState| {
        let mut records = split_records(node, 2, 8, 3, b"m", b"a", b"z", 1, right);
        if let TraceEvent::RangeDescriptor { state, .. } = &mut records[1].event {
            *state = left.clone();
        }
        records
    };
    let unchanged: Vec<_> = (5..=7).map(|index| nothing(2, 2, index)).collect();
    for state in [merging(4), frozen(4)] {
        // The trace has the state. The split keeps it, or leaves the range live.
        for left in [&state, &LIVE] {
            let records = [from_4(&state), vec![leads(1, 4)], split(2, 6, left)];
            lineage(&records.concat(), Some(NOT_LIVE));
        }
        // Behind an install it could have ended, and it did not.
        let records = [installed(&state), split(3, 20, &state), unchanged.clone()];
        lineage(&records.concat(), Some(NOT_LIVE));
    }
    for state in [merging(6), frozen(6)] {
        // The replica of the split had stated the state, and a crash had cut the entry.
        let mut records = [cut(&LIVE, &state), split(1, 6, &state)].concat();
        lineage(&records, None);
        ends(&records, Err(NOT_LIVE));
        records.extend(traced(&state));
        lineage(&records, Some(NOT_LIVE));
        // An install said no state, and the entries below it are traced after the split.
        let mut records = [installed(&LIVE), split(3, 20, &LIVE)].concat();
        waits(records.clone(), Ok(1), unchanged.clone());
        records.extend(traced(&state));
        waits(records.clone(), Ok(1), changes(2, 2, 7, WHOLE, &LIVE));
        records.push(nothing(2, 2, 7));
        lineage(&records, Some(NOT_LIVE));
    }
}

#[test]
fn a_split_above_a_cut_split_waits_for_it_and_then_for_the_state() {
    let mut leads_again = leads(3, 7);
    if let TraceEvent::RaftLeader { term, .. } = &mut leads_again.event {
        *term = 4;
    }
    let mut records = from_4(&LIVE);
    records.extend([
        leads(1, 4),
        leased(1, 3, run_of(3), 20, 29, 2),
        installed_as_created(3, 2, 7, b"a", b"m", 2),
        restated(3, &[2]),
        leads_again,
    ]);
    records.extend(split_records(3, 2, 8, 4, b"g", b"a", b"m", 2, 20));
    lineage(&records, None);
    ends(&records, Err("descriptor lineage: "));
    records.extend(split_records(2, 2, 5, 3, b"m", b"a", b"z", 1, 6));
    let unchanged = vec![nothing(2, 2, 6), nothing(2, 2, 7)];
    waits(records.clone(), Ok(1), unchanged);
    records.extend(changes(2, 2, 6, (b"a", b"m", 2), &merging(6)));
    records.push(nothing(2, 2, 7));
    lineage(&records, Some(NOT_LIVE));
}

#[test]
fn a_change_of_state_above_a_cut_one_waits_for_it() {
    for (before, after, next) in [
        (merging(4), LIVE, merging(8)),
        (merging(4), LIVE, frozen(8)),
        (frozen(4), LIVE, frozen(8)),
        (LIVE, merging(6), LIVE),
        (LIVE, frozen(6), LIVE),
    ] {
        let change = |node| changes(node, 2, 8, WHOLE, &next);
        let records = [cut(&before, &after), change(1)].concat();
        waits(records, Ok(2), traced(&after));
        let rest = [traced(&after), vec![nothing(2, 2, 7)]].concat();
        waits([installed(&before), change(3)].concat(), Ok(1), rest);
    }
}

#[test]
fn a_change_above_a_cut_state_starts_where_its_replica_stated_when_the_run_ends() {
    // Check 7's map has the range live, and the replica had begun a merge.
    let again = changes(1, 2, 8, WHOLE, &merging(8));
    ends(&[cut(&LIVE, &merging(6)), again].concat(), Err(STATE));
    // An installed replica did not say the state, and all the rest is asked.
    for before in [LIVE, merging(4)] {
        let abort = changes(3, 2, 8, (b"a", b"z", 2), &LIVE);
        ends(&[installed(&before), abort].concat(), Err(STATE));
    }
    // A split below the change was cut, and that is no change of the state.
    let mut above = from_4(&LIVE);
    above.extend([
        crashed(1),
        recovered(1, 2, 6),
        shows(1, 2, 6, (b"a", b"m", 2), &LIVE),
        restated(1, &[2]),
        leads(1, 6),
    ]);
    above.extend(split_records(1, 2, 8, 3, b"g", b"a", b"m", 2, 6));
    ends(&above, Err(SPLIT));
    // The change waits for a configuration too, which no replica has traced as applied.
    let mut both = cut(&merging(4), &LIVE);
    let mut configuration = a_committed_configuration(5, 55, &[1, 2, 3], &[], false);
    configuration.truncate(2);
    let at = from_4(&merging(4)).len();
    both.splice(at..at, configuration);
    both.extend(split_records(1, 2, 8, 3, b"m", b"a", b"z", 1, 6));
    ends(&both, Err(NOT_LIVE));
}

#[test]
fn any_other_change_moves_the_state_alone_and_by_its_own_entry() {
    let mut records = from_4(&merging(4));
    for (index, state) in [(5, LIVE), (6, frozen(6)), (7, LIVE)] {
        records.extend(changes(2, 2, index, WHOLE, &state));
    }
    lineage(&records, None);
    for (before, of, after) in [
        (LIVE, WHOLE, LIVE),
        (LIVE, WHOLE, merging(5)),
        (LIVE, WHOLE, frozen(5)),
        (merging(4), WHOLE, merging(6)),
        (merging(4), WHOLE, frozen(6)),
        (frozen(4), WHOLE, merging(6)),
        (merging(4), (b"a", b"z", 2), LIVE),
        (merging(4), (b"a", b"y", 1), LIVE),
    ] {
        let mut records = from_4(&before);
        records.push(nothing(2, 2, 5));
        records.extend(changes(2, 2, 6, of, &after));
        lineage(&records, Some(STATE));
    }
    let mut records = from_4(&merging(4));
    records.push(with_voters(shows(2, 2, 5, WHOLE, &LIVE), &[1, 2, 4]));
    records.push(applies(2, 2, 5, ApplyEffect::Took));
    lineage(&records, Some(STATE));
}

fn attempt(right_generation: u64) -> RangeState {
    RangeState::Merging {
        right: R,
        right_generation,
        begun: 4,
    }
}

/// Ranges 2 and 3 on `node`, at the generations `left` and `right`.
fn two_ranges(node: u64, left: u64, right: u64) -> Vec<TraceRecord> {
    vec![
        created(node, L, b"a", b"m", left, &[1, 2, 3]),
        created(node, R, b"m", b"z", right, &[1, 2, 3]),
        restated(node, &[L, R]),
    ]
}

/// The begin at index 4 of range 2 and the freeze at index 3 of range 3.
fn begun(node: u64, left: u64, right: u64) -> Vec<TraceRecord> {
    let freeze = RangeState::Subsumed {
        into: L,
        into_start: user_key(b"a"),
        begun: 4,
        index: 3,
    };
    let mut records = changes(node, L, 4, (b"a", b"m", left), &attempt(right));
    records.extend(changes(node, R, 3, (b"m", b"z", right), &freeze));
    records
}

/// The merge at index 6 of range 2, which leaves it as `of`.
fn merged(node: u64, right_generation: u64, of: Shape) -> Vec<TraceRecord> {
    let event = TraceEvent::RangeMerged {
        range: L,
        right: R,
        begun: 4,
        index: 6,
        right_index: 3,
        right_generation,
        right_applied: 3,
    };
    let mut records = vec![record(node, event)];
    records.extend(changes(node, L, 6, of, &LIVE));
    records
}

#[test]
fn a_merge_leaves_both_spans_above_both_generations() {
    for (left, right, generation) in [(1, 1, 2), (5, 2, 6), (2, 5, 6)] {
        let begin = |node| [two_ranges(node, left, right), begun(node, left, right)].concat();
        let merge = |of| merged(1, right, of);
        let mut records = [begin(1), merge((b"a", b"z", generation)), begin(2)].concat();
        records.extend(merged(2, right, (b"a", b"z", generation)));
        lineage(&records, None);
        for of in [
            (b"a", b"z", generation - 1),
            (b"a", b"z", generation + 1),
            (b"a", b"y", generation),
            (b"a", b"m", generation),
        ] {
            let of: Shape = (of.0, of.1, of.2);
            lineage(&[begin(1), merge(of)].concat(), Some(MERGE));
        }
        let mut other = [begin(1), merge((b"a", b"z", generation))].concat();
        let value = other.len() - 2;
        other[value] = with_voters(other[value].clone(), &[1, 2, 4]);
        lineage(&other, Some(MERGE));
    }
}

#[test]
fn a_merge_ends_the_attempt_that_the_left_range_is_in() {
    let merge = || merged(1, 1, (b"a", b"z", 2));
    let begin = [two_ranges(1, 1, 1), begun(1, 1, 1)].concat();
    // It never began, or it was given up.
    let records = [two_ranges(1, 1, 1), merge()].concat();
    lineage(&records, Some(ATTEMPT));
    let aborted = changes(1, L, 5, (b"a", b"m", 1), &LIVE);
    let records = [begin.clone(), aborted, merge()].concat();
    lineage(&records, Some(ATTEMPT));
    // It is traced, and it took no effect.
    let mut records = [begin.clone(), merge()].concat();
    records.pop();
    records.push(nothing(1, L, 6));
    let refused = "descriptor lineage: range 2's merge at index 6 was traced and its apply's";
    lineage(&records, Some(refused));
    // Another replica traces another merge at that index.
    let mut records = [begin, merge(), two_ranges(2, 1, 1), begun(2, 1, 1)].concat();
    records.push(merged(2, 2, (b"a", b"z", 2)).remove(0));
    let other = "descriptor lineage: node Some(2)'s replica of range 2 merged at index 6 as";
    lineage(&records, Some(other));
}

#[test]
fn a_merge_waits_for_the_begin_and_for_the_right_range() {
    let merge = || merged(1, 1, (b"a", b"z", 2));
    let start = vec![
        crashed(1),
        recovered(1, L, 5),
        shows(1, L, 5, (b"a", b"m", 1), &attempt(1)),
        restated(1, &[L]),
    ];
    let both = [two_ranges(1, 1, 1), two_ranges(2, 1, 1)].concat();
    let above = [both, start.clone()].concat();
    waits([above.clone(), merge()].concat(), Ok(2), begun(2, 1, 1));
    ends(&[above, merged(1, 1, (b"a", b"z", 3))].concat(), Err(MERGE));
    // The replica was made by an install, whose record does not say the state.
    let made = vec![
        installed_as_created(3, L, 5, b"a", b"m", 1),
        restated(3, &[L]),
    ];
    let above = [two_ranges(1, 1, 1), made].concat();
    let rest = [nothing(1, L, 5)].to_vec();
    waits(
        [above.clone(), merged(3, 1, (b"a", b"z", 2))].concat(),
        Ok(1),
        [begun(1, 1, 1), rest].concat(),
    );
    ends(&[above, merged(3, 1, (b"a", b"z", 3))].concat(), Err(MERGE));
    // Nobody has traced what made range 3.
    let left = created(1, L, b"a", b"m", 1, &[1, 2, 3]);
    let records = [vec![left.clone(), restated(1, &[L])], start, merge()].concat();
    ends(&records, Err(ATTEMPT));
    let mut begin = vec![left, restated(1, &[L])];
    begin.extend(changes(1, L, 4, (b"a", b"m", 1), &attempt(1)));
    let right = |end: &[u8]| vec![created(2, R, b"m", end, 1, &[1, 2, 3])];
    let records = [begin, merge()].concat();
    waits(records.clone(), Err(ATTEMPT), right(b"z"));
    lineage(&[records, right(b"y")].concat(), Some(MERGE));
}

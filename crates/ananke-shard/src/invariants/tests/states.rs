//! What checks 7 and 9 say of a range whose state changes while its generation stays (D-256), on
//! traces written by hand.
//!
//! Range 2 is `[a, k)` at generation 1 on nodes 1, 2 and 3. A begin and an abort, or a freeze and
//! an unfreeze, change its state. Node 1 has such a change on its disk when it crashes, and has
//! not traced it. Its start states the state that the change left.

use super::*;

mod drawn;

pub(super) fn merging(begun: u64) -> RangeState {
    RangeState::Merging {
        right: 3,
        right_generation: 1,
        begun,
    }
}

pub(super) fn frozen(index: u64) -> RangeState {
    RangeState::Subsumed {
        into: 4,
        into_start: user_key(b"0"),
        begun: 9,
        index,
    }
}

/// `node` shows range 2 in `state` at `index`: at an apply, or at a start.
fn shows(node: u64, index: u64, state: &RangeState) -> TraceRecord {
    let mut shown = stated(node, 2, index, b"a", b"k", 1);
    if let TraceEvent::RangeDescriptor { state: of, .. } = &mut shown.event {
        *of = state.clone();
    }
    shown
}

/// `node` applies the entry at `index`, which leaves range 2 in `state`.
fn changes(node: u64, index: u64, state: &RangeState) -> Vec<TraceRecord> {
    let mut apply = applied(node, 2, index, b"", ApplyEffect::Took);
    if let TraceEvent::RaftApply { key, .. } = &mut apply.event {
        *key = None;
    }
    vec![shows(node, index, state), apply]
}

/// A put of `b` at `index`, with what the range makes of it in `state`.
fn puts(node: u64, index: u64, state: &RangeState) -> TraceRecord {
    let effect = if state.is_subsumed() {
        ApplyEffect::Frozen
    } else {
        ApplyEffect::Applied
    };
    applied(node, 2, index, b"b", effect)
}

fn restarts(node: u64, index: u64, state: &RangeState) -> Vec<TraceRecord> {
    vec![
        crashed(node),
        recovered(node, 2, index),
        shows(node, index, state),
        restated(node, &[2]),
    ]
}

/// Range 2 on three nodes. `node` applies the first five entries of its log. The fourth leaves
/// the range in `state`, and the others are puts.
fn five_entries(nodes: &[u64], state: &RangeState) -> Vec<TraceRecord> {
    // The attempt that a frozen range is let go from (check 12).
    let abort = TraceEvent::RangeMergeAborted {
        range: 4,
        right: 2,
        begun: 9,
        index: 12,
    };
    let mut records = vec![record(2, abort)];
    for node in nodes {
        records.extend((1..=3).map(|index| puts(*node, index, &RangeState::Live)));
        if *state == RangeState::Live {
            records.push(puts(*node, 4, state));
        } else {
            records.extend(changes(*node, 4, state));
        }
        records.push(puts(*node, 5, state));
    }
    records
}

/// Node 1 crashes with the entry at 6 on its disk, which takes the range from `before` to
/// `after`, and goes on.
fn cut(before: &RangeState, after: &RangeState) -> Vec<TraceRecord> {
    let mut records: Vec<_> = (1..=3)
        .map(|node| created(node, 2, b"a", b"k", 1, &[1, 2, 3]))
        .collect();
    records.extend((1..=3).map(|node| restated(node, &[2])));
    records.extend(five_entries(&[1], before));
    records.extend(restarts(1, 6, after));
    records.push(puts(1, 7, after));
    records
}

/// The four changes that keep the generation, each from the state before it to the one after it.
fn four_changes() -> [(RangeState, RangeState); 4] {
    let live = RangeState::Live;
    [
        (live.clone(), merging(6)),
        (merging(4), live.clone()),
        (live.clone(), frozen(6)),
        (frozen(4), live),
    ]
}

/// What the checker says after each record is what the fold over the list up to there says, and
/// only the last record gets a violation, if `words` has one.
pub(super) fn judged(records: &[TraceRecord], words: Option<&str>) {
    let mut checker = Checker::new(true);
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        let verdict = checker.verdict();
        assert_eq!(verdict, folded(&records[..=at]).verdict());
        match words.filter(|_| at + 1 == records.len()) {
            None => assert_eq!(verdict, Ok(()), "at record {at}, {record:?}"),
            Some(words) => {
                let said = verdict.expect_err(words);
                assert!(said.starts_with(words), "{said}");
            }
        }
    }
}

const AGREE: &str = "descriptor agreement: node Some(1)'s replica of range 2 was restated";

#[test]
fn a_change_of_state_that_a_crash_cut_waits_for_its_apply() {
    for (before, after) in four_changes() {
        let mut records = cut(&before, &after);
        records.extend(five_entries(&[2], &before));
        records.extend(changes(2, 6, &after));
        records.push(puts(2, 7, &after));
        judged(&records, None);
        assert_eq!(all(&records), Ok(()), "{before:?} to {after:?}");
    }
}

#[test]
fn a_state_that_no_entry_made_is_named_once_every_entry_is_told_of() {
    for (before, after) in four_changes() {
        // Node 2 applies the entry at 6, and it is a put.
        let mut records = cut(&before, &after);
        records.extend(five_entries(&[2], &before));
        records.push(puts(2, 6, &before));
        judged(&records, Some(AGREE));
        // It had done so before node 1 stated the change.
        let mut records = cut(&before, &after);
        let start = records.split_off(records.len() - 5);
        records.extend(five_entries(&[2], &before));
        records.push(puts(2, 6, &before));
        records.extend(start.into_iter().take(3));
        judged(&records, Some(AGREE));
    }
}

#[test]
fn a_state_that_another_replica_shows_later_was_not_left_before() {
    for before in [merging(4), frozen(4)] {
        let live = RangeState::Live;
        // Node 3 has the state still at 8, and nobody has told of the entry at 6.
        let mut records = cut(&before, &live);
        records.extend(restarts(3, 8, &before).into_iter().take(3));
        judged(&records, Some(AGREE));
        // The same with node 3's start first.
        let mut records = cut(&before, &live);
        let start = records.split_off(records.len() - 5);
        records.extend(restarts(3, 8, &before));
        records.extend(start.into_iter().take(3));
        judged(&records, Some(AGREE));
        // At the index of node 1's statement or below it, node 3 is only behind.
        let mut records = cut(&before, &live);
        records.extend(restarts(3, 5, &before));
        judged(&records, None);
    }
}

#[test]
fn a_state_names_an_index_that_can_have_made_it() {
    let live = RangeState::Live;
    // The begin or the freeze would lie above the statement, or at an entry that was a put.
    for wrong in [merging(7), merging(5), frozen(7), frozen(5)] {
        let mut records = cut(&live, &wrong);
        records.truncate(records.len() - 2);
        judged(&records, Some(AGREE));
    }
    // Only the state may differ.
    let mut records = cut(&live, &merging(6));
    records.truncate(records.len() - 2);
    if let Some(TraceEvent::RangeDescriptor { voters, .. }) =
        records.last_mut().map(|record| &mut record.event)
    {
        *voters = vec![1, 2];
    }
    judged(&records, Some(AGREE));
}

/// Node 1 crashes again before any other replica has traced the first change.
#[test]
fn two_changes_of_state_can_be_cut_in_a_row() {
    for (before, after, wrong) in [
        (merging(4), merging(8), merging(6)),
        (frozen(4), frozen(8), frozen(6)),
    ] {
        let live = RangeState::Live;
        let mut records = cut(&before, &live);
        records.extend(restarts(1, 8, &after));
        let mut missed = cut(&before, &live);
        records.push(puts(1, 9, &after));
        records.extend(five_entries(&[2], &before));
        records.extend(changes(2, 6, &live));
        records.push(puts(2, 7, &live));
        records.extend(changes(2, 8, &after));
        judged(&records, None);
        assert_eq!(all(&records), Ok(()));
        // One index is left, and two changes would need it.
        missed.truncate(missed.len() - 5);
        missed.extend(restarts(1, 6, &wrong).into_iter().take(3));
        judged(&missed, Some(AGREE));
    }
}

/// Node 4 installs range 2 from `start` on, at `index`. The record has no state.
fn installs(start: &[u8], index: u64) -> TraceRecord {
    let mut made = created(4, 2, start, b"k", 1, &[1, 2, 3]);
    if let TraceEvent::RangeCreated {
        cause, floor_index, ..
    } = &mut made.event
    {
        (*cause, *floor_index) = (RangeCause::Snapshot, index);
    }
    made
}

#[test]
fn an_install_of_a_range_in_any_state_is_judged_by_the_rest() {
    for before in [merging(4), frozen(4)] {
        let mut records = cut(&before, &RangeState::Live);
        records.truncate(records.len() - 5);
        records.push(installs(b"a", 5));
        // Its deeds go by the map, where no change can be missing.
        records.push(puts(4, 6, &before));
        judged(&records, None);
        records.truncate(records.len() - 2);
        records.push(installs(b"b", 5));
        judged(&records, Some("descriptor agreement: node Some(4)'s"));
    }
}

/// Node 4 installs the range above a change that only node 1 has applied, and goes by it.
#[test]
fn a_deed_of_an_installed_replica_waits_for_a_change_of_state_below_its_install() {
    for (before, after) in [(frozen(4), RangeState::Live), (RangeState::Live, frozen(6))] {
        let mut records = cut(&before, &after);
        let on = records.pop().expect("node 1's put");
        records.extend([installs(b"a", 6), puts(4, 7, &after), on]);
        judged(&records, None);
        let mut right = records.clone();
        right.extend(five_entries(&[2], &before));
        right.extend(changes(2, 6, &after));
        judged(&right, None);
        assert_eq!(all(&right), Ok(()));
        // Where every replica that applied the change was cut, the run can end so. Node 1's
        // statement waits, and with it what the two nodes did.
        assert_eq!(all(&records), Ok(()));
        assert_eq!(folded(&records).cut_states(), 3);
        // And one that no state makes right is a violation at once.
        records.truncate(records.len() - 2);
        records.push(applied(4, 2, 7, b"x", ApplyEffect::Applied));
        judged(&records, Some("serving within span: server 4"));
    }
}

#[test]
fn a_frozen_range_refuses_and_no_other_does() {
    const SERVES: &str = "serving within span: server 2";
    let refused = |effect| applied(2, 2, 6, b"b", effect);
    for (state, effect) in [
        (frozen(4), ApplyEffect::Applied),
        (frozen(4), ApplyEffect::OutOfSpan),
        (merging(4), ApplyEffect::Frozen),
        (RangeState::Live, ApplyEffect::Frozen),
    ] {
        let mut records = cut(&state, &RangeState::Live);
        records.truncate(records.len() - 5);
        records.extend(five_entries(&[2], &state));
        records.push(refused(effect));
        judged(&records, Some(SERVES));
    }
    let mut records = cut(&frozen(4), &RangeState::Live);
    records.truncate(records.len() - 5);
    records.push(read(1, 2, b"b", 5));
    judged(
        &records,
        Some("serving within span: server 1 served a read"),
    );
}

/// The fence of a merge refuses a key that the range serves. A key outside its span is refused as that, and any
/// key of a frozen range as frozen.
// D-NNN
#[test]
fn a_range_refuses_as_from_before_a_merge_only_what_it_serves() {
    for (state, key, fault) in [
        (RangeState::Live, b"b", false),
        (merging(4), b"b", false),
        (RangeState::Live, b"x", true),
        (frozen(4), b"b", true),
    ] {
        let mut records = cut(&state, &RangeState::Live);
        records.truncate(records.len() - 5);
        records.extend(five_entries(&[2], &state));
        records.push(applied(2, 2, 6, key, ApplyEffect::Fenced));
        let said = folded(&records).verdict_of(Fold::ServingWithinSpan);
        assert_eq!(said.is_err(), fault, "{key:?}, {state:?}: {said:?}");
    }
}

/// What node 1 does after its start has to agree with what it stated, whatever the map says.
#[test]
fn a_replica_that_acts_against_the_state_it_stated_is_named_at_once() {
    for (before, after) in four_changes() {
        if !before.is_subsumed() && !after.is_subsumed() {
            continue;
        }
        let mut records = cut(&before, &after);
        records.pop();
        records.push(puts(1, 7, &before));
        judged(&records, Some("serving within span: server 1"));
        // What it does by the state that it stated stands where the run ends.
        let records = cut(&before, &after);
        judged(&records, None);
        assert_eq!(all(&records), Ok(()));
        assert_eq!(folded(&records).cut_states(), 2);
    }
}

/// An installed replica that has stated its state at a start is held to it.
#[test]
fn an_installed_replica_that_acts_against_the_state_it_stated_later_is_named() {
    for (before, after) in [(frozen(4), RangeState::Live), (RangeState::Live, frozen(6))] {
        let mut records = cut(&before, &after);
        records.push(installs(b"a", 6));
        records.extend(restarts(4, 6, &after));
        judged(&records, None);
        records.push(puts(4, 7, &before));
        judged(&records, Some("serving within span: server 4"));
    }
}

/// Check 9's own word on a run that ends with `records`, where check 7 says `agrees`.
fn ends_of_a_use(records: &[TraceRecord], agrees: bool) -> Result<(), String> {
    let checker = folded(records);
    assert_eq!(
        checker.verdict_of(Fold::DescriptorAgreement).is_ok(),
        agrees
    );
    assert_eq!(checker.verdict_of(Fold::ServingWithinSpan), Ok(()));
    checker.ended_of(Fold::ServingWithinSpan)
}

/// Node 1 states the range live at 6 and applies puts at 7 and 8. Node 2 traces a freeze at 7. So
/// the put at 8 has the freeze under it, and node 1's statement does not excuse it.
#[test]
fn a_change_traced_above_a_statement_decides_at_the_end_what_was_done_above_it() {
    let live = RangeState::Live;
    let mut records = cut(&frozen(4), &live);
    assert_eq!(ends_of_a_use(&records, true), Ok(()));
    records.push(puts(1, 8, &live));
    assert_eq!(ends_of_a_use(&records, true), Ok(()));
    records.extend(five_entries(&[2], &frozen(4)));
    records.extend(restarts(2, 6, &live));
    records.extend(changes(2, 7, &frozen(7)));
    let ended = ends_of_a_use(&records, true).expect_err("the put lies above a freeze");
    assert!(
        ended.starts_with("serving within span: server 1 applied index 8"),
        "{ended}"
    );
    assert!(ended.ends_with(UNTRACED), "{ended}");
}

/// Node 2 has traced every entry up to node 1's statement. So check 7 names the statement, and what
/// node 1 did by it stays a violation of check 9 where the run ends.
#[test]
fn a_statement_that_check_7_names_excuses_nothing_at_the_end() {
    let mut records = cut(&frozen(4), &RangeState::Live);
    records.extend(five_entries(&[2], &frozen(4)));
    assert_eq!(ends_of_a_use(&records, true), Ok(()));
    records.push(puts(2, 6, &frozen(4)));
    let ended = ends_of_a_use(&records, false).expect_err("no entry is left for the change");
    assert!(
        ended.starts_with("serving within span: server 1 applied index 7"),
        "{ended}"
    );
}

/// A crash cuts a change of the voters and a freeze above it on node 1. Node 2 traces the first and
/// is cut at the second too. At the end the map has the generation and lacks the state alone.
#[test]
fn a_use_stands_at_the_end_once_the_generation_has_been_traced() {
    let shown = |node, index, state: &RangeState| {
        let mut shown = stated(node, 2, index, b"a", b"k", 2);
        if let TraceEvent::RangeDescriptor {
            state: of, voters, ..
        } = &mut shown.event
        {
            (*of, *voters) = (state.clone(), vec![1, 2, 4]);
        }
        shown
    };
    let mut records = cut(&RangeState::Live, &RangeState::Live);
    records.truncate(records.len() - 5);
    let of_1 = [crashed(1), recovered(1, 2, 7), shown(1, 7, &frozen(7))];
    records.extend(of_1);
    records.push(puts(1, 8, &frozen(7)));
    let ended = ends_of_a_use(&records, true).expect_err("nobody traced the generation");
    assert!(ended.ends_with(UNTRACED), "{ended}");
    records.extend(five_entries(&[2], &RangeState::Live));
    records.push(shown(2, 6, &RangeState::Live));
    records.push(changes(2, 6, &RangeState::Live).remove(1));
    assert_eq!(ends_of_a_use(&records, true), Ok(()));
}

#[test]
fn the_checker_asks_what_ends_a_freeze_and_whether_a_frozen_range_took_new_voters() {
    let mut begin = vec![created(2, 2, b"a", b"k", 1, &[1, 2, 3]), restated(2, &[2])];
    begin.extend(five_entries(&[2], &frozen(4)));
    let unfrozen = [begin.clone(), changes(2, 6, &RangeState::Live)].concat();
    judged(&unfrozen, None);
    let change = TraceEvent::RaftChangeAccepted {
        range: 2,
        voters: vec![1, 2, 4],
        applied: 5,
        term: 1,
    };
    let voters = [begin, vec![record(2, change)]].concat();
    let ends = TraceEvent::RangeMergeProposed {
        server: 1,
        range: 1,
        right: 2,
        begun: 3,
        end: ananke_env::MergeEnd::Abort,
        index: 9,
        term: 2,
        own_term_applied: false,
    };
    let early = [unfrozen.clone(), vec![record(1, ends)]].concat();
    let mut unasked = unfrozen;
    let abort = unasked.remove(2);
    assert!(matches!(abort.event, TraceEvent::RangeMergeAborted { .. }));
    for (fold, records) in [
        (Fold::FreezeEnds, unasked),
        (Fold::ChangeWhileMerging, voters),
        (Fold::AttemptEnds, early),
    ] {
        let checker = folded(&records);
        assert_eq!(checker.merges().freezes().count(), 1);
        for said in [checker.verdict_of(fold), checker.ended_of(fold)] {
            let said = said.expect_err("a violation");
            assert!(said.starts_with(fold.words()), "{said}");
        }
        assert!(checker.verdict().is_err());
    }
}

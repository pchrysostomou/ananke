//! What checks 7 and 9 say of a range whose state changes while its generation stays (D-NNN), on
//! traces written by hand.
//!
//! Range 2 is `[a, k)` at generation 1 on nodes 1, 2 and 3. A begin and an abort, or a freeze and
//! an unfreeze, change its state. Node 1 has such a change on its disk when it crashes, and has
//! not traced it. Its start states the state that the change left.

use super::*;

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
        // Where nobody traces the change, it is a violation at the end.
        let ended = all(&records).expect_err("nobody traced the change");
        assert!(
            ended.starts_with("serving within span: server 4"),
            "{ended}"
        );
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
        // And by a change that nobody traces, it is a violation where the run ends.
        let records = cut(&before, &after);
        judged(&records, None);
        let ended = all(&records).expect_err("nobody traced the change");
        assert!(
            ended.starts_with("serving within span: server 1"),
            "{ended}"
        );
        assert!(ended.ends_with(UNTRACED), "{ended}");
    }
}

#[test]
fn the_checker_asks_what_ended_a_freeze_and_whether_a_frozen_range_took_new_voters() {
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
    let mut unasked = unfrozen;
    let abort = unasked.remove(2);
    assert!(matches!(abort.event, TraceEvent::RangeMergeAborted { .. }));
    for (fold, records) in [
        (Fold::FreezeEnds, unasked),
        (Fold::ChangeWhileMerging, voters),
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

/// A reviewer's lists (MARK-revm3ba).
mod revm3ba {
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

    fn final_at_7(state: &RangeState) -> [TraceRecord; 2] {
        let mut shown = stated(1, 2, 7, b"a", b"k", 2);
        if let TraceEvent::RangeDescriptor {
            state: of, voters, ..
        } = &mut shown.event
        {
            (*of, *voters) = (state.clone(), vec![1, 2, 4]);
        }
        let apply = a_committed_configuration(7, 77, &[1, 2, 4], &[], false).remove(2);
        [shown, apply]
    }

    /// Node 1 has the final configuration at 7 on its disk when it crashes, and traces its append
    /// at the restart: as the last entry, or with one after it.
    fn a_final_configuration_stated_at_a_start(with_another: bool) -> Vec<TraceRecord> {
        let live = RangeState::Live;
        let mut records = range_2_on_three_nodes();
        records.extend(five_entries(&[1], &live));
        records.extend(a_committed_configuration(
            6,
            66,
            &[1, 2, 3],
            &[1, 2, 4],
            true,
        ));
        records.push(crashed(1));
        records.push(a_committed_configuration(6, 66, &[1, 2, 3], &[1, 2, 4], true).remove(0));
        let of_7 = a_committed_configuration(7, 77, &[1, 2, 4], &[], false);
        records.push(of_7[0].clone());
        if with_another {
            records.push(a_committed_configuration(8, 88, &[1, 2, 4], &[], false).remove(0));
        }
        records.push(of_7[1].clone());
        records.extend([recovered(1, 2, 6), shows(1, 6, &live), restated(1, &[2])]);
        records.extend(final_at_7(&live));
        records
    }

    #[test]
    fn a_final_configuration_restated_as_the_last_entry_is_known() {
        let checker = folded(&a_final_configuration_stated_at_a_start(false));
        assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));
    }

    #[test]
    fn a_final_configuration_restated_below_another_entry_is_a_configuration() {
        let checker = folded(&a_final_configuration_stated_at_a_start(true));
        assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));
    }

    /// SHARD.md §6: a joint entry can come above the freeze. The freeze at 5 is cut.
    #[test]
    fn a_frozen_range_whose_voters_changed_above_its_cut_freeze_passes() {
        let state = frozen(5);
        let mut records = range_2_on_three_nodes();
        records.extend((1..=4).map(|index| puts(1, index, &RangeState::Live)));
        records.extend(restarts(1, 5, &state));
        records.extend(a_committed_configuration(
            6,
            66,
            &[1, 2, 3],
            &[1, 2, 4],
            true,
        ));
        records.extend(a_committed_configuration(7, 77, &[1, 2, 4], &[], false).drain(..2));
        records.extend(final_at_7(&state));
        for cut in [false, true] {
            if !cut {
                records.extend(restarts(2, 6, &state));
            } else {
                records.extend(changes(3, 5, &state));
            }
            let checker = folded(&records);
            for fold in [Fold::DescriptorAgreement, Fold::SplitLineage] {
                assert_eq!(checker.verdict_of(fold), Ok(()), "{cut}");
                assert_eq!(checker.ended_of(fold), Ok(()), "{cut}");
            }
        }
    }

    fn draw(seed: &mut u64, of: u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        (*seed >> 11) % of
    }

    /// A right run: twelve entries, of which some change the state, applied by nodes 1 to 3 and by
    /// node 4 once it has installed the range, with applies that a crash cuts and with installs.
    fn drawn(seed: u64) -> Vec<TraceRecord> {
        let mut seed = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut log = vec![RangeState::Live];
        for index in 1..=12_u64 {
            let last = log[log.len() - 1].clone();
            log.push(match (draw(&mut seed, 5) < 2, last == RangeState::Live) {
                (false, _) => last,
                (true, false) => RangeState::Live,
                (true, true) if draw(&mut seed, 2) == 0 => merging(index),
                (true, true) => frozen(index),
            });
        }
        let state = |index: u64| &log[usize::try_from(index).expect("small")];
        let mut at = [Some(0_u64), Some(0), Some(0), None];
        let mut records = range_2_on_three_nodes();
        for _ in 0..34 {
            let place = usize::try_from(draw(&mut seed, 4)).expect("small");
            let node = u64::try_from(place).expect("small") + 1;
            let most = at.iter().flatten().copied().max().unwrap_or(0);
            let Some(applied) = at[place] else {
                if most > 0 && draw(&mut seed, 4) == 0 {
                    at[place] = Some(most);
                    records.extend([installs(b"a", most), restated(4, &[2])]);
                }
                continue;
            };
            let what = draw(&mut seed, 20);
            if what < 11 && applied < 12 {
                let next = applied + 1;
                at[place] = Some(next);
                if state(next) == state(applied) {
                    records.push(puts(node, next, state(next)));
                } else {
                    records.extend(changes(node, next, state(next)));
                }
            } else if what < 17 {
                let to = (applied + draw(&mut seed, 3)).min(12);
                at[place] = Some(to);
                records.extend(restarts(node, to, state(to)));
            } else if most > applied {
                at[place] = Some(most);
                records.extend([recovered(node, 2, most), shows(node, most, state(most))]);
            }
        }
        records
    }

    const ASKED: [Fold; 3] = [
        Fold::DescriptorAgreement,
        Fold::ServingWithinSpan,
        Fold::SplitLineage,
    ];

    #[test]
    fn no_prefix_of_a_drawn_right_run_fails_checks_7_9_and_18() {
        let mut waited = 0;
        for seed in 0..1_000 {
            let records = drawn(seed);
            let mut checker = Checker::new(true);
            for (place, record) in records.iter().enumerate() {
                checker.push(record);
                for fold in ASKED {
                    let said = checker.verdict_of(fold);
                    assert_eq!(said, Ok(()), "seed {seed}, record {place}: {record:?}");
                }
            }
            waited += usize::from(checker.cut_states() > 0);
            for fold in [Fold::DescriptorAgreement, Fold::SplitLineage] {
                assert_eq!(checker.ended_of(fold), Ok(()), "seed {seed}");
            }
        }
        assert!(waited > 100, "{waited} runs end with a cut state");
    }

    #[test]
    fn no_drawn_right_run_fails_check_9_where_it_ends() {
        let failed: Vec<_> = (0..1_000)
            .filter_map(|seed| {
                let end = folded(&drawn(seed)).ended_of(Fold::ServingWithinSpan);
                end.err().map(|fault| (seed, fault))
            })
            .collect();
        assert!(
            failed.is_empty(),
            "{} of 1000 fail: {:?}",
            failed.len(),
            failed.first()
        );
    }
}

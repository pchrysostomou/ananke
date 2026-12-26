//! Runs in which a crash cut changes of a range's state, drawn and by hand. Checks 7, 9 and 18 let
//! the right ones pass at every record and where they end, and name the one that lost a state
//! (D-255).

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

/// 1,000 runs, asked at each record and where they end.
#[test]
fn no_drawn_right_run_fails_checks_7_9_and_18() {
    let asked = [
        Fold::DescriptorAgreement,
        Fold::ServingWithinSpan,
        Fold::SplitLineage,
    ];
    let mut waited = 0;
    for seed in 0..1_000 {
        let mut checker = Checker::new(true);
        for (place, record) in drawn(seed).iter().enumerate() {
            checker.push(record);
            for fold in asked {
                let said = checker.verdict_of(fold);
                assert_eq!(said, Ok(()), "seed {seed}, record {place}: {record:?}");
            }
        }
        waited += usize::from(checker.cut_states() > 0);
        for fold in asked {
            assert_eq!(checker.ended_of(fold), Ok(()), "seed {seed}");
        }
    }
    assert!(waited > 100, "{waited} runs end with a cut state");
}

//! The reviewer's breaks: each one on its own, against every test of the two modules.
use std::panic::{AssertUnwindSafe, catch_unwind, set_hook};
use std::sync::atomic::Ordering;

use super::BREAK;

const TESTS: &[(&str, fn())] = &[
    ("a_step_fills_the_free_slots_from_the_fullest_node_to_the_emptiest", crate::rebalance::tests::a_step_fills_the_free_slots_from_the_fullest_node_to_the_emptiest),
    ("what_is_in_flight_counts_as_done_and_against_the_cap", crate::rebalance::tests::what_is_in_flight_counts_as_done_and_against_the_cap),
    ("a_leader_hands_over_before_its_own_replica_goes", crate::rebalance::tests::a_leader_hands_over_before_its_own_replica_goes),
    ("quarantined_replicas_go_first_then_drains_and_then_the_balance", crate::rebalance::tests::quarantined_replicas_go_first_then_drains_and_then_the_balance),
    ("a_range_that_is_left_alone_holds_up_no_other", crate::rebalance::tests::a_range_that_is_left_alone_holds_up_no_other),
    ("no_replica_goes_where_the_range_is_or_where_it_cannot_stay", crate::rebalance::tests::no_replica_goes_where_the_range_is_or_where_it_cannot_stay),
    ("a_difference_of_one_is_rest", crate::rebalance::tests::a_difference_of_one_is_rest),
    ("a_small_cluster_comes_to_rest_whatever_the_order_of_events", crate::rebalance::tests::a_small_cluster_comes_to_rest_whatever_the_order_of_events),
    ("a_thousand_ranges_with_moves_that_all_go_well", crate::rebalance::tests::a_thousand_ranges_with_moves_that_all_go_well),
    ("a_thousand_ranges_come_to_rest_under_faults", crate::rebalance::tests::a_thousand_ranges_come_to_rest_under_faults),
    ("balance::a_tenth_of_the_mean_is_within_the_band_and_more_is_not", crate::invariants::balance::tests::a_tenth_of_the_mean_is_within_the_band_and_more_is_not),
    ("balance::a_window_opens_one_bound_after_the_first_record_of_its_change", crate::invariants::balance::tests::a_window_opens_one_bound_after_the_first_record_of_its_change),
    ("balance::a_removed_node_has_neither_replica_nor_leader", crate::invariants::balance::tests::a_removed_node_has_neither_replica_nor_leader),
    ("balance::no_window_follows_a_change_that_the_scenario_did_not_name", crate::invariants::balance::tests::no_window_follows_a_change_that_the_scenario_did_not_name),
    ("balance::a_fault_closes_the_window_and_the_next_opens_one_bound_after_its_end", crate::invariants::balance::tests::a_fault_closes_the_window_and_the_next_opens_one_bound_after_its_end),
    ("balance::a_window_waits_for_the_later_of_its_change_and_the_last_fault", crate::invariants::balance::tests::a_window_waits_for_the_later_of_its_change_and_the_last_fault),
    ("balance::the_end_of_an_empty_removed_node_is_no_fault", crate::invariants::balance::tests::the_end_of_an_empty_removed_node_is_no_fault),
    ("balance::a_node_that_lost_its_store_is_in_no_mean", crate::invariants::balance::tests::a_node_that_lost_its_store_is_in_no_mean),
    ("balance::a_start_says_which_replicas_a_node_has", crate::invariants::balance::tests::a_start_says_which_replicas_a_node_has),
    ("balance::an_office_ends_with_its_leader_and_belongs_to_the_highest_term", crate::invariants::balance::tests::an_office_ends_with_its_leader_and_belongs_to_the_highest_term),
    ("balance::a_window_follows_each_instant_that_was_named", crate::invariants::balance::tests::a_window_follows_each_instant_that_was_named),
    ("balance::a_trace_without_a_window_passes_and_says_that_it_had_none", crate::invariants::balance::tests::a_trace_without_a_window_passes_and_says_that_it_had_none),
    ("balance::a_cluster_without_replicas_or_leaders_is_not_balanced", crate::invariants::balance::tests::a_cluster_without_replicas_or_leaders_is_not_balanced),
    ("balance::the_first_violation_stays", crate::invariants::balance::tests::the_first_violation_stays),
    ("balance::the_check_agrees_with_the_second_reading_on_any_records", crate::invariants::balance::tests::the_check_agrees_with_the_second_reading_on_any_records),
    ("balance::the_policy_at_rest_is_balanced_at_the_small_sizes", crate::invariants::balance::tests::the_policy_at_rest_is_balanced_at_the_small_sizes),
    ("balance::the_check_agrees_with_the_second_reading_on_the_models_trace", crate::invariants::balance::tests::the_check_agrees_with_the_second_reading_on_the_models_trace),
    ("balance::the_policy_at_rest_is_balanced_with_a_thousand_ranges", crate::invariants::balance::tests::the_policy_at_rest_is_balanced_with_a_thousand_ranges),
    ("balance::a_policy_that_ignores_leaders_is_caught", crate::invariants::balance::tests::a_policy_that_ignores_leaders_is_caught),
];

#[test]
fn rr1_breaks() {
    set_hook(Box::new(|_| {}));
    for n in (0..=9).chain(11..=18).chain([100]) {
        BREAK.store(n, Ordering::Relaxed);
        let red: Vec<&str> = TESTS
            .iter()
            .filter(|(_, test)| catch_unwind(AssertUnwindSafe(test)).is_err())
            .map(|(name, _)| *name)
            .collect();
        eprintln!("RR1B break {n}: red {} of {} {red:?}", red.len(), TESTS.len());
    }
    BREAK.store(0, Ordering::Relaxed);
}

#[test]
fn rr1_with_the_repair() {
    for n in [0, 100] {
        BREAK.store(n, Ordering::Relaxed);
        println!("RR1B repair {}", n == 100);
        super::rr1::unequal_voters();
    }
}

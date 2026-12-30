//! The client whose answer is lost, over many seeds (D-300).

use ananke_client::{Failed, Variant};
use ananke_sim::client::{Report, run};
use ananke_sim::{seeds, sweep};

/// A run in which the writer lost no answer shows nothing.
fn reports(variant: Variant) -> Vec<Report> {
    let reports = sweep(seeds(), |seed| run(seed, variant));
    for report in &reports {
        assert!(report.sends > 0 && report.lost > 0, "{report:?}");
    }
    reports
}

#[test]
fn a_write_whose_answer_is_lost_is_sent_once_and_told_as_unknown() {
    for report in reports(Variant::Correct) {
        assert_eq!(report.check(), Ok(()));
        assert_eq!(report.sends, 1, "{report:?}");
        assert_eq!(report.ended, Some(Err(Failed::Unknown)), "{report:?}");
    }
}

#[test]
fn a_client_that_writes_again_after_a_silence_puts_the_old_value_over_the_new_one() {
    for report in reports(Variant::WritesAgain) {
        let caught = report.check().expect_err("the put took effect once");
        assert!(caught.contains("took effect twice"), "{caught}");
    }
}

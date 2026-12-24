//! Audit only: takes decisions out of every run.
use std::cell::RefCell;

use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};

/// One decision and the variants that take it out.
pub type Rule = (&'static str, &'static [Variant], &'static [NodeVariant], &'static [RangeVariant]);

/// The decisions.
pub const RULES: [Rule; 13] = [
    ("209", &[], &[], &[RangeVariant::MetaHintOutlivesItsLeader, RangeVariant::RefillTurnMovesTwice]),
    ("210", &[], &[], &[RangeVariant::AppliedCopyDropped]),
    ("211", &[], &[], &[RangeVariant::LeaseAnswersACollector, RangeVariant::ReturnsBelowRemoval, RangeVariant::ReturnsInTheStreamsTerm]),
    ("214", &[], &[], &[RangeVariant::SplitIgnoresHeldRightHalf]),
    ("212", &[Variant::ReseededCountsAtOnce], &[NodeVariant::UnfinishedReseedOpened], &[]),
    ("213", &[Variant::LeftOutNeverStands, Variant::SilentServerKeepsItsLeader], &[], &[]),
    ("215", &[Variant::LeaseOutlivesHandOver, Variant::HandOverMarkKept, Variant::PromiseForgottenAtStart, Variant::PromiseForgottenAtAnswer], &[], &[]),
    ("215t", &[Variant::LateTicksAfterMessages, Variant::AnswerToAnEarlierTermCounts], &[], &[]),
    ("217", &[], &[NodeVariant::SweepReadsTheRecordFirst], &[]),
    ("219", &[Variant::DeposedLeaderStandsAtOnce], &[], &[]),
    ("220", &[], &[NodeVariant::JobsRunInsideTheSwitch], &[]),
    ("166", &[], &[], &[]),
    ("195", &[], &[NodeVariant::UnheldLocalDropped], &[]),
];

/// The ten decisions that `*_as_found` takes out.
pub const FOUND: [&str; 11] = ["209", "210", "211", "214", "212", "213", "215", "215t", "217", "219", "220"];

thread_local! {
    static OUT: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

/// What is out on this thread.
#[must_use]
pub fn out() -> Vec<String> {
    OUT.with(|out| out.borrow().clone()).unwrap_or_else(|| {
        std::env::var("AUDIT_OUT").unwrap_or_default().split(',').filter(|s| !s.is_empty()).map(str::to_owned).collect()
    })
}

struct Restore(Option<Vec<String>>);

impl Drop for Restore {
    fn drop(&mut self) {
        OUT.with(|out| *out.borrow_mut() = self.0.take());
    }
}

/// `run` with the decisions of `rules` out.
pub fn under<T>(rules: &[&str], run: impl FnOnce() -> T) -> T {
    let before = OUT.with(|out| out.borrow_mut().replace(rules.iter().map(|r| (*r).to_owned()).collect()));
    let _restore = Restore(before);
    run()
}

/// The three sets of a run with what is out on this thread taken out as well.
#[must_use]
pub fn sets(mut cores: Variants, mut node: NodeVariants, mut range: RangeVariants) -> (Variants, NodeVariants, RangeVariants) {
    let out = out();
    ananke_shard::NOASK.with(|c| c.set(out.iter().any(|o| o == "166")));
    for (_, c, n, r) in RULES.iter().filter(|rule| out.iter().any(|o| o == rule.0)) {
        cores = c.iter().fold(cores, |set, v| set.with(*v));
        node = n.iter().fold(node, |set, v| set.with(*v));
        range = r.iter().fold(range, |set, v| set.with(*v));
    }
    (cores, node, range)
}

/// Every set of decisions that the audit runs, by name.
#[must_use]
pub fn all_sets() -> Vec<(String, Vec<&'static str>)> {
    let mut sets = vec![("found".to_owned(), FOUND.to_vec())];
    let mut none = FOUND.to_vec();
    none.push("166");
    sets.push(("noask".to_owned(), none));
    sets.push(("now".to_owned(), vec![]));
    for rule in FOUND {
        sets.push((format!("only{rule}"), FOUND.iter().copied().filter(|r| *r != rule).collect()));
    }
    for rule in FOUND {
        sets.push((format!("but{rule}"), vec![rule]));
    }
    sets.push(("but166".to_owned(), vec!["166"]));
    sets
}

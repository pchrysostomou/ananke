//! The settings, and what each run of them has to show.

use super::*;

/// Both ranges on nodes 0 to 2. R's generation is two above L's, as after a move away and back.
const TWO: [(usize, (u8, u8), u8, u8, usize); 2] =
    [(L, (2, 4), 1, 0b111, 0), (R, (4, 6), 3, 0b111, 1)];

/// One merge, with both leaders lost once, one replica that applies late, a copy, and a split of L.
fn one_merge() -> Setting {
    let left = Budget {
        offices: [0, 1, 1, 0, 0],
        slow: 1,
        copies: 1,
        requests: 1,
        splits: 1,
        ..Budget::default()
    };
    Setting {
        name: "one merge",
        start: World::new(&TWO, left),
        merges: &[(L, R)],
        splits: &[(L, 3)],
        changes: &[],
        slow: &[(L, 0b111), (R, 0b111)],
        down: 0,
        forks: false,
    }
}

/// A merge, a split of L at R's old start, and the new half moved off a node whose L applies late.
fn split_after_it() -> Setting {
    let left = Budget {
        slow: 1,
        requests: 1,
        splits: 1,
        changes: 1,
        ..Budget::default()
    };
    Setting {
        name: "a split after the merge",
        start: World::new(&TWO, left),
        merges: &[(L, R)],
        splits: &[(L, 4)],
        changes: &[(N, 0b1011)],
        slow: &[(L, 0b100)],
        down: 0,
        forks: false,
    }
}

/// The rules leave no harm in any order.
fn holds(setting: Setting, rules: Rules) {
    let name = setting.name;
    let run = Model { rules, setting }.run(None);
    println!(
        "{name}: {} states, {} rests, {:?}",
        run.states, run.rests, run.found
    );
    assert!(run.found.is_none(), "{name}: {:?}", run.found);
}

/// Without `rule` there is an order that ends in `harm`.
fn shows(setting: Setting, rule: Rule, harm: Harm) {
    let name = setting.name;
    let run = Model {
        rules: Rules::without(rule),
        setting,
    }
    .run(Some(harm));
    println!(
        "{name}, without {rule:?}: {} states, {:?}",
        run.states, run.found
    );
    assert!(run.found.is_some(), "{name}: no {harm:?} without {rule:?}");
}

#[test]
fn one_merge_is_right_with_the_gate() {
    holds(one_merge(), Rules::ALL);
}

#[test]
fn one_merge_is_right_without_the_gate() {
    holds(one_merge(), Rules::without(Rule::Gate));
}

#[test]
fn a_split_after_the_merge_is_right() {
    holds(split_after_it(), Rules::ALL);
}

#[test]
fn the_variants_are_found() {
    shows(one_merge(), Rule::EveryRightApplied, Harm::LostWrites);
    shows(
        one_merge(),
        Rule::HigherGeneration,
        Harm::GenerationNotAbove,
    );
    shows(one_merge(), Rule::UnfreezeOnRecord, Harm::TwoOwners);
    shows(one_merge(), Rule::Resume, Harm::FrozenForGood);
}

#[test]
fn a_freeze_needs_its_attempt_and_its_leader_asks_again() {
    shows(one_merge(), Rule::SubsumeAfterBegin, Harm::FrozenForGood);
    shows(one_merge(), Rule::AskAgain, Harm::FrozenForGood);
}

/// D-208's three conditions of the second proof, without the fourth that the plan adds.
#[test]
fn a_collector_takes_the_r_that_its_own_l_still_needs() {
    shows(
        split_after_it(),
        Rule::ProofSparesNeeded,
        Harm::NeedlessStall,
    );
}

//! The settings, and what each run of them has to show.

use super::*;

/// Both ranges on nodes 0 to 2. R's generation is two above L's, as after a move away and back.
const TWO: [(usize, (u8, u8), u8, u8, usize); 2] =
    [(L, (2, 4), 1, 0b111, 0), (R, (4, 6), 3, 0b111, 1)];

/// One merge under trouble: offices lost by L and by R, replicas that apply late, copies, splits of L.
fn one_merge([left, right, slow, copies, splits]: [u8; 5]) -> Setting {
    let offices = [0, left, right, 0, 0];
    let left = Budget {
        offices,
        slow,
        copies,
        requests: 1,
        splits,
        ..Budget::default()
    };
    Setting {
        name: "one merge",
        start: World::new(&TWO, left),
        merges: &[(L, R)],
        splits: &[(L, 3)],
        changes: &[],
        slow: &[(L, 0b011), (R, 0b101)],
        down: 0,
        forks: false,
    }
}

/// R's voters change around the freeze.
fn voters_change(forks: bool) -> Setting {
    // A read that nobody confirmed does harm only once a third leader brings the joint entry back.
    let offices = [0, 0, 2 * u8::from(forks), 0, 0];
    let left = Budget {
        offices,
        requests: 1,
        changes: 1,
        ..Budget::default()
    };
    Setting {
        name: "a change of R's voters",
        start: World::new(&TWO, left),
        merges: &[(L, R)],
        splits: &[],
        changes: &[(R, 0b1011), (R, 0b11001)],
        slow: &[],
        down: 0,
        forks,
    }
}

/// A node is down across the merge and what follows it.
fn left_behind(lost: u8, changes: u8) -> Setting {
    let left = Budget {
        down: 1,
        lost,
        requests: 1,
        splits: 1,
        changes,
        ..Budget::default()
    };
    Setting {
        name: "a node left behind",
        start: World::new(&TWO, left),
        merges: &[(L, R)],
        splits: &[(L, 3), (L, 4)],
        changes: &[(L, 0b1011)],
        slow: &[],
        down: 0b100,
        forks: false,
    }
}

/// K takes L in after an attempt of L that was given up, and may be split.
fn records() -> Setting {
    let offices = [0, 1, 0, 0, 0];
    let left = Budget {
        offices,
        requests: 2,
        splits: 1,
        ..Budget::default()
    };
    let ranges = [(K, (0, 2), 1, 0b111, 0), TWO[0], TWO[1]];
    Setting {
        name: "three ranges",
        start: World::new(&ranges, left),
        merges: &[(L, R), (K, L)],
        splits: &[(K, 1), (K, 2)],
        changes: &[],
        slow: &[],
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
fn one_merge_l_loses_its_leader() {
    holds(one_merge([1, 0, 1, 0, 0]), Rules::ALL);
}

#[test]
fn one_merge_l_loses_its_leader_without_the_gate() {
    holds(one_merge([1, 0, 1, 0, 0]), Rules::without(Rule::Gate));
}

#[test]
fn one_merge_r_loses_its_leader() {
    holds(one_merge([0, 1, 1, 0, 0]), Rules::ALL);
}

#[test]
fn one_merge_r_loses_its_leader_without_the_gate() {
    holds(one_merge([0, 1, 1, 0, 0]), Rules::without(Rule::Gate));
}

#[test]
fn one_merge_both_lose_their_leaders() {
    holds(one_merge([1, 1, 0, 0, 0]), Rules::ALL);
}

#[test]
fn one_merge_both_lose_their_leaders_without_the_gate() {
    holds(one_merge([1, 1, 0, 0, 0]), Rules::without(Rule::Gate));
}

#[test]
fn one_merge_copies_and_a_split() {
    holds(one_merge([1, 0, 0, 1, 1]), Rules::ALL);
}

#[test]
fn one_merge_copies_and_a_split_without_the_gate() {
    holds(one_merge([1, 0, 0, 1, 1]), Rules::without(Rule::Gate));
}

#[test]
fn a_change_of_voters_is_right() {
    holds(voters_change(false), Rules::ALL);
}

#[test]
fn a_change_of_voters_with_forks_is_right() {
    holds(voters_change(true), Rules::ALL);
}

#[test]
fn a_node_left_behind_is_right() {
    holds(left_behind(0, 1), Rules::ALL);
}

#[test]
fn a_node_left_behind_that_lost_its_store_is_right() {
    holds(left_behind(1, 1), Rules::ALL);
}

#[test]
fn three_ranges_is_right() {
    holds(records(), Rules::ALL);
}

#[test]
fn a_split_after_the_merge_is_right() {
    holds(split_after_it(), Rules::ALL);
}

#[test]
fn the_variants_are_found() {
    shows(
        voters_change(false),
        Rule::SameVoters,
        Harm::DifferentVoters,
    );
    shows(
        one_merge([0, 0, 1, 0, 0]),
        Rule::EveryRightApplied,
        Harm::LostWrites,
    );
    shows(
        one_merge([1, 0, 0, 0, 0]),
        Rule::HigherGeneration,
        Harm::GenerationNotAbove,
    );
    shows(
        one_merge([1, 0, 0, 0, 0]),
        Rule::UnfreezeOnRecord,
        Harm::TwoOwners,
    );
    shows(
        one_merge([1, 0, 0, 0, 0]),
        Rule::Resume,
        Harm::FrozenForGood,
    );
}

#[test]
fn a_freeze_needs_its_attempt_and_its_leader_asks_again() {
    shows(
        one_merge([1, 0, 0, 0, 0]),
        Rule::SubsumeAfterBegin,
        Harm::FrozenForGood,
    );
    shows(
        one_merge([1, 0, 0, 0, 0]),
        Rule::AskAgain,
        Harm::FrozenForGood,
    );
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

#[test]
fn the_coordinator_reads_r_last_and_the_freeze_first() {
    shows(
        voters_change(false),
        Rule::ReadLast,
        Harm::GenerationNotAbove,
    );
    shows(
        voters_change(false),
        Rule::FreezeFirst,
        Harm::GenerationNotAbove,
    );
}

#[test]
fn the_read_of_r_is_linearizable() {
    shows(
        voters_change(true),
        Rule::ConfirmedRead,
        Harm::GenerationNotAbove,
    );
}

#[test]
fn an_abort_record_follows_the_start_key_of_l() {
    shows(records(), Rule::RecordFollowsMerge, Harm::FrozenForGood);
    shows(records(), Rule::RecordFollowsSplit, Harm::FrozenForGood);
}

#[test]
fn a_snapshot_ends_an_r_that_was_left_behind_and_no_other() {
    shows(
        left_behind(0, 0),
        Rule::LeftBehindEnds,
        Harm::NeverInstalled,
    );
    shows(left_behind(0, 0), Rule::NeededStays, Harm::NeedlessStall);
}

#[test]
fn a_placeholder_of_l_needs_no_r() {
    shows(left_behind(1, 1), Rule::NeedyHasData, Harm::NeverInstalled);
}

/// The second of D-208's three conditions is what holds where the fourth is missing.
#[test]
fn a_collectors_proof_leaves_its_node_out() {
    let three = Rules::without(Rule::ProofSparesNeeded);
    holds(one_merge([0, 0, 1, 0, 0]), three);
    let two = three.and_without(Rule::ProofLeavesNodeOut);
    let run = Model {
        rules: two,
        setting: one_merge([0, 0, 1, 0, 0]),
    }
    .run(Some(Harm::NeedlessStall));
    assert!(run.found.is_some(), "a voter keeps the R that it needs");
}

#[test]
fn a_collectors_proof_covers_the_start_key() {
    let ranges = [(K, (0, 2), 9, 0b11100, 3), TWO[0], TWO[1]];
    let setting = Setting {
        start: World::new(&ranges, Budget::default()),
        ..records()
    };
    shows(setting, Rule::ProofCovers, Harm::VoterDeleted);
}

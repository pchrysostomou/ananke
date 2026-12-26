//! The settings, and what each run of them has to show.
//!
//! The small settings run at every tier. The largest run where a tier has a thousand seeds or more, since
//! those tiers build optimized: [`at_night`]. A setting can begin in the middle, by the steps that lead
//! there from its first state.

use super::*;

/// Both ranges on nodes 0 to 2. R's generation is two above L's, as after a move away and back.
const TWO: [Start; 2] = [(L, (2, 4), 1, 0b111, 0), (R, (4, 6), 3, 0b111, 1)];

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
        dead: 0,
        forks: false,
        restless: false,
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
        dead: 0,
        forks,
        restless: false,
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
        splits: &[(L, 3), (L, 4), (L, 5)],
        changes: &[(L, 0b1011)],
        slow: &[],
        down: 0b100,
        dead: 0,
        forks: false,
        restless: false,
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
        dead: 0,
        forks: false,
        restless: false,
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
        dead: 0,
        forks: false,
        restless: false,
    }
}

/// L asks for the merge of R, and R freezes. L has read R and has proposed `Merge`.
const UP_TO_MERGE: [Step; 8] = [
    Step::Request(L, R),
    Step::Commit(L, 2),
    Step::Send(L, true),
    Step::Commit(R, 2),
    Step::LookFreeze(L),
    Step::LookChange(L),
    Step::Answer(L),
    Step::Propose(L),
];

/// L moves from nodes 0 to 2 onto the nodes 0, 3 and 4.
const L_MOVES: [Step; 6] = [
    Step::Change(L, 0b11001),
    Step::Install(L, 3),
    Step::Install(L, 4),
    Step::Joint(L),
    Step::Commit(L, 4),
    Step::Commit(L, 5),
];

fn way(parts: &[&[Step]]) -> Vec<Step> {
    parts.concat()
}

/// K and L have each had an attempt with the same `h`. K's was given up, so K has a record of it. L's
/// merged. Nodes 1 and 2 left L's voters before they had come to `m`, and are still a majority of R's.
/// Then K may take L in.
fn an_heir_with_a_record_of_its_own(offices: [u8; RANGES]) -> Setting {
    let ranges = [(K, (0, 2), 1, 0b111, 0), TWO[0], TWO[1]];
    let gives_up = [
        Step::Request(K, L),
        Step::Commit(K, 2),
        Step::Lose(K),
        Step::Elect(K, 0, 2, false),
        Step::Commit(K, 3),
        Step::GiveUp(K),
        Step::Commit(K, 4),
    ];
    let late = [Step::Slow(L, 1), Step::Slow(L, 2), Step::Commit(L, 3)];
    let k_moves = [
        Step::Change(K, 0b11001),
        Step::Install(K, 3),
        Step::Install(K, 4),
        Step::Joint(K),
        Step::Commit(K, 5),
        Step::Commit(K, 6),
    ];
    let left = Budget {
        offices,
        requests: 1,
        ..Budget::default()
    };
    Setting {
        name: "an heir of L with a record of its own",
        start: World::new(&ranges, Budget::default()),
        changes: &[(K, 0b11001), (L, 0b11001)],
        slow: &[(L, 0b110)],
        ..records()
    }
    .after(
        &way(&[&gives_up, &UP_TO_MERGE, &late, &L_MOVES, &k_moves]),
        left,
    )
}

/// The same two nodes have a majority of R after the merge, and L is split.
fn a_majority_of_r_is_left(splits: &'static [(usize, u8)], offices: [u8; RANGES]) -> Setting {
    let late = [Step::Slow(L, 1), Step::Slow(L, 2), Step::Commit(L, 3)];
    let left = Budget {
        offices,
        splits: 1,
        ..Budget::default()
    };
    Setting {
        name: "a majority of R left behind",
        splits,
        changes: &[(L, 0b11001)],
        slow: &[(L, 0b110)],
        ..split_after_it()
    }
    .after(&way(&[&UP_TO_MERGE, &late, &L_MOVES]), left)
}

/// Node 2 is cut off after `f`. L has merged R and moved off that node. K may take L in and move onto it.
fn an_heir_moves_onto_the_node(offices: [u8; RANGES]) -> Setting {
    let ranges = [(K, (0, 2), 1, 0b1011, 0), TWO[0], TWO[1]];
    let cut_off = [
        Step::Down(2),
        Step::Commit(L, 3),
        Step::Change(L, 0b1011),
        Step::Install(L, 3),
        Step::Joint(L),
        Step::Commit(L, 4),
        Step::Commit(L, 5),
    ];
    let left = Budget {
        offices,
        requests: 1,
        changes: 1,
        ..Budget::default()
    };
    Setting {
        name: "an heir of L moves onto a node left behind",
        start: World::new(&ranges, Budget::default()),
        splits: &[],
        changes: &[(L, 0b1011), (K, 0b111)],
        down: 0b100,
        ..records()
    }
    .after(&way(&[&UP_TO_MERGE, &cut_off]), left)
}

/// L has given an attempt up, and its coordinator lost office before it could unfreeze R. Then K may take
/// L in, move and be split, in any order.
fn the_record_moves(changes: u8, splits: u8) -> Setting {
    let ranges = [(K, (0, 2), 1, 0b111, 0), TWO[0], TWO[1]];
    let gives_up = [
        Step::Request(L, R),
        Step::Commit(L, 2),
        Step::Send(L, true),
        Step::Commit(R, 2),
        Step::Lose(L),
        Step::Elect(L, 0, 2, false),
        Step::Commit(L, 3),
        Step::GiveUp(L),
        Step::Commit(L, 4),
        Step::Lose(L),
    ];
    let left = Budget {
        requests: 1,
        splits,
        changes,
        ..Budget::default()
    };
    Setting {
        name: "the record of L goes along",
        start: World::new(&ranges, Budget::default()),
        changes: &[(K, 0b1011)],
        ..records()
    }
    .after(&gives_up, left)
}

/// All have applied `f`, and `Merge` is proposed. Node 2 loses its store. Snapshots of L from below `m`
/// and of R from below `f` can come back to it, while L is split at `k`, below it or above it.
fn both_come_back_from_below(splits: u8, old: u8) -> Setting {
    let left = Budget {
        down: 1,
        lost: 1,
        splits,
        old,
        ..Budget::default()
    };
    Setting {
        name: "a store lost before the merge applies",
        ..left_behind(1, 0)
    }
    .after(&UP_TO_MERGE, left)
}

/// L has merged R. It moves onto a node that never had R, and an old snapshot of it may go there.
fn l_moves_after_the_merge() -> Setting {
    let left = Budget {
        changes: 1,
        old: 1,
        ..Budget::default()
    };
    Setting {
        name: "a move of L after the merge",
        ..left_behind(0, 1)
    }
    .after(&way(&[&UP_TO_MERGE, &[Step::Commit(L, 3)]]), left)
}

/// As the test says that uses it. One of L's other voters may go down for good.
fn joins_again(dead: u8) -> Setting {
    let begins = [
        Step::Change(L, 0b1011),
        Step::Install(L, 3),
        Step::Lose(L),
        Step::Elect(L, 0, 1, false),
        Step::Commit(L, 2),
        Step::Request(L, R),
        Step::Commit(L, 3),
    ];
    let left = Budget {
        changes: 1,
        dead,
        ..Budget::default()
    };
    Setting {
        name: "a node of a change given up joins after the merge",
        dead: 0b011,
        ..left_behind(0, 1)
    }
    .after(
        &way(&[&begins, &UP_TO_MERGE[2..], &[Step::Commit(L, 4)]]),
        left,
    )
}

/// L moved from node 3 onto node 2 before the merge, so that both ranges have the same voters. Node 3 has
/// not collected its L yet, and L may move back onto it. SHARD.md §7 has nobody choose such a node, but no
/// leader checks that. One of L's other voters may go down for good.
fn one_that_left_joins_again(dead: u8) -> Setting {
    let ranges = [(L, (2, 4), 1, 0b1011, 0), TWO[1]];
    let leaves = [
        Step::Change(L, 0b111),
        Step::Install(L, 2),
        Step::Joint(L),
        Step::Commit(L, 2),
        Step::Commit(L, 3),
    ];
    let left = Budget {
        requests: 1,
        changes: 1,
        dead,
        ..Budget::default()
    };
    Setting {
        name: "a node that left before the merge joins after it",
        start: World::new(&ranges, Budget::default()),
        splits: &[],
        changes: &[(L, 0b111), (L, 0b1011)],
        down: 0,
        dead: 0b011,
        ..left_behind(0, 1)
    }
    .after(&leaves, left)
}

/// Node 2 loses its store once all have applied `f` and `Merge` is proposed. [`left_behind`] has it
/// down at any time.
fn a_store_lost_after_the_freeze() -> Setting {
    let left = Budget {
        down: 1,
        lost: 1,
        splits: 1,
        changes: 1,
        ..Budget::default()
    };
    Setting {
        name: "a store lost after the freeze",
        ..left_behind(1, 1)
    }
    .after(&UP_TO_MERGE, left)
}

/// R's leader has accepted a change to nodes 0, 1 and 3 before the freeze. Its joint entry stands above `f`
/// and has not committed. [`voters_change`] has the change come at any time.
fn a_joint_entry_above_the_freeze() -> Setting {
    let begins = [
        Step::Request(L, R),
        Step::Commit(L, 2),
        Step::Change(R, 0b1011),
        Step::Install(R, 3),
        Step::Send(L, true),
        Step::Joint(R),
        Step::Commit(R, 2),
    ];
    let left = Budget {
        offices: [0, 0, 2, 0, 0],
        ..Budget::default()
    };
    Setting {
        name: "a joint entry above the freeze",
        ..voters_change(true)
    }
    .after(&begins, left)
}

/// As [`split_after_it`], from `Merge` on, and one node may go down for good.
///
/// N alone moves here. If L moves too, off node 2 before node 2 has applied the split, then N has a
/// placeholder there, and with one node dead no leader. That is the case that SHARD.md §5 names for every
/// split of a range that moves, and no rule of a merge keeps it away.
fn a_node_dies_after_it() -> Setting {
    let left = Budget {
        slow: 1,
        splits: 1,
        changes: 1,
        dead: 1,
        ..Budget::default()
    };
    Setting {
        name: "a split after the merge, and a node that dies",
        dead: 0b001,
        ..split_after_it()
    }
    .after(&UP_TO_MERGE, left)
}

/// Whether this tier has a thousand seeds or more. The nightly has, in both of its tiers, and builds its
/// tests optimized.
fn at_night() -> bool {
    std::env::var("ANANKE_SEEDS")
        .is_ok_and(|seeds| seeds.parse().is_ok_and(|seeds: u64| seeds >= 1_000))
}

/// The rules leave no harm in any order. `all` is how many states there are, and how many of them are
/// rests: a model that leaves a step out, or takes two states for one, comes to other numbers.
fn holds(setting: Setting, rules: Rules, all: (usize, usize)) {
    let name = format!("{} ({})", setting.name, setting.start.left);
    let run = Model { rules, setting }.run(None);
    println!("{name}: {} states, {} rests", run.states, run.rests);
    assert!(run.found.is_none(), "{name}: {:?}", run.found);
    assert_eq!((run.states, run.rests), all, "{name}: states and rests");
}

/// The same, where only a tier that builds optimized has the time.
fn holds_at_night(setting: Setting, rules: Rules, all: (usize, usize)) {
    if at_night() {
        holds(setting, rules, all);
    }
}

/// As [`shows`], where only a tier that builds optimized has the time.
fn shows_at_night(setting: Setting, rule: Rule, harm: Harm) {
    if at_night() {
        shows(setting, rule, harm);
    }
}

/// Under `rules`, which leave out what `without` names, there is an order that ends in `harm`.
fn finds(without: &str, setting: Setting, rules: Rules, harm: Harm) -> Vec<Step> {
    let name = format!("{} ({})", setting.name, setting.start.left);
    let run = Model { rules, setting }.run(Some(harm));
    println!(
        "without {without}: {name}, {harm:?}: {} states, {:?}",
        run.states, run.found
    );
    let found = run.found.unwrap_or_else(|| panic!("{name}: no {harm:?}"));
    found.1
}

/// Without `rule` there is an order that ends in `harm`: one of the shortest.
fn shows(setting: Setting, rule: Rule, harm: Harm) -> Vec<Step> {
    finds(&format!("{rule:?}"), setting, Rules::without(rule), harm)
}

#[test]
fn one_merge_l_loses_its_leader() {
    holds(one_merge([1, 0, 1, 0, 0]), Rules::ALL, (3_878, 142));
}

#[test]
fn one_merge_l_loses_its_leader_without_the_gate() {
    holds(
        one_merge([1, 0, 1, 0, 0]),
        Rules::without(Rule::Gate),
        (7_969, 270),
    );
}

#[test]
fn one_merge_r_loses_its_leader() {
    holds(one_merge([0, 1, 1, 0, 0]), Rules::ALL, (4_475, 138));
}

#[test]
fn one_merge_r_loses_its_leader_without_the_gate() {
    holds(
        one_merge([0, 1, 1, 0, 0]),
        Rules::without(Rule::Gate),
        (4_754, 150),
    );
}

#[test]
fn one_merge_both_lose_their_leaders() {
    holds(one_merge([1, 1, 0, 0, 0]), Rules::ALL, (4_747, 610));
}

#[test]
fn one_merge_both_lose_their_leaders_without_the_gate() {
    holds(
        one_merge([1, 1, 0, 0, 0]),
        Rules::without(Rule::Gate),
        (8_709, 1_017),
    );
}

#[test]
fn one_merge_and_a_copy() {
    holds(one_merge([1, 0, 0, 1, 0]), Rules::ALL, (4_205, 551));
    holds(
        one_merge([1, 0, 0, 1, 0]),
        Rules::without(Rule::Gate),
        (11_002, 1_345),
    );
}

#[test]
fn one_merge_and_a_split() {
    holds(one_merge([1, 0, 0, 0, 1]), Rules::ALL, (7_154, 357));
    holds(
        one_merge([1, 0, 0, 0, 1]),
        Rules::without(Rule::Gate),
        (11_530, 604),
    );
}

#[test]
fn one_merge_copies_and_a_split() {
    holds_at_night(one_merge([1, 0, 0, 1, 1]), Rules::ALL, (76_691, 2_873));
}

#[test]
fn one_merge_copies_and_a_split_without_the_gate() {
    holds_at_night(
        one_merge([1, 0, 0, 1, 1]),
        Rules::without(Rule::Gate),
        (149_228, 6_370),
    );
}

#[test]
fn a_change_of_voters_is_right() {
    holds(voters_change(false), Rules::ALL, (1_812, 70));
}

#[test]
fn a_change_of_voters_with_forks_is_right() {
    holds_at_night(voters_change(true), Rules::ALL, (152_485, 4_124));
}

#[test]
fn a_node_left_behind_is_right() {
    holds_at_night(left_behind(0, 1), Rules::ALL, (160_743, 234));
}

#[test]
fn a_node_left_behind_that_lost_its_store_is_right() {
    holds_at_night(left_behind(1, 1), Rules::ALL, (230_893, 471));
}

#[test]
fn three_ranges_is_right() {
    holds_at_night(records(), Rules::ALL, (407_084, 7_875));
}

#[test]
fn a_split_after_the_merge_is_right() {
    holds(split_after_it(), Rules::ALL, (1_294, 28));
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

/// The harms that no other run asks for. Each harm has to be found once, or nobody sees that the model has
/// stopped to look for it.
#[test]
fn each_other_harm_is_found_once() {
    let near = one_merge([1, 0, 0, 0, 0]);
    shows(near, Rule::UnfreezeOnRecord, Harm::UnfrozenBeforeAbort);
    shows(near, Rule::Resume, Harm::MergingForGood);
    shows(near, Rule::HigherGeneration, Harm::WrongInMeta);
    let near = voters_change(false);
    shows(near, Rule::FreezeFirst, Harm::GenerationCaughtUp);
}

/// A rest finds a replica on a node that its range has left, whether the range lives or has ended.
#[test]
fn a_replica_that_is_left_over_is_found() {
    let harm = 1 << Harm::LeftOver as u8;
    let world = World::new(&TWO, Budget::default());
    let mut whole = world;
    whole.at_rest();
    assert_eq!(whole.harms, 0);
    let mut outside = world;
    outside.replicas[3][L] = outside.replicas[0][L];
    outside.at_rest();
    assert_eq!(outside.harms, harm);
    let mut ended = world;
    ended.groups[R].ended = true;
    ended.at_rest();
    assert_eq!(ended.harms, harm);
}

/// State 0 leads to the round of 1 and 2, and to the rest 3. The pairs say where a step leads and where it
/// begins.
#[test]
fn a_round_without_an_end_is_found() {
    let model = Model {
        rules: Rules::ALL,
        setting: one_merge([0; 5]),
    };
    let mut onward = vec![(1, 0), (3, 0), (2, 1), (1, 2)];
    assert_eq!(model.never_rests(4, &[3], &mut onward), Some(1));
    onward.push((3, 2));
    assert_eq!(model.never_rests(4, &[3], &mut onward), None);
}

#[test]
#[should_panic(expected = "progress goes round from a state")]
fn a_run_looks_for_rounds() {
    let setting = Setting {
        restless: true,
        ..one_merge([0; 5])
    };
    holds(setting, Rules::ALL, (0, 0));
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

/// The first three conditions of the second proof, without the fourth. One such node and one failure
/// more leave L with no leader for good.
#[test]
fn a_collector_takes_the_r_that_its_own_l_still_needs() {
    let rule = Rule::ProofSparesNeeded;
    shows(split_after_it(), rule, Harm::NeedlessStall);
    shows(a_node_dies_after_it(), rule, Harm::NoLeader);
}

#[test]
fn a_node_that_dies_after_the_merge_is_right() {
    holds(a_node_dies_after_it(), Rules::ALL, (34_818, 322));
}

/// D-225 asks whether a merge brings D-214's case back, a split that finds its right half on the node. L's
/// entry `m` widens its claim, and the right half can be there first, if R is not. The node's own check at
/// `m` is what stops L there.
#[test]
fn a_node_that_lost_its_store_takes_no_merge_without_r() {
    holds(both_come_back_from_below(1, 1), Rules::ALL, (8_627, 93));
    holds_at_night(both_come_back_from_below(1, 2), Rules::ALL, (10_701, 121));
    let rule = Rule::EveryRightApplied;
    shows(both_come_back_from_below(1, 1), rule, Harm::TwoOnOneNode);
    shows(both_come_back_from_below(1, 1), rule, Harm::SplitFindsHalf);
}

#[test]
fn an_r_from_below_the_freeze_ends_with_the_snapshot_of_l() {
    holds(both_come_back_from_below(0, 2), Rules::ALL, (84, 7));
}

/// A leader of L began to bring node 3 in and lost office. Node 3 has an L from before the merge, and no
/// R. After the merge L moves onto it.
#[test]
fn a_replica_from_before_the_merge_joins_after_it() {
    let rule = Rule::JoinsPastMerge;
    shows(joins_again(0), rule, Harm::NeedlessStall);
    shows(joins_again(1), rule, Harm::NoLeader);
    holds(joins_again(1), Rules::ALL, (314, 25));
}

/// The same with a node that was a voter of L once and left before the merge.
#[test]
fn a_replica_that_left_before_the_merge_joins_after_it() {
    let rule = Rule::JoinsPastMerge;
    let one = one_that_left_joins_again;
    shows(one(0), rule, Harm::NeedlessStall);
    shows(one(1), rule, Harm::NoLeader);
    holds(one(1), Rules::ALL, (18_550, 386));
}

/// Without the rule on takes the new voter stalls while it catches up, and needs a second snapshot.
#[test]
fn a_move_of_l_after_the_merge_is_right() {
    holds(l_moves_after_the_merge(), Rules::ALL, (16, 2));
    holds(
        l_moves_after_the_merge(),
        Rules::without(Rule::FreshTake),
        (34, 3),
    );
}

#[test]
fn an_abort_record_names_l() {
    let none = [0; RANGES];
    let setting = an_heir_with_a_record_of_its_own(none);
    shows(setting, Rule::RecordNamesLeft, Harm::TwoOwners);
    holds(setting, Rules::ALL, (4_068, 6));
    let more = an_heir_with_a_record_of_its_own([0, 0, 1, 0, 0]);
    holds_at_night(more, Rules::ALL, (22_832, 24));
}

#[test]
fn the_leader_of_r_asks_by_its_own_start_key_too() {
    let none = [0; RANGES];
    for splits in [&[(L, 4)], &[(L, 3)]] {
        let setting = a_majority_of_r_is_left(splits, none);
        shows(setting, Rule::AskByOwnStart, Harm::LeftOver);
    }
    let any = &[(L, 3), (L, 4), (L, 5)];
    holds(a_majority_of_r_is_left(any, none), Rules::ALL, (1_314, 10));
    let more = a_majority_of_r_is_left(any, [0, 1, 1, 1, 0]);
    holds_at_night(more, Rules::ALL, (282_508, 784));
}

#[test]
fn an_l_that_the_same_snapshot_ends_needs_no_r() {
    let none = an_heir_moves_onto_the_node([0; RANGES]);
    shows(none, Rule::NeedyEndsToo, Harm::MoveNeverEnds);
    holds(none, Rules::ALL, (816, 12));
    let more = an_heir_moves_onto_the_node([1, 1, 0, 0, 0]);
    holds_at_night(more, Rules::ALL, (184_279, 1_651));
}

#[test]
fn the_record_of_l_goes_with_its_start_key() {
    holds(the_record_moves(0, 1), Rules::ALL, (7_953, 136));
    holds(the_record_moves(1, 0), Rules::ALL, (2_307, 62));
    holds_at_night(the_record_moves(1, 1), Rules::ALL, (81_657, 368));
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
    let rule = Rule::ConfirmedRead;
    let near = a_joint_entry_above_the_freeze();
    shows(near, rule, Harm::GenerationNotAbove);
    holds(near, Rules::ALL, (15_635, 595));
    shows_at_night(voters_change(true), rule, Harm::GenerationNotAbove);
}

/// A node leads R without the joint entry, sees the freeze and no change in flight, and loses the office.
/// It leads R again and has the entry now. The read is linearizable and shows R as it was named, since the
/// change has not ended. (The model gives the entry back with the office. A real log needs one more
/// leader in between.)
#[test]
fn a_question_ends_with_the_office_of_rs_leader() {
    let rule = Rule::LooksInOneTerm;
    let way = shows(
        a_joint_entry_above_the_freeze(),
        rule,
        Harm::DifferentVoters,
    );
    // The looks are in the memory of one node, so no other can go on with them. Node 1 leads R at first.
    let another = |step: &Step| matches!(step, Step::Elect(R, node, ..) if *node != 1);
    assert!(!way.iter().any(another), "{way:?}");
}

#[test]
fn an_abort_record_follows_the_start_key_of_l() {
    let setting = the_record_moves(0, 1);
    shows(setting, Rule::RecordFollowsMerge, Harm::FrozenForGood);
    shows(setting, Rule::RecordFollowsSplit, Harm::FrozenForGood);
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
    let rule = Rule::NeedyHasData;
    let near = a_store_lost_after_the_freeze();
    shows(near, rule, Harm::NeverInstalled);
    shows_at_night(left_behind(1, 1), rule, Harm::NeverInstalled);
}

/// The second of D-208's three conditions is what holds where the fourth is missing. With the fourth it is
/// a second line.
#[test]
fn a_collectors_proof_leaves_its_node_out() {
    let one = Rules::without(Rule::ProofLeavesNodeOut);
    holds(one_merge([0, 0, 1, 0, 0]), one, (275, 12));
    holds(split_after_it(), one, (1_294, 28));
    holds(a_node_dies_after_it(), one, (34_818, 322));
    holds(both_come_back_from_below(1, 1), one, (8_714, 93));
    let three = Rules::without(Rule::ProofSparesNeeded);
    holds(one_merge([0, 0, 1, 0, 0]), three, (275, 12));
    let two = three.and_without(Rule::ProofLeavesNodeOut);
    let both = "both conditions";
    finds(both, one_merge([0, 0, 1, 0, 0]), two, Harm::NeedlessStall);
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

//! Check 8's clause on a node that is no voter of a range at the range's split (D-228), on traces
//! written by hand. Range 2 is `[a, z)` on nodes 1, 2 and 3. Its split at index 9 leaves it
//! `[a, m)` and makes range 6 `[m, z)`.

use super::*;

/// Server 1 appends a configuration entry of range 2, joint where `incoming` names somebody.
pub(super) fn appended(
    index: u64,
    hash: u64,
    voters: &[u64],
    incoming: &[u64],
) -> [TraceRecord; 2] {
    let (server, range) = (1, 2);
    [
        TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term: 2,
            hash,
        },
        TraceEvent::RaftConfig {
            server,
            range,
            index,
            old: voters.to_vec(),
            new: incoming.to_vec(),
            joint: !incoming.is_empty(),
            learners: vec![],
        },
    ]
    .map(|event| record(server, event))
}

/// Server 1 traces its apply of range 2's entry at `index`.
fn entry(index: u64, hash: u64) -> TraceRecord {
    let apply = TraceEvent::RaftApply {
        server: 1,
        range: 2,
        index,
        entry_term: 2,
        hash,
        key: None,
        effect: ApplyEffect::Took,
    };
    record(1, apply)
}

/// A committed configuration entry whose apply server 1 has traced.
fn committed(index: u64, hash: u64, voters: &[u64], incoming: &[u64]) -> Vec<TraceRecord> {
    let mut records = appended(index, hash, voters, incoming).to_vec();
    records.push(entry(index, hash));
    records
}

/// The clause on `records` as they stand.
fn says(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).verdict_of(Fold::NonVoterSplit)
}

/// The clause on `records` as a whole run.
fn ends(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).ended_of(Fold::NonVoterSplit)
}

/// `verdict` names `node`'s right half, where range 2's voters were `voters`.
#[track_caller]
fn names(verdict: Result<(), String>, node: u64, voters: &str) {
    let why = verdict.expect_err("the clause passed");
    let words = format!(
        "one owner per key: node {node} made right half 6 at range 2's split at index 9, where \
         the voters of range 2 were {voters} (SHARD.md §5"
    );
    assert!(why.starts_with(&words), "{why}");
}

/// `records`, and then `node`'s apply of the split with a right half made there.
fn made_on(records: &[TraceRecord], node: u64) -> Vec<TraceRecord> {
    [records, &a_split_on(node, true)].concat()
}

#[test]
fn a_right_half_on_a_node_that_is_no_voter_is_caught_where_it_is_made() {
    let voters = made_on(&three_voters(), 1);
    assert_eq!(says(&voters), Ok(()));
    let learner = [&voters[..], &a_split_on(4, false)].concat();
    assert_eq!(ends(&learner), Ok(()));
    let broken = made_on(&voters, 4);
    // The creation is the third of the split's four records.
    assert_eq!(says(&broken[..broken.len() - 2]), Ok(()));
    names(says(&broken[..broken.len() - 1]), 4, "[1, 2, 3]");
    // It stops the run: no other check has anything to say of it.
    let run = made_on(&before_a_split(), 1);
    assert_eq!(folded(&run).verdict(), Ok(()));
    names(folded(&made_on(&run, 4)).verdict(), 4, "[1, 2, 3]");
}

#[test]
fn the_voters_of_both_halves_of_a_joint_configuration_are_voters() {
    let records = [three_voters(), committed(8, 17, &[1, 2, 3], &[1, 2, 4])].concat();
    assert_eq!(ends(&made_on(&records, 3)), Ok(()));
    assert_eq!(ends(&made_on(&records, 4)), Ok(()));
    names(
        says(&made_on(&records, 5)),
        5,
        "[1, 2, 3] joint with [1, 2, 4]",
    );
}

#[test]
fn a_later_configuration_and_what_the_creation_claims_count_for_nothing() {
    let moved = [
        three_voters(),
        committed(10, 18, &[1, 2, 3], &[1, 2, 4]),
        committed(11, 19, &[1, 2, 4], &[]),
    ]
    .concat();
    names(says(&made_on(&moved, 4)), 4, "[1, 2, 3]");
    assert_eq!(ends(&made_on(&moved, 3)), Ok(()));
    let claims = |node: u64, claimed: &[u64]| {
        let mut records = made_on(&three_voters(), node);
        for record in &mut records {
            if let TraceEvent::RangeCreated {
                range: 6, voters, ..
            } = &mut record.event
            {
                *voters = claimed.to_vec();
            }
        }
        says(&records)
    };
    names(claims(4, &[1, 2, 4]), 4, "[1, 2, 3]");
    assert_eq!(claims(3, &[1, 2, 4]), Ok(()));
}

#[test]
fn a_configuration_that_was_never_committed_counts_for_nothing() {
    let proposed = [&three_voters()[..], &appended(8, 17, &[1, 2, 4], &[])].concat();
    let other = [&proposed[..], &committed(8, 18, &[1, 3, 4], &[])].concat();
    assert_eq!(ends(&made_on(&other, 4)), Ok(()));
    names(says(&made_on(&other, 2)), 2, "[1, 3, 4]");
    // The entry that the range committed there is no configuration.
    let none = [&proposed[..], &[entry(8, 20)]].concat();
    assert_eq!(ends(&made_on(&none, 3)), Ok(()));
    names(says(&made_on(&none, 4)), 4, "[1, 2, 3]");
}

/// The move from node 3 to node 4 ends at index 8. A node applies that entry, crashes before it
/// traces the apply, and goes on to the split after its start. Nobody else has traced it yet.
#[test]
fn a_right_half_waits_for_a_configuration_that_nobody_has_traced() {
    let records = [
        &three_voters()[..],
        &committed(7, 17, &[1, 2, 3], &[1, 2, 4]),
        &appended(8, 18, &[1, 2, 4], &[]),
    ]
    .concat();
    let waited = |records: &[TraceRecord]| folded(records).waited()[4];
    assert_eq!(waited(&made_on(&records, 1)), (Fold::NonVoterSplit, 1));
    for (node, is_voter) in [(4, true), (3, false)] {
        let mut records = made_on(&records, node);
        assert_eq!((says(&records), waited(&records).1), (Ok(()), 1));
        records.push(entry(8, 18));
        if is_voter {
            assert_eq!(ends(&records), Ok(()));
        } else {
            names(says(&records), node, "[1, 2, 4]");
        }
    }
}

/// The move's two entries, both untraced when nodes 4 and 5 make the right half. The run ends
/// before either is traced, and then after the first one is.
#[test]
fn a_right_half_that_still_waits_is_judged_by_what_is_traced_where_the_run_ends() {
    let records = [
        &three_voters()[..],
        &appended(7, 17, &[1, 2, 3], &[1, 2, 4]),
        &appended(8, 18, &[1, 2, 4], &[]),
    ]
    .concat();
    let mut wrong = made_on(&records, 5);
    assert_eq!(says(&wrong), Ok(()));
    names(ends(&wrong), 5, "[1, 2, 3]");
    assert!(ends(&wrong).unwrap_err().ends_with(UNTRACED));
    wrong.push(entry(7, 17));
    assert_eq!(says(&wrong), Ok(()));
    names(ends(&wrong), 5, "[1, 2, 3] joint with [1, 2, 4]");
    let mut right = made_on(&records, 4);
    right.push(entry(7, 17));
    assert_eq!(ends(&right), Ok(()));
}

#[test]
fn a_right_half_waits_for_the_creation_of_its_parent() {
    for node in [1, 4] {
        let mut records = made_on(&[], node);
        assert_eq!(ends(&records), Ok(()));
        records.extend(three_voters());
        if node == 1 {
            assert_eq!(ends(&records), Ok(()));
        } else {
            names(says(&records), node, "[1, 2, 3]");
        }
    }
}

/// Check 18 fails at the split at index 9, which no leader proposed. The history that both checks
/// read goes on: the move after it decides who makes the right half of the next split.
#[test]
fn the_history_goes_on_past_a_violation_of_check_18() {
    let records = [
        made_on(&three_voters(), 1),
        committed(10, 18, &[1, 2, 3], &[1, 2, 4]),
        committed(11, 19, &[1, 2, 4], &[]),
    ]
    .concat();
    assert!(folded(&records).verdict_of(Fold::SplitLineage).is_err());
    let again = |node| split_records(node, 2, 12, 2, b"f", b"a", b"m", 2, 7);
    assert_eq!(ends(&[&records[..], &again(4)].concat()), Ok(()));
    let why = says(&[&records[..], &again(3)].concat()).unwrap_err();
    assert!(why.contains("right half 7 at range 2's split at index 12, where the voters of range 2 were [1, 2, 4]"), "{why}");
}

#[test]
fn a_later_right_half_takes_no_violation_back() {
    names(
        says(&[made_on(&three_voters(), 4), a_split_on(1, true)].concat()),
        4,
        "[1, 2, 3]",
    );
}

#[test]
fn two_that_land_together_are_both_judged() {
    let records = [
        three_voters(),
        committed(7, 17, &[1, 2, 3], &[1, 2, 4]),
        appended(8, 18, &[1, 2, 4], &[]).to_vec(),
    ]
    .concat();
    for (first, second) in [(4, 3), (3, 4)] {
        let made = [
            made_on(&records, first),
            a_split_on(second, true),
            vec![entry(8, 18)],
        ]
        .concat();
        names(says(&made), 3, "[1, 2, 4]");
    }
}

#[test]
fn two_that_wait_at_the_end_are_both_judged() {
    let records = [three_voters(), appended(8, 18, &[1, 2, 4], &[]).to_vec()].concat();
    for (first, second) in [(3, 5), (5, 3)] {
        names(
            ends(&[made_on(&records, first), a_split_on(second, true)].concat()),
            5,
            "[1, 2, 3]",
        );
    }
}

/// Node 1 splits range 2 at 9, compacts its whole log there and starts again: the start states the
/// configuration in force at its floor, and the split's old append is not its entry.
#[test]
fn a_restart_on_a_compacted_log_pairs_no_old_append() {
    let (server, range) = (1, 2);
    let start = [
        TraceEvent::RaftTruncate {
            server,
            range,
            from_index: 10,
        },
        TraceEvent::RaftSnapshot {
            server,
            range,
            last_index: 9,
            last_term: 2,
            taken: true,
        },
        TraceEvent::RaftConfig {
            server,
            range,
            index: 9,
            old: vec![1, 2, 3],
            new: vec![],
            joint: false,
            learners: vec![],
        },
    ]
    .map(|event| record(server, event));
    let append = record(
        server,
        TraceEvent::RaftAppend {
            server,
            range,
            index: 9,
            entry_term: 2,
            hash: 0,
        },
    );
    let records = [
        before_a_split(),
        vec![append],
        a_split_on(1, true),
        start.to_vec(),
        a_split_on(2, true),
    ]
    .concat();
    assert_eq!(folded(&records).verdict_of(Fold::SplitLineage), Ok(()));
}

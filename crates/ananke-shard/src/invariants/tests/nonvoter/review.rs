//! Traces of a review, by hand.

use super::*;

fn conf(
    server: u64,
    range: u64,
    at: (u64, u64, u64),
    old: &[u64],
    new: &[u64],
) -> Vec<TraceRecord> {
    let (index, entry_term, hash) = at;
    vec![
        record(
            server,
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            },
        ),
        record(
            server,
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old: old.to_vec(),
                new: new.to_vec(),
                joint: !new.is_empty(),
                learners: vec![],
            },
        ),
    ]
}

fn applied(server: u64, range: u64, at: (u64, u64, u64)) -> Vec<TraceRecord> {
    let (index, entry_term, hash) = at;
    vec![record(
        server,
        TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term,
            hash,
            key: None,
            effect: ApplyEffect::Took,
        },
    )]
}

fn at12(node: u64) -> Vec<TraceRecord> {
    split_records(node, 2, 12, 2, b"f", b"a", b"m", 2, 7)
}

fn waited(records: &[TraceRecord]) -> usize {
    folded(records).waited()[4].1
}

#[test]
fn a_node_that_leaves_and_comes_back() {
    let left = [
        three_voters(),
        committed(7, 17, &[1, 2, 3], &[1, 2, 4]),
        committed(8, 18, &[1, 2, 4], &[]),
    ]
    .concat();
    let split = [left, a_split_on(4, true), a_split_on(1, true)].concat();
    assert_eq!(ends(&split), Ok(()));
    let back = [
        split,
        committed(10, 20, &[1, 2, 4], &[1, 2, 3]),
        committed(11, 21, &[1, 2, 3], &[]),
    ]
    .concat();
    assert_eq!(
        ends(&[back.clone(), a_split_on(3, false), at12(3)].concat()),
        Ok(())
    );
    names(says(&made_on(&back, 3)), 3, "[1, 2, 4]");
    let why = says(&[back, at12(4)].concat()).unwrap_err();
    assert!(why.contains("node 4 made right half 7"), "{why}");
}

#[test]
fn a_cut_off_leaders_late_append() {
    let put = (8, 3, 30);
    let records = [
        three_voters(),
        applied(2, 2, put),
        applied(3, 2, put),
        conf(1, 2, (8, 2, 17), &[1, 2, 4], &[]),
    ]
    .concat();
    let right = made_on(&records, 3);
    assert_eq!((ends(&right), waited(&right)), (Ok(()), 1));
    let wrong = made_on(&records, 4);
    assert_eq!(says(&wrong), Ok(()));
    names(ends(&wrong), 4, "[1, 2, 3]");
    names(says(&[wrong, applied(1, 2, put)].concat()), 4, "[1, 2, 3]");
}

#[test]
fn an_overwritten_entry_does_not_end_the_wait() {
    let records = [
        three_voters(),
        committed(7, 17, &[1, 2, 3], &[1, 2, 4]),
        appended(8, 18, &[1, 2, 4], &[]).to_vec(),
        appended(9, 19, &[1, 2, 5], &[]).to_vec(),
        vec![entry(9, 40)],
    ]
    .concat();
    for node in [3, 4] {
        let made = [records.clone(), at12(node)].concat();
        assert_eq!((says(&made), waited(&made)), (Ok(()), 1));
        assert_eq!(
            says(&[made, vec![entry(8, 18)]].concat()).is_ok(),
            node == 4
        );
    }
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

#[test]
fn a_later_right_half_takes_no_violation_back() {
    names(
        says(&[made_on(&three_voters(), 4), a_split_on(1, true)].concat()),
        4,
        "[1, 2, 3]",
    );
}

#[test]
fn a_right_half_that_splits_has_its_own_history() {
    let (joint, last) = ((10, 2, 50), (11, 2, 51));
    let moved = [
        made_on(&three_voters(), 1),
        conf(1, 6, joint, &[1, 2, 3], &[1, 2, 4]),
        applied(1, 6, joint),
        conf(1, 6, last, &[1, 2, 4], &[]),
        applied(1, 6, last),
    ]
    .concat();
    let again = |node| split_records(node, 6, 12, 2, b"t", b"m", b"z", 2, 8);
    assert_eq!(ends(&[moved.clone(), again(4)].concat()), Ok(()));
    let why = says(&[moved, again(3)].concat()).unwrap_err();
    assert!(why.contains("voters of range 6 were [1, 2, 4]"), "{why}");
}

/// What passes, though it is wrong.
#[test]
fn holes() {
    let open = [
        three_voters(),
        appended(5, 15, &[1, 2, 3], &[1, 2, 4]).to_vec(),
        appended(6, 16, &[1, 2, 4], &[]).to_vec(),
        appended(7, 17, &[1, 2, 4], &[1, 2, 5]).to_vec(),
        appended(8, 18, &[1, 2, 5], &[]).to_vec(),
    ]
    .concat();
    let made = made_on(&open, 4);
    // What D-224's rule keeps from here, and the end no longer says.
    names(ends(&made), 4, "[1, 2, 3]");
    assert_eq!(
        ends(&[made, vec![entry(5, 15), entry(6, 16)]].concat()),
        Ok(())
    );
    // A crash cuts the learner's creation from the trace, and its next start states range 6.
    let cut = [made_on(&three_voters(), 1), vec![restated(4, &[2, 6])]].concat();
    println!(
        "a creation that a crash cut: {:?}",
        folded(&cut).ends().map(|(fold, end)| (fold, end.is_ok()))
    );
    assert_eq!(ends(&cut), Ok(()));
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

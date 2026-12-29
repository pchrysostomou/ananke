//! The cap on moves, on traces written by hand. Node 1 is in office and may have one move at once,
//! so a second one is a violation as long as the first counts.
// D-265

use std::time::Duration;

use ananke_env::NodeId;

use super::*;

const FIRST: u64 = 5;
const SECOND: u64 = 6;

fn at(node: u64, event: TraceEvent) -> TraceRecord {
    let now = Instant::ZERO + Duration::from_millis(1);
    TraceRecord {
        at: now,
        decided: now,
        node: Some(NodeId::new(u32::try_from(node).expect("small"))),
        event,
    }
}

fn office(began: bool) -> TraceRecord {
    at(1, TraceEvent::RebalancerOffice { term: 3, began })
}

/// A move of `range` from node 1 to node 4, by the rebalancer on node 1.
fn says(range: u64, phase: RebalancePhase) -> TraceRecord {
    let (from, to) = (1, 4);
    at(
        1,
        TraceEvent::RebalanceMove {
            range,
            from,
            to,
            phase,
        },
    )
}

fn accepted(leader: u64, term: u64) -> TraceRecord {
    let (range, voters, applied) = (FIRST, vec![2, 3, 4], 9);
    at(
        leader,
        TraceEvent::RaftChangeAccepted {
            range,
            voters,
            applied,
            term,
        },
    )
}

fn config(server: u64, joint: bool) -> TraceRecord {
    let (old, new) = if joint {
        (vec![1, 2, 3], vec![2, 3, 4])
    } else {
        (vec![2, 3, 4], vec![])
    };
    let (range, index, learners) = (FIRST, 10, vec![]);
    at(
        server,
        TraceEvent::RaftConfig {
            server,
            range,
            index,
            old,
            new,
            joint,
            learners,
        },
    )
}

fn leads(server: u64, term: u64) -> TraceRecord {
    let (range, last_index) = (FIRST, 10);
    at(
        server,
        TraceEvent::RaftLeader {
            server,
            range,
            term,
            last_index,
        },
    )
}

fn steps_down(server: u64) -> TraceRecord {
    let (range, term, role) = (FIRST, 8, "follower");
    at(
        server,
        TraceEvent::RaftTerm {
            server,
            range,
            term,
            role,
            received: None,
        },
    )
}

fn given_up(leader: u64, term: u64) -> TraceRecord {
    let (range, voters, silent) = (FIRST, vec![2, 3, 4], 4);
    at(
        leader,
        TraceEvent::RaftChangeGivenUp {
            range,
            voters,
            silent,
            term,
        },
    )
}

/// Whether the second move may begin after the first one and `between`.
fn free_after(between: Vec<TraceRecord>) -> bool {
    let mut cap = Cap::new(1);
    cap.extend(&[office(true), says(FIRST, RebalancePhase::Began)]);
    cap.extend(&between);
    assert_eq!(cap.verdict(), Ok(()), "one move is no violation");
    cap.push(&says(SECOND, RebalancePhase::Began));
    assert_eq!(cap.most(), if cap.verdict().is_ok() { 1 } else { 2 });
    cap.verdict().is_ok()
}

#[test]
fn a_move_that_no_leader_has_taken_counts_until_the_rebalancer_says_how_it_ended() {
    assert!(!free_after(vec![]));
    assert!(free_after(vec![says(FIRST, RebalancePhase::Abandoned)]));
    assert!(free_after(vec![says(FIRST, RebalancePhase::Done)]));
}

#[test]
fn an_abandoned_move_counts_while_its_change_is_under_way() {
    let abandoned = || vec![accepted(2, 7), says(FIRST, RebalancePhase::Abandoned)];
    let and = |more: Vec<TraceRecord>| free_after([abandoned(), more].concat());
    assert!(!and(vec![]));
    assert!(
        !and(vec![config(2, true)]),
        "the joint entry is not the last"
    );
    assert!(and(vec![config(2, true), config(3, false)]));
    assert!(and(vec![given_up(2, 7)]));
    assert!(
        !and(vec![given_up(3, 7)]),
        "that node does not lead the change"
    );
    assert!(!and(vec![given_up(2, 6)]), "that was an earlier term");
}

#[test]
fn a_change_ends_with_its_leader_unless_the_joint_entry_is_in_a_log() {
    let crash = || {
        at(
            2,
            TraceEvent::NodeCrashed {
                node: NodeId::new(2),
            },
        )
    };
    assert!(free_after(vec![accepted(2, 7), crash()]));
    assert!(free_after(vec![accepted(2, 7), steps_down(2)]));
    assert!(!free_after(vec![accepted(2, 7), steps_down(3)]));
    let logged = || vec![accepted(2, 7), config(2, true)];
    let and = |more: Vec<TraceRecord>| free_after([logged(), more].concat());
    assert!(!and(vec![crash()]));
    assert!(!and(vec![crash(), config(3, true), leads(3, 8)]));
    assert!(!and(vec![
        crash(),
        config(3, true),
        leads(3, 8),
        accepted(3, 8)
    ]));
    assert!(
        and(vec![crash(), leads(3, 8)]),
        "node 3 never had the joint entry"
    );
}

#[test]
fn a_lost_change_counts_again_when_the_next_leader_takes_it() {
    let lost = || vec![accepted(2, 7), steps_down(2)];
    assert!(!free_after(
        [lost(), vec![leads(3, 8), accepted(3, 8)]].concat()
    ));
    let ended = vec![says(FIRST, RebalancePhase::Abandoned), accepted(3, 8)];
    assert!(free_after([lost(), ended].concat()), "nobody waits for it");
}

#[test]
fn nothing_counts_for_a_move_after_its_last_configuration() {
    let done = vec![accepted(2, 7), config(2, true), config(2, false)];
    assert!(free_after(
        [done, vec![accepted(2, 7), accepted(3, 8)]].concat()
    ));
}

#[test]
fn only_an_office_is_judged_and_its_moves_end_with_it() {
    assert!(free_after(vec![office(false), office(true)]));
    let mut cap = Cap::new(0);
    cap.push(&says(FIRST, RebalancePhase::Began));
    assert_eq!(
        (cap.most(), cap.verdict()),
        (0, Ok(())),
        "an operator's move"
    );
}

fn crash(node: u64) -> TraceRecord {
    let node_id = NodeId::new(u32::try_from(node).expect("small"));
    at(node, TraceEvent::NodeCrashed { node: node_id })
}

fn takes_office(node: u64) -> TraceRecord {
    let (term, began) = (10 + node, true);
    at(node, TraceEvent::RebalancerOffice { term, began })
}

/// `node` takes office a second time, in a later term.
fn takes_office_again(node: u64) -> TraceRecord {
    let (term, began) = (20 + node, true);
    at(node, TraceEvent::RebalancerOffice { term, began })
}

/// `records`, at a time when an office of this file is so old that it may have waited in vain for a range's
/// leader.
fn later<const N: usize>(mut records: [TraceRecord; N]) -> [TraceRecord; N] {
    for record in &mut records {
        record.at += MOVE_BOUND;
    }
    records
}

/// What `node` has a leader do: a move of `range`, which the leader takes.
fn has_moved(node: u64, range: u64) -> [TraceRecord; 2] {
    let mut records = [says(range, RebalancePhase::Began), accepted(5, 7)];
    records[0].node = Some(NodeId::new(u32::try_from(node).expect("small")));
    if let TraceEvent::RaftChangeAccepted { range: of, .. } = &mut records[1].event {
        *of = range;
    }
    records
}

/// The rebalancers on nodes 1, 2 and 3 are in office one after the other. Each has as many moves
/// taken as `each` says, and its node crashes. None of the changes ends.
fn one_after_the_other(each: [u64; 3]) -> Cap {
    let mut cap = Cap::new(4);
    let mut ranges = 10..;
    for (node, moves) in (1..).zip(each) {
        cap.push(&takes_office(node));
        for range in ranges.by_ref().take(usize::try_from(moves).expect("small")) {
            cap.extend(&later(has_moved(node, range)));
        }
        cap.push(&crash(node));
    }
    cap
}

/// Each office keeps its own cap of four. Beside what a first one left behind a second one may have
/// four of its own, and a third one no ninth.
#[test]
fn the_cluster_may_have_what_two_offices_may_and_no_more() {
    for (right, in_all) in [([4, 0, 0], 4), ([4, 4, 0], 8), ([3, 3, 2], 8)] {
        let cap = one_after_the_other(right);
        assert_eq!(cap.verdict(), Ok(()), "{right:?}");
        assert_eq!(cap.most_in_all(), in_all, "{right:?}");
    }
    for wrong in [[4, 4, 1], [3, 3, 3]] {
        let cap = one_after_the_other(wrong);
        assert!(cap.most() <= 4, "no office has more than it may");
        let said = cap.verdict().expect_err("nine are under way");
        let named = said.contains("the cluster has 9 moves under way") && said.contains("8 are");
        assert!(named, "{wrong:?}: {said}");
    }
    let own = one_after_the_other([5, 0, 0]).verdict();
    let own = own.expect_err("one office has five");
    assert!(own.contains("the rebalancer on node 1"), "{own}");
}

/// How many moves the cluster has under way once a second office has begun one, after `before`, the
/// end of the first office and `between`.
fn in_all_after(before: &[TraceRecord], ends: &TraceRecord, between: &[TraceRecord]) -> usize {
    let mut cap = Cap::new(1);
    cap.extend(&[office(true), says(FIRST, RebalancePhase::Began)]);
    cap.extend(before);
    cap.push(ends);
    cap.extend(between);
    cap.push(&takes_office(2));
    cap.extend(&later(has_moved(2, SECOND)));
    assert_eq!(cap.verdict(), Ok(()), "two offices may have one each");
    cap.most_in_all()
}

#[test]
fn what_an_office_leaves_behind_counts_for_the_cluster_until_its_change_is_over() {
    for ends in [crash(1), office(false)] {
        let after = |between: &[TraceRecord]| in_all_after(&[accepted(2, 7)], &ends, between);
        assert_eq!(after(&[]), 2);
        assert_eq!(after(&[config(2, true)]), 2);
        assert_eq!(after(&[config(2, true), config(2, false)]), 1);
        assert_eq!(after(&[given_up(2, 7)]), 1);
        assert_eq!(after(&[leads(3, 8)]), 1, "it went with its leader");
        let goes_on = [config(3, true), leads(3, 8)];
        assert_eq!(after(&goes_on), 2, "the next leader has its joint entry");
    }
}

/// An office that lasts alone knows what an earlier one left behind, so it begins nothing beside it. One
/// that has waited for as long as a move may take can have a leader that it never heard, and while two
/// offices last neither knows what the other begins.
// D-283
#[test]
fn an_office_alone_counts_what_it_finds_among_its_own() {
    let cap = |between: &[TraceRecord], begins: &[TraceRecord]| {
        let mut cap = Cap::new(1);
        cap.push(&takes_office(1));
        cap.extend(&has_moved(1, FIRST));
        cap.push(&crash(1));
        cap.push(&takes_office(2));
        cap.extend(between);
        cap.extend(begins);
        cap
    };
    let begins = has_moved(2, SECOND);
    let young = cap(&[], &begins);
    assert_eq!(young.most_in_all(), 2, "what two offices may have");
    let said = young
        .verdict()
        .expect_err("it begins a move beside the first one's");
    assert!(said.contains("node 2, alone in office since"), "{said}");
    assert_eq!(cap(&[], &later(begins.clone())).verdict(), Ok(()), "old");
    assert_eq!(
        cap(&[takes_office(3)], &begins).verdict(),
        Ok(()),
        "two in office"
    );
    let over = cap(&[config(5, true), config(5, false)], &begins);
    assert_eq!(over.verdict(), Ok(()), "the first one's change is over");
    // The node that crashed is in office again, long after it was first. That office is young.
    let mut again = Cap::new(1);
    again.push(&takes_office(1));
    again.extend(&has_moved(1, FIRST));
    again.push(&crash(1));
    again.extend(&later([takes_office_again(1)]));
    again.extend(&later(has_moved(1, SECOND)));
    let said = again.verdict().expect_err("node 1 finds its own change");
    assert!(said.contains("node 1, alone in office since"), "{said}");
}

/// A request that no leader has taken is over with an office that ends aloud. After a crash it can
/// still be on its way: it counts once a leader takes it, and not before.
#[test]
fn a_request_that_a_crash_left_on_its_way_counts_once_it_is_taken() {
    assert_eq!(in_all_after(&[], &crash(1), &[]), 1);
    assert_eq!(in_all_after(&[], &crash(1), &[accepted(2, 7)]), 2);
    assert_eq!(in_all_after(&[], &office(false), &[accepted(2, 7)]), 1);
}

/// No office has more moves to one node under way than it may, and what an earlier one left behind comes on
/// top: that is a figure. A move that is over makes room.
// D-283
#[test]
fn an_office_has_no_more_moves_to_one_node_than_it_may() {
    let cap = |records: &[&[TraceRecord]]| {
        let mut cap = Cap::new(4).to_each(1);
        for records in records {
            cap.extend(*records);
        }
        cap
    };
    let (first, second) = (has_moved(1, FIRST), has_moved(1, SECOND));
    let office = [takes_office(1)];
    let both = cap(&[&office, &first, &second]);
    let said = both.verdict().expect_err("two to one node");
    assert!(said.contains("has 2 moves to node"), "{said}");
    assert_eq!((both.most_to_one(), both.most_off_one()), ((2, 2), 2));
    let over = [config(5, true), config(5, false)];
    let one_by_one = cap(&[&office, &first, &over, &second]);
    assert_eq!(
        (one_by_one.verdict(), one_by_one.most_to_one()),
        (Ok(()), (1, 1))
    );
    let on_top = cap(&[
        &office,
        &first,
        &[crash(1), takes_office(2)],
        &has_moved(2, SECOND),
    ]);
    assert_eq!((on_top.verdict(), on_top.most_to_one()), (Ok(()), (1, 2)));
    // An earlier office is another one, also where it was the same node's.
    let same_node = cap(&[&office, &first, &[crash(1), takes_office_again(1)], &second]);
    let most = same_node.most_to_one();
    assert_eq!((same_node.verdict(), most), (Ok(()), (1, 2)));
}

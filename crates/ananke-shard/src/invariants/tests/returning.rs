//! Check 23 on records written by hand (SHARD.md §8, D-211). Each clause has traces that keep it
//! beside traces that break it, and most differ from another in one record.
//!
//! Range 6 is the range throughout, and node 4 the node that leaves it. It held a replica at
//! generation 4 and term 2, was answered at generation 5, and says so in what it keeps
//! ([`left`]).

use ananke_env::{RangeRemovedCause, RemovalKept};

use super::*;

/// The read that node 4's collector asked, and node 1's answer to it.
const READ: u64 = 105;

/// What node 4 keeps: an answer at generation 5, and term 2 with no vote.
const KEPT: RemovalKept = RemovalKept {
    seq: READ,
    excluded_at: 5,
    term: 2,
    vote: None,
};

#[track_caller]
fn check_23(what: &str, records: &[TraceRecord], breaks: Option<&str>) {
    let verdict = folded(records).verdict_of(Fold::ReturnAfterRemoval);
    let expected = breaks.map_or(Ok(()), |words| {
        Err(format!("return after removal: {words}"))
    });
    assert_eq!(verdict, expected, "{what}");
}

/// Node 1's answer to node `asker`'s read `seq` of `range`, at `generation`.
fn answered(asker: u64, range: u64, seq: u64, generation: u64, lease: bool) -> TraceRecord {
    record(
        1,
        TraceEvent::RangeCollectionAnswered {
            server: 1,
            range,
            asker,
            seq,
            index: 9,
            lease,
            applied: 9,
            generation: Some(generation),
            voters: vec![1, 2, 3],
        },
    )
}

/// Node 4 collected its replica of range 6, which was at generation 4, and keeps `kept`.
fn collected(kept: Option<RemovalKept>) -> TraceRecord {
    let mut removal = removed(4, 6);
    let TraceEvent::RangeRemoved { kept: says, .. } = &mut removal.event else {
        unreachable!()
    };
    *says = kept;
    removal
}

/// A merge ended range 6, and node 4 removed its replica.
fn merged() -> TraceRecord {
    let mut removal = collected(None);
    let TraceEvent::RangeRemoved { cause, .. } = &mut removal.event else {
        unreachable!()
    };
    *cause = RangeRemovedCause::Merged;
    removal
}

/// Node 4 states `term` for range 6, in `role`.
fn stood(term: u64, role: &'static str) -> TraceRecord {
    record(
        4,
        TraceEvent::RaftTerm {
            server: 4,
            range: 6,
            term,
            role,
            received: None,
        },
    )
}

/// Node 4 granted `candidate` its vote in range 6's `term`, or its pre-vote.
fn granted(term: u64, candidate: u64, pre: bool) -> TraceRecord {
    record(
        4,
        TraceEvent::RaftVote {
            server: 4,
            range: 6,
            term,
            candidate,
            granted: true,
            pre,
        },
    )
}

/// Node 4 refused `candidate` its vote in range 6's `term`.
fn declined(term: u64, candidate: u64) -> TraceRecord {
    let mut vote = granted(term, candidate, false);
    let TraceEvent::RaftVote { granted: says, .. } = &mut vote.event else {
        unreachable!()
    };
    *says = false;
    vote
}

/// Node 4's replica of range 6 at generation 4, in term 2.
fn held() -> Vec<TraceRecord> {
    vec![
        installed_as_created(4, 6, 9, b"a", b"z", 4),
        recovered(4, 6, 9),
        stood(2, "follower"),
    ]
}

/// Node 4 held range 6 and left it, as [`KEPT`] says.
fn left() -> Vec<TraceRecord> {
    let mut records = held();
    records.extend([answered(4, 6, READ, 5, false), collected(Some(KEPT))]);
    records
}

/// Clause 1, whatever makes the replica: no generation below the highest that node 4 left at. An
/// equal one is let in. A loss of the engine and a later removal at a lower generation change
/// nothing of that, and neither another node's replica nor another range's is asked.
#[test]
fn no_replica_is_made_from_before_its_nodes_removal() {
    let back = |generation| installed_as_created(4, 6, 20, b"a", b"z", generation);
    let below = |generation: u64, cause: &str| {
        format!(
            "node 4 made a replica of range 6 at generation {generation} (cause: {cause}), and it \
             had left the range at generation 5"
        )
    };
    let at = |what: &str, records: &[TraceRecord], breaks: Option<String>| {
        check_23(what, &[&left()[..], records].concat(), breaks.as_deref());
    };
    at("above", &[back(6)], None);
    at("at", &[back(5)], None);
    at("one below", &[back(4)], Some(below(4, "snapshot")));
    let twice = [back(4), back(3)];
    at("the first of two", &twice, Some(below(4, "snapshot")));
    let by = |cause| {
        let mut birth = back(2);
        let TraceEvent::RangeCreated { cause: by, .. } = &mut birth.event else {
            unreachable!()
        };
        *by = cause;
        birth
    };
    at(
        "a split's",
        &[by(RangeCause::Split)],
        Some(below(2, "split")),
    );
    at(
        "a first start's",
        &[by(RangeCause::Bootstrap)],
        Some(below(2, "bootstrap")),
    );

    let start = |ranges: &[u64]| restated_leaving(4, ranges, &[(6, 5)]);
    let lost = [crashed(4), refused(4), start(&[]), back(4)];
    at("the engine lost", &lost, Some(below(4, "snapshot")));
    let restarted = [crashed(4), start(&[]), back(4)];
    at("a restart between", &restarted, Some(below(4, "snapshot")));
    // It comes back at 5, whose voters leave it out, and a later answer takes it off again: at 5,
    // or at 4, which no correct node acts on. The removal at 5 binds after either.
    for excluded_at in [5, 4] {
        let again = |generation| {
            [
                back(5),
                answered(4, 6, READ + 1, excluded_at, false),
                collected(Some(RemovalKept {
                    seq: READ + 1,
                    excluded_at,
                    ..KEPT
                })),
                back(generation),
            ]
        };
        let what = |then| format!("left again at {excluded_at}, {then}");
        at(&what("at"), &again(5), None);
        at(&what("below"), &again(4), Some(below(4, "snapshot")));
    }

    let elsewhere = installed_as_created(3, 6, 20, b"a", b"z", 4);
    at("another node's", &[elsewhere], None);
    let other_range = installed_as_created(4, 7, 20, b"a", b"z", 4);
    at("another range's", &[other_range], None);
}

/// Clause 1 of a range whose removal a crash cut from the trace: the start's own word is what
/// binds node 4 from there.
#[test]
fn a_mark_that_a_start_states_binds_as_a_removal_does() {
    for (generation, breaks) in [(5, false), (4, true)] {
        let mut records = held();
        records.extend([
            crashed(4),
            restated_leaving(4, &[], &[(6, 5)]),
            installed_as_created(4, 6, 20, b"a", b"z", generation),
        ]);
        let words = "node 4 made a replica of range 6 at generation 4 (cause: snapshot), and it \
                     had left the range at generation 5";
        check_23(
            &format!("back at {generation}"),
            &records,
            breaks.then_some(words),
        );
    }
}

/// Clause 2: what node 4 keeps is the generation of an answer to the read that it names, and a
/// round confirmed that answer.
#[test]
fn a_removal_keeps_the_generation_of_an_answer_that_a_round_confirmed() {
    let removing = |what: &str, answers: &[TraceRecord], breaks: Option<&str>| {
        let removal = [collected(Some(KEPT))];
        check_23(what, &[&held()[..], answers, &removal].concat(), breaks);
    };
    let none = "node 4 left range 6 at generation 5, which no leader answered its read 105";
    let by_lease = "node 4 left range 6 at generation 5 on an answer that its leader gave by its \
                    lease";
    let round = |seq, generation| answered(4, 6, seq, generation, false);
    let lease = |seq, generation| answered(4, 6, seq, generation, true);

    removing("confirmed", &[round(READ, 5)], None);
    removing("none", &[], Some(none));
    removing("by the lease", &[lease(READ, 5)], Some(by_lease));
    removing("to another read", &[round(READ + 1, 5)], Some(none));
    removing("at another generation", &[round(READ, 6)], Some(none));
    let to_node_3 = [answered(3, 6, READ, 5, false)];
    removing("to another node", &to_node_3, Some(none));
    let of_range_7 = [answered(4, 7, READ, 5, false)];
    removing("about another range", &of_range_7, Some(none));
    // Two leaders answered one read. A majority confirmed one of the two, and they say the same.
    let two = [lease(READ, 5), round(READ, 5)];
    removing("the first of two by its lease", &two, None);
    let two = [round(READ, 5), lease(READ, 5)];
    removing("the second of two by its lease", &two, None);
    let two = [round(READ, 6), lease(READ, 5)];
    removing("the confirmed one says more", &two, Some(by_lease));

    let mut silent = held();
    silent.extend([round(READ, 5), collected(None)]);
    let nothing = "node 4 collected its replica of range 6 and says nothing of what it keeps";
    check_23("a removal that keeps nothing", &silent, Some(nothing));
    // A range that a merge ended is gone for good, and its node keeps nothing of it.
    let mut ended = held();
    ended.push(merged());
    check_23("a merge", &ended, None);
}

/// Clause 3: every later start of node 4 finds the mark, at the generation of the removal or a
/// later one. A refusal of the store takes no mark with it.
#[test]
fn a_start_finds_every_mark() {
    let starts = |what: &str, departed: &[(u64, u64)], breaks: Option<&str>| {
        let start = restated_leaving(4, &[2], departed);
        let plain = [&left()[..], &[crashed(4), start.clone()]].concat();
        check_23(what, &plain, breaks);
        let refusal = [&left()[..], &[crashed(4), refused(4), start]].concat();
        check_23(&format!("{what}, the engine lost"), &refusal, breaks);
    };
    let none = "node 4 left range 6 at generation 5, and its start finds no mark of it";
    let lower = "node 4 left range 6 at generation 5, and its start finds its mark at generation 4";
    starts("there", &[(6, 5)], None);
    starts("later", &[(6, 7)], None);
    starts("among others", &[(5, 2), (6, 5), (9, 3)], None);
    starts("none", &[], Some(none));
    starts("another range's", &[(7, 5)], Some(none));
    starts("lower", &[(6, 4)], Some(lower));
    // Another node's start says nothing of node 4.
    let elsewhere = [&left()[..], &[restated_leaving(3, &[2], &[])]].concat();
    check_23("another node's start", &elsewhere, None);
}

/// Clause 4: a replica that node 4 had is there at its next start, or the start says that the
/// node left the range, at the replica's generation or a later one. A refusal ends the question,
/// and so does a merge.
#[test]
fn a_replica_is_there_at_the_next_start_or_was_left() {
    let starts = |what: &str, ranges: &[u64], departed: &[(u64, u64)], breaks: Option<&str>| {
        let mut records = held();
        records.extend([crashed(4), restated_leaving(4, ranges, departed)]);
        check_23(what, &records, breaks);
    };
    let lost = "node 4 had a replica of range 6 at generation 4, and its start neither holds it \
                nor says that the node left the range then or since";
    starts("there", &[6], &[], None);
    starts("gone", &[], &[], Some(lost));
    starts("another range there", &[2], &[], Some(lost));
    starts("left later", &[], &[(6, 5)], None);
    starts("left at its generation", &[], &[(6, 4)], None);
    // The mark is of the removal of an earlier replica.
    starts("left before", &[], &[(6, 3)], Some(lost));
    // A mark whose deletion never happened stands beside the replica.
    starts("there, with a mark", &[6], &[(6, 5)], None);

    // The replica moved on to generation 6 before the crash, which the start's mark is below.
    let mut moved_on = held();
    moved_on.extend([
        stated(4, 6, 12, b"a", b"z", 6),
        crashed(4),
        restated_leaving(4, &[], &[(6, 5)]),
    ]);
    let at_6 = lost.replace("generation 4", "generation 6");
    check_23("stated since", &moved_on, Some(&at_6));

    for (of, breaks) in [(4, None), (3, Some(lost))] {
        let refusal = [crashed(of), refused(of), crashed(4), restated(4, &[])];
        check_23(
            &format!("node {of}'s engine lost"),
            &[&held()[..], &refusal].concat(),
            breaks,
        );
    }
    // A start that a crash cut closes nothing. The next one is asked.
    let mut cut = held();
    cut.extend([crashed(4), stated(4, 6, 9, b"a", b"z", 4), crashed(4)]);
    check_23("a start cut", &cut, None);
    cut.push(restated(4, &[]));
    check_23("the next start", &cut, Some(lost));
    // What a start holds is asked of the one after it, also where nothing before says of it.
    let twice = [crashed(4), restated(4, &[6]), crashed(4), restated(4, &[])];
    check_23(
        "lost at the second start",
        &[&held()[..], &twice].concat(),
        Some(lost),
    );
    let at_0 = lost.replace("generation 4", "generation 0");
    check_23("held by a start alone", &twice, Some(&at_0));
    // A merge ended it, and no start holds it again.
    let ended = [merged(), crashed(4), restated(4, &[])];
    check_23("merged", &[&held()[..], &ended].concat(), None);
}

/// Clause 5, at the removal: node 4 keeps the last term that its replica stated and the vote
/// that it gave in it. A candidate gave it to itself. A pre-vote is none.
#[test]
fn a_removal_keeps_the_term_and_the_vote_of_its_replica() {
    let keeps = |what: &str, since: &[TraceRecord], kept: (u64, Option<u64>), breaks: &str| {
        let answer = [answered(4, 6, READ, 5, false)];
        let removal = [collected(Some(RemovalKept {
            term: kept.0,
            vote: kept.1,
            ..KEPT
        }))];
        let records = [&held()[..], since, &answer, &removal].concat();
        check_23(what, &records, (!breaks.is_empty()).then_some(breaks));
    };
    keeps("its term", &[], (2, None), "");
    keeps("a later one", &[], (3, None), "");
    let lower = "node 4 keeps term 1 with no vote of its replica of range 6, which had stated \
                 term 2 with no vote";
    keeps("a lower one", &[], (1, None), lower);
    // A crash can cut the record of a vote, and the store has it all the same.
    keeps("a vote that no record has", &[], (2, Some(3)), "");
    let voted = [granted(2, 3, false)];
    keeps("its vote", &voted, (2, Some(3)), "");
    let without = "node 4 keeps term 2 with no vote of its replica of range 6, which had stated \
                   term 2 with a vote for server 3";
    keeps("not its vote", &voted, (2, None), without);
    // It states its term again when it starts, and not whom it voted for.
    let started = [granted(2, 3, false), recovered(4, 6, 9)];
    keeps("not its vote, a start on", &started, (2, None), without);
    let elsewhere = [granted(2, 3, false), crashed(3), refused(3)];
    keeps("not its vote, 3 lost", &elsewhere, (2, None), without);
    let another = "node 4 keeps term 2 with a vote for server 1 of its replica of range 6, which \
                   had stated term 2 with a vote for server 3";
    keeps("another vote", &voted, (2, Some(1)), another);
    keeps("a pre-vote", &[granted(3, 3, true)], (2, None), "");
    let stood_itself = [stood(3, "candidate")];
    keeps("its own candidacy", &stood_itself, (3, Some(4)), "");
    let forgets = "node 4 keeps term 3 with no vote of its replica of range 6, which had stated \
                   term 3 with a vote for server 4";
    keeps("not its candidacy", &stood_itself, (3, None), forgets);
    // The vote of an earlier term went with that term.
    let moved_on = [granted(2, 3, false), stood(3, "follower")];
    keeps("a vote of an earlier term", &moved_on, (3, None), "");
}

/// Clause 5, after the removal: node 4's next replica of range 6 starts in no lower term than it
/// keeps, and gives no second vote in that term. Only the first term that a replica states is
/// asked, and only votes of the kept term.
#[test]
fn a_replica_goes_on_in_its_nodes_kept_term_with_its_vote() {
    let after = |what: &str, vote: Option<u64>, since: &[TraceRecord], breaks: &str| {
        let kept = RemovalKept {
            term: 5,
            vote,
            ..KEPT
        };
        let mut records = held();
        records.extend([
            answered(4, 6, READ, 5, false),
            collected(Some(kept)),
            installed_as_created(4, 6, 20, b"a", b"z", 5),
        ]);
        records.extend_from_slice(since);
        check_23(what, &records, (!breaks.is_empty()).then_some(breaks));
    };
    let follower = |term| stood(term, "follower");
    let lower = "node 4's new replica of range 6 starts in term 4, and the one it deleted had \
                 stated term 5 with no vote";
    after("the kept term", None, &[follower(5)], "");
    after("a later one", None, &[follower(6)], "");
    after("a lower one", None, &[follower(4)], lower);
    after("a lower one later", None, &[follower(5), follower(4)], "");
    // As its store recovered, which is what an install states first: term 2.
    let recovers = lower.replace("term 4", "term 2");
    after(
        "a lower one recovered",
        None,
        &[recovered(4, 6, 20)],
        &recovers,
    );
    // A crash cut the first statement, and the next start makes it.
    let cut = [
        crashed(4),
        follower(4),
        restated_leaving(4, &[6], &[(6, 5)]),
    ];
    after("a lower one at the next start", None, &cut, lower);
    // A crash cut the removal from the trace. What its replica had stated binds the next one.
    let removal_cut = [
        follower(5),
        crashed(4),
        restated_leaving(4, &[], &[(6, 5)]),
        installed_as_created(4, 6, 20, b"a", b"z", 5),
        follower(4),
    ];
    check_23(
        "a lower one after a removal that a crash cut",
        &[&held()[..], &removal_cut].concat(),
        Some(lower),
    );

    let second = "node 4 voted for server 1 in range 6's term 5, and the replica it deleted had \
                  voted for server 3 in it";
    let voting = |candidate| [follower(5), granted(5, candidate, false)];
    after("the same vote", Some(3), &voting(3), "");
    after("a second vote", Some(3), &voting(1), second);
    after("a first vote", None, &voting(1), "");
    let later = [follower(6), granted(6, 1, false)];
    after("a vote in a later term", Some(3), &later, "");
    let pre = [follower(5), granted(5, 1, true)];
    after("a pre-vote", Some(3), &pre, "");
    let restarted = [
        follower(5),
        crashed(4),
        follower(5),
        restated_leaving(4, &[6], &[(6, 5)]),
        granted(5, 1, false),
    ];
    after("a second vote after a restart", Some(3), &restarted, second);
    let refuses = [follower(5), declined(5, 1)];
    after("a vote that it refused", Some(3), &refuses, "");
    // It leaves again in that term. A vote that either removal keeps binds.
    for (first, then) in [(Some(3), None), (None, Some(3))] {
        let again = [
            follower(5),
            answered(4, 6, READ + 1, 5, false),
            collected(Some(RemovalKept {
                seq: READ + 1,
                term: 5,
                vote: then,
                ..KEPT
            })),
            installed_as_created(4, 6, 21, b"a", b"z", 5),
            follower(5),
            granted(5, 1, false),
        ];
        let what = format!("a second vote, {first:?} kept and then {then:?}");
        after(&what, first, &again, second);
    }
}

/// Clause 5 compares across a removal only. Node 4's new replica stood in term 9 when its engine
/// was lost, and a leader of term 6 feeds it again. It starts at 6, above the kept term 5, and
/// that is right. Below the kept term it is not, because the mark is not in the engine.
///
/// Where the node never left the range, the start itself makes the lost replica again, and the
/// leader's log can fill it. No `RangeCreated` says so. If the node leaves then, it keeps no vote
/// of a term in which the lost replica had voted, since it knows of none. The refusal alone has
/// to end that comparison here: the new replica's first statement, term 0, is left out.
#[test]
fn a_lost_engine_ends_the_comparison_with_the_lost_replica_and_not_with_the_mark() {
    for (term, breaks) in [
        (6, None),
        (
            4,
            Some(
                "node 4's new replica of range 6 starts in term 4, and the one it deleted had \
                 stated term 5 with a vote for server 3",
            ),
        ),
    ] {
        let kept = RemovalKept {
            term: 5,
            vote: Some(3),
            ..KEPT
        };
        let back = || installed_as_created(4, 6, 20, b"a", b"z", 5);
        let mut records = held();
        records.extend([
            answered(4, 6, READ, 5, false),
            collected(Some(kept)),
            back(),
            stood(9, "candidate"),
            crashed(4),
            refused(4),
            restated_leaving(4, &[], &[(6, 5)]),
            back(),
            stood(term, "follower"),
        ]);
        check_23(&format!("fed again in term {term}"), &records, breaks);
    }
    let mut made_by_the_start = held();
    made_by_the_start.extend([
        granted(2, 3, false),
        crashed(4),
        refused(4),
        restated(4, &[]),
        stood(2, "follower"),
        stated(4, 6, 9, b"a", b"z", 4),
        answered(4, 6, READ, 5, false),
        collected(Some(KEPT)),
    ]);
    check_23("made again by the start", &made_by_the_start, None);
}

#[test]
fn each_line_taken_out_alone() {
    use crate::invariants::returning::CUT;
    let tests: [(&str, fn()); 8] = [
        (
            "no_replica_is_made_from_before_its_nodes_removal",
            no_replica_is_made_from_before_its_nodes_removal,
        ),
        (
            "a_mark_that_a_start_states_binds_as_a_removal_does",
            a_mark_that_a_start_states_binds_as_a_removal_does,
        ),
        (
            "a_removal_keeps_the_generation_of_an_answer_that_a_round_confirmed",
            a_removal_keeps_the_generation_of_an_answer_that_a_round_confirmed,
        ),
        ("a_start_finds_every_mark", a_start_finds_every_mark),
        (
            "a_replica_is_there_at_the_next_start_or_was_left",
            a_replica_is_there_at_the_next_start_or_was_left,
        ),
        (
            "a_removal_keeps_the_term_and_the_vote_of_its_replica",
            a_removal_keeps_the_term_and_the_vote_of_its_replica,
        ),
        (
            "a_replica_goes_on_in_its_nodes_kept_term_with_its_vote",
            a_replica_goes_on_in_its_nodes_kept_term_with_its_vote,
        ),
        (
            "a_lost_engine_ends_the_comparison_with_the_lost_replica_and_not_with_the_mark",
            a_lost_engine_ends_the_comparison_with_the_lost_replica_and_not_with_the_mark,
        ),
    ];
    let caught = |line: u32| -> Vec<&str> {
        tests
            .iter()
            .filter(|(_, test)| {
                CUT.set(line);
                let failed = std::panic::catch_unwind(*test).is_err();
                CUT.set(0);
                failed
            })
            .map(|(name, _)| *name)
            .collect()
    };
    assert!(caught(0).is_empty());
    let lines: [(u32, &str); 57] = [
        (1, "a lease's answer counts as confirmed"),
        (2, "of two answers the last one counts"),
        (3, "another node's answer counts"),
        (4, "an answer about another range counts"),
        (5, "a replica that is made is not held"),
        (6, "another node's removal binds"),
        (7, "a removal of another range binds"),
        (8, "a new replica's first term is not awaited"),
        (9, "clause 1"),
        (10, "clause 1 asks for a later generation"),
        (11, "a descriptor states no generation of a held replica"),
        (12, "a refused store's replicas are still held"),
        (13, "a refused store's replicas keep their words"),
        (14, "one node's refusal ends what every node holds"),
        (
            15,
            "one node's refusal ends the words of every node's replicas",
        ),
        (16, "a recovery states no term"),
        (17, "a candidate has not voted for itself"),
        (18, "a statement of a term states none"),
        (19, "a refused vote counts"),
        (20, "a pre-vote counts"),
        (21, "the last violation is kept and not the first"),
        (22, "a removed replica is still held"),
        (23, "a merged range is asked for what is kept of it"),
        (24, "a removal that says nothing kept passes"),
        (25, "an answer to any question of the node's counts"),
        (26, "an answer of any generation counts"),
        (27, "a removal on no answer passes"),
        (28, "a removal on a lease's answer passes"),
        (29, "a removal may keep a lower term"),
        (30, "a removal may keep another vote"),
        (
            31,
            "a kept vote that the replica had not stated is a violation",
        ),
        (32, "a removal has to keep a later term"),
        (
            33,
            "the last removal's generation binds and not the highest",
        ),
        (34, "a removal's term and vote do not bind"),
        (
            35,
            "the last removal's term and vote bind and not the later of both",
        ),
        (36, "a start is asked for the marks of every node"),
        (37, "a start may lack a mark"),
        (38, "a start may name a mark of any generation"),
        (39, "a start has to name a later mark"),
        (40, "a replica may vanish"),
        (41, "a replica may vanish beside a mark of any generation"),
        (42, "a replica may vanish only beside a later mark"),
        (
            43,
            "a removal that a crash cut binds to nothing that was stated",
        ),
        (44, "a start's marks do not bind"),
        (45, "what a start holds is not asked of the next one"),
        (46, "a start forgets the generation of what it holds"),
        (47, "every term of a new replica is asked"),
        (48, "a new replica may start in a lower term"),
        (49, "a new replica has to start in a later term"),
        (50, "a vote goes on into a later term"),
        (51, "a statement without a vote takes the vote away"),
        (52, "a second vote passes"),
        (53, "a vote in any term is asked"),
        (54, "the same vote again is a second one"),
        (55, "a vote is not stated"),
        (56, "of two votes in one term the first counts alone"),
        (57, "of two votes in one term the second counts alone"),
    ];
    let mut missed = 0;
    for (line, what) in lines {
        let caught = caught(line);
        missed += usize::from(caught.is_empty());
        println!("CUT {line}\t{what}\t{}", caught.join(", "));
    }
    println!("CUTS {} lines, {missed} that no test sees", lines.len());
}

//! What the group key decides in checks 1 to 4 (SHARD.md §8), on records written
//! by hand.
//!
//! Every event of every sweep in this tree carries one group, so a check keyed by
//! term, server or index alone says exactly what one keyed by (group, term),
//! (group, server) or (group, index) says, on every seed at every tier: the sweeps
//! cannot tell the two apart. These are the traces that can. Each case is a pair:
//! a trace of two groups that the keyed check accepts and a check keyed without
//! the group rejects, and a trace of one group that is a real violation and the
//! keyed check rejects, so that keying a check has not widened it into a check of
//! nothing.
//!
//! The two groups are [`A`] and [`B`]: [`SINGLE_GROUP`], the group today's server
//! keeps its state under, and the next range id.

use ananke_env::{ApplyEffect, RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::invariants::{self, Traced};
use ananke_raft::node::SINGLE_GROUP;
use bytes::Bytes;

/// One group: the one a server runs today.
const A: u64 = SINGLE_GROUP;
/// Another group on the same servers.
const B: u64 = SINGLE_GROUP + 1;

/// How many servers the checker takes as the initial configuration of a group
/// whose `RangeCreated` a trace does not hold.
const SERVERS: usize = 3;

fn leader(server: u64, range: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftLeader {
        server,
        range,
        term,
        last_index: 0,
    }
}

fn role(server: u64, range: u64, term: u64, role: &'static str) -> TraceEvent {
    TraceEvent::RaftTerm {
        server,
        range,
        term,
        role,
        received: None,
    }
}

fn append(server: u64, range: u64, index: u64, entry_term: u64, hash: u64) -> TraceEvent {
    TraceEvent::RaftAppend {
        server,
        range,
        index,
        entry_term,
        hash,
    }
}

fn truncate(server: u64, range: u64, from_index: u64) -> TraceEvent {
    TraceEvent::RaftTruncate {
        server,
        range,
        from_index,
    }
}

fn commit(server: u64, range: u64, term: u64, index: u64) -> TraceEvent {
    TraceEvent::RaftCommit {
        server,
        range,
        term,
        index,
    }
}

fn apply(server: u64, range: u64, index: u64, entry_term: u64, hash: u64) -> TraceEvent {
    apply_to(server, range, index, entry_term, hash, ApplyEffect::Applied)
}

fn apply_to(
    server: u64,
    range: u64,
    index: u64,
    entry_term: u64,
    hash: u64,
    effect: ApplyEffect,
) -> TraceEvent {
    TraceEvent::RaftApply {
        server,
        range,
        index,
        entry_term,
        hash,
        key: Some(Bytes::from_static(b"k")),
        effect,
    }
}

/// A replica of `range` created with `voters`, its log starting above
/// `(floor_index, floor_term)`.
fn created(range: u64, voters: &[u64], floor_index: u64, floor_term: u64) -> TraceEvent {
    TraceEvent::RangeCreated {
        range,
        cause: RangeCause::Bootstrap,
        parent: None,
        start: Bytes::from_static(b""),
        end: Bytes::from_static(b"\xff"),
        generation: 1,
        voters: voters.to_vec(),
        floor_index,
        floor_term,
        incarnation: 2,
    }
}

fn removed(range: u64) -> TraceEvent {
    TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 2,
        cause: RangeRemovedCause::Collected,
    }
}

fn refused(server: u64) -> TraceEvent {
    TraceEvent::RaftRefused {
        server,
        reason: "a table the manifest names is gone".to_owned(),
    }
}

/// The events as a trace with no node: every event here names its server, so this
/// is every case but the two that fold `RangeCreated` and `RangeRemoved`.
fn check(events: &[TraceEvent]) -> Result<(), String> {
    invariants::all(events)
}

/// The events as a trace in which node `on` traced every one of them: what a
/// one-node stretch of a trace looks like to the checks that read the record's
/// node (`RangeCreated`, `RangeRemoved`).
fn check_on(on: u64, events: &[TraceEvent]) -> Result<(), String> {
    invariants::all(events.iter().map(|event| Traced::new(Some(on), event)))
}

/// The events with the node each was traced on, in order.
fn check_nodes(events: &[(u64, TraceEvent)]) -> Result<(), String> {
    invariants::all(
        events
            .iter()
            .map(|(node, event)| Traced::new(Some(*node), event)),
    )
}

// --- Check 1: election safety, keyed by (group, term) ---

/// Two groups electing in one term are two elections, not two leaders of one. A
/// checker keyed by the term alone — the key before SHARD.md §8 — reads this trace
/// as servers 1 and 2 both leading term 5.
#[test]
fn two_groups_may_elect_different_leaders_in_one_term() {
    check(&[leader(1, A, 5), leader(2, B, 5)]).unwrap();
}

/// And within one group it is the violation it always was.
#[test]
fn one_group_may_not_elect_two_leaders_in_one_term() {
    assert_eq!(
        check(&[leader(1, A, 5), leader(2, A, 5)]).unwrap_err(),
        "election safety: servers 1 and 2 both led term 5 of group 2"
    );
}

// --- Check 2: log matching, over logs and floors per (group, server) ---

/// One server's two groups hold two logs. Each group's index 1 is term 1 on both
/// servers, and the two groups' payloads there differ, as unrelated entries do; a
/// checker whose logs are keyed by the server alone reads server 1's replica of B
/// as server 1's log disagreeing with server 2's replica of A.
#[test]
fn two_groups_on_one_server_may_differ_at_one_index() {
    check(&[
        append(1, A, 1, 1, 0xaa),
        append(2, A, 1, 1, 0xaa),
        append(1, B, 1, 1, 0xbb),
        append(2, B, 1, 1, 0xbb),
    ])
    .unwrap();
}

/// And within one group two payloads at one index and term is the violation it
/// always was.
#[test]
fn one_group_may_not_hold_two_payloads_at_one_index_and_term() {
    assert_eq!(
        check(&[append(1, A, 1, 1, 0xaa), append(2, A, 1, 1, 0xbb)]).unwrap_err(),
        "log matching: servers 2 and 1 hold index 1 of group 2 in term 1 with different payloads"
    );
}

/// Two groups' snapshots at one index carry the terms of their own groups' entries
/// there; only two snapshots of one group must agree.
#[test]
fn two_groups_snapshots_at_one_index_may_carry_different_terms() {
    let snapshot = |server, range, last_index, last_term| TraceEvent::RaftSnapshot {
        server,
        range,
        last_index,
        last_term,
        taken: true,
    };
    check(&[snapshot(1, A, 7, 2), snapshot(2, B, 7, 4)]).unwrap();
    assert_eq!(
        check(&[snapshot(1, A, 7, 2), snapshot(2, A, 7, 4)]).unwrap_err(),
        "log matching: server 2's snapshot at index 7 of group 2 has term 4 but server 1's snapshot there has term 2"
    );
}

/// A `RangeCreated` sets its replica's floor as an installed snapshot does
/// (SHARD.md §8, check 2), so a group born above index 0 — a split's right half —
/// has a log and an applied index that start at its floor and nothing below it.
/// Without that floor the replica's first apply is an apply out of order, and the
/// leader's first commit covers five indices it is not holding.
#[test]
fn a_created_replica_starts_at_the_floor_its_creation_names() {
    check_on(
        1,
        &[
            created(B, &[1, 2, 3], 5, 1),
            append(1, B, 6, 1, 0xbb),
            apply(1, B, 6, 1, 0xbb),
        ],
    )
    .unwrap();
    // The same trace without the creation: the replica applies index 6 from
    // nothing.
    assert_eq!(
        check_on(1, &[append(1, B, 6, 1, 0xbb), apply(1, B, 6, 1, 0xbb)]).unwrap_err(),
        "state machine safety: server 1 applied index 6 of group 3 after 0"
    );
    // The floor is the log's too: the leader commits its first entry, index 6, and
    // the entries below it are inside the floor both replicas were created with. A
    // creation that set no floor leaves the check asking for index 1.
    let born = [
        (1, created(B, &[1, 2, 3], 5, 1)),
        (2, created(B, &[1, 2, 3], 5, 1)),
        (1, append(1, B, 6, 1, 0xbb)),
        (2, append(2, B, 6, 1, 0xbb)),
        (1, leader(1, B, 1)),
        (1, commit(1, B, 1, 6)),
    ];
    invariants::commit_majority(
        born.iter()
            .map(|(node, event)| Traced::new(Some(*node), event)),
        SERVERS,
    )
    .unwrap();
}

// --- Check 3: leader completeness, and commit on a majority ---

/// A `RangeCreated` is a new store, and the entries the view held of the store it replaced are
/// gone with it. Node 1 restarted with its log compacted to 19 and one entry of term 3 at 20,
/// its store was refused, and the re-seed's floor, 12, lies below both; the view kept 20 with
/// nothing at 19, so a neighbour's restated 20 read as agreeing with a log that differs at 19.
/// The sharded sweep's seed 707 (PROPOSED D-131). The new store's own log is held to the rule.
// PROPOSED(D-131)
#[test]
fn a_creation_forgets_the_entries_of_the_store_it_replaced() {
    let compacted = |server, range, last_index, last_term| TraceEvent::RaftSnapshot {
        server,
        range,
        last_index,
        last_term,
        taken: false,
    };
    let before = [
        (1, compacted(1, B, 19, 3)),
        (1, append(1, B, 20, 3, 0xaa)),
        (1, refused(1)),
        (1, created(B, &[1, 2, 3], 12, 3)),
    ];
    let mut restated = before.to_vec();
    restated.extend([
        (2, append(2, B, 19, 3, 0x19)),
        (2, append(2, B, 20, 3, 0xaa)),
    ]);
    check_nodes(&restated).unwrap();
    let mut diverged = before.to_vec();
    diverged.extend([
        (1, append(1, B, 13, 3, 0xbb)),
        (2, append(2, B, 13, 3, 0xcc)),
    ]);
    assert_eq!(
        check_nodes(&diverged).unwrap_err(),
        "log matching: servers 2 and 1 hold index 13 of group 3 in term 3 with different payloads"
    );
}

/// Each group's first configuration is its `RangeCreated`'s voters, not servers 1
/// through the cluster's count (SHARD.md §8, check 3): a group created on servers
/// 4, 5 and 6 commits on a majority of those three. A checker that takes `1..=3`
/// for every group reads this commit as a commit on none of its voters.
#[test]
fn a_group_commits_on_a_majority_of_the_voters_it_was_created_with() {
    let events = [
        created(B, &[4, 5, 6], 0, 0),
        append(4, B, 1, 1, 0xbb),
        append(5, B, 1, 1, 0xbb),
        leader(4, B, 1),
        commit(4, B, 1, 1),
    ];
    invariants::commit_majority(&events, SERVERS).unwrap();
}

/// And a commit short of a majority of *those* voters is the violation it always
/// was.
#[test]
fn a_group_may_not_commit_on_a_minority_of_the_voters_it_was_created_with() {
    let events = [
        created(B, &[4, 5, 6], 0, 0),
        append(4, B, 1, 1, 0xbb),
        leader(4, B, 1),
        commit(4, B, 1, 1),
    ];
    assert_eq!(
        invariants::commit_majority(&events, SERVERS).unwrap_err(),
        "commit majority: leader 4 committed index 1 of group 3 (term 1) in term 1 with it durable on [4] of voters [4, 5, 6]"
    );
}

/// A group's two creations as issue #105 found them, in both orders the scheduler can
/// trace them: one naming the group's voters, and one by a node outside the
/// configuration, which names none.
fn creations_in_either_order() -> [[TraceEvent; 2]; 2] {
    [
        [created(B, &[], 0, 0), created(B, &[4, 5, 6], 0, 0)],
        [created(B, &[4, 5, 6], 0, 0), created(B, &[], 0, 0)],
    ]
}

/// A creation with no voters states that its node holds an empty replica of the
/// group, and nothing about the group's voters (issue #105): the configuration a
/// replica with no `RaftConfig` commits on is that of the first creation that names
/// any, whichever order the two were traced in. Read as the birth, the empty one
/// gives a majority of nobody, `0 * 2 > 0`, and this commit on two of the three voters
/// reads "durable on [4, 5] of voters []".
// PROPOSED(D-125): a creation with no voters is no birth.
#[test]
fn a_creation_with_no_voters_is_not_a_groups_first_configuration_in_either_order() {
    for creations in creations_in_either_order() {
        let mut events = creations.to_vec();
        events.extend([
            append(4, B, 1, 1, 0xbb),
            append(5, B, 1, 1, 0xbb),
            leader(4, B, 1),
            commit(4, B, 1, 1),
        ]);
        invariants::commit_majority(&events, SERVERS).unwrap();
    }
}

/// And it has widened nothing: a commit short of a majority of the voters the creation
/// named is the violation it always was, in both orders. A check that reached the case
/// above by skipping a group with an empty creation would pass it and not this one.
// PROPOSED(D-125): a creation with no voters is no birth.
#[test]
fn a_commit_short_of_the_voters_a_creation_named_is_a_violation_in_either_order() {
    for creations in creations_in_either_order() {
        let mut events = creations.to_vec();
        events.extend([
            append(4, B, 1, 1, 0xbb),
            leader(4, B, 1),
            commit(4, B, 1, 1),
        ]);
        assert_eq!(
            invariants::commit_majority(&events, SERVERS).unwrap_err(),
            "commit majority: leader 4 committed index 1 of group 3 (term 1) in term 1 with it durable on [4] of voters [4, 5, 6]"
        );
    }
}

/// A group every creation of which names no voters has told the trace nothing of its
/// voters, and is read as a group whose creation the trace does not hold: servers 1
/// through the cluster's count (`Checker::new`'s `initial`), on both sides of a
/// majority of them.
// PROPOSED(D-125): a creation with no voters is no birth.
#[test]
fn a_group_created_only_with_no_voters_takes_the_initial_configuration() {
    let on_two = [
        created(B, &[], 0, 0),
        append(1, B, 1, 1, 0xbb),
        append(2, B, 1, 1, 0xbb),
        leader(1, B, 1),
        commit(1, B, 1, 1),
    ];
    invariants::commit_majority(&on_two, SERVERS).unwrap();
    let on_one = [
        created(B, &[], 0, 0),
        append(1, B, 1, 1, 0xbb),
        leader(1, B, 1),
        commit(1, B, 1, 1),
    ];
    assert_eq!(
        invariants::commit_majority(&on_one, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 1 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3]"
    );
}

/// Seed 48's historical shape (#235). Servers 3, 4 and 5 are a majority of the
/// plain five, but only 3 belongs to the shrink's other half, [1, 2, 3].
/// Omitting the install's statement gives the opposite verdict in each direction.
#[test]
fn the_majority_after_install_follows_the_restored_configuration() {
    let membership = |index, joint| TraceEvent::RaftConfig {
        server: 3,
        range: B,
        index,
        old: vec![1, 2, 3, 4, 5],
        new: if joint { vec![1, 2, 3] } else { vec![] },
        joint,
        learners: vec![],
    };
    for restored_joint in [false, true] {
        let mut events = vec![
            membership(7, !restored_joint),
            TraceEvent::RaftSnapshot {
                server: 3,
                range: B,
                last_index: 18,
                last_term: 1,
                taken: false,
            },
            membership(18, restored_joint),
            leader(3, B, 3),
        ];
        events.extend((1..=5).map(|server| append(server, B, 19, 3, 0x19)));
        events.extend([
            append(3, B, 20, 3, 0xab),
            append(4, B, 20, 3, 0xab),
            append(5, B, 20, 3, 0xab),
            commit(3, B, 3, 20),
        ]);
        let check = |trace: &[TraceEvent], joint: bool| {
            let verdict = invariants::commit_majority(trace, 5);
            if joint {
                let why = verdict.expect_err("the shrink's second majority is missing");
                assert_eq!(
                    why,
                    "commit majority: leader 3 committed index 20 of group 3 (term 3) in term 3 with it durable on [3, 4, 5] of voters [1, 2, 3, 4, 5] joint with [1, 2, 3]"
                );
            } else {
                verdict.expect("three of the plain five have the entry");
            }
        };
        check(&events, restored_joint);
        events.remove(2);
        check(&events, !restored_joint);
    }
}

/// Only the first creation that names voters is the birth: a later one naming others,
/// as an install's names the descriptor its snapshot carried, does not replace it. A
/// split's right half traces no `RaftConfig`, so a checker that took the last creation
/// would read an install's voters as the right half's first configuration. Born on 4,
/// 5 and 6 and then created naming 1, 2 and 3, the group commits on 4 and 5, and a
/// commit on 1 and 2 is short of the voters it was born with; a checker that took the
/// last creation reads both the other way round.
// PROPOSED(D-125): only the first creation that names voters is the birth.
#[test]
fn a_later_creation_naming_other_voters_does_not_replace_the_groups_birth() {
    let born = [created(B, &[4, 5, 6], 0, 0), created(B, &[1, 2, 3], 0, 0)];
    let mut on_born = born.to_vec();
    on_born.extend([
        append(4, B, 1, 1, 0xbb),
        append(5, B, 1, 1, 0xbb),
        leader(4, B, 1),
        commit(4, B, 1, 1),
    ]);
    invariants::commit_majority(&on_born, SERVERS).unwrap();
    let mut on_later = born.to_vec();
    on_later.extend([
        append(1, B, 1, 1, 0xbb),
        append(2, B, 1, 1, 0xbb),
        leader(1, B, 1),
        commit(1, B, 1, 1),
    ]);
    assert_eq!(
        invariants::commit_majority(&on_later, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 1 of group 3 (term 1) in term 1 with it durable on [1, 2] of voters [4, 5, 6]"
    );
}

/// The rescan at every `RaftLeader` is of that group's committed set: a new leader
/// of B need hold nothing of what A committed. A checker with one committed set
/// reads this as a leader missing a committed entry.
#[test]
fn a_new_leader_of_one_group_need_not_hold_another_groups_committed_entries() {
    check(&[
        append(1, A, 1, 1, 0xaa),
        leader(1, A, 1),
        commit(1, A, 1, 1),
        leader(2, B, 2),
    ])
    .unwrap();
}

/// And a new leader of the group that committed it must hold it, as ever.
#[test]
fn a_new_leader_of_the_group_that_committed_an_entry_must_hold_it() {
    assert_eq!(
        check(&[
            append(1, A, 1, 1, 0xaa),
            leader(1, A, 1),
            commit(1, A, 1, 1),
            leader(2, A, 2),
        ])
        .unwrap_err(),
        "leader completeness: index 1 of group 2 (term 1) was committed in term 1 but server 2, leader of term 2, does not hold it"
    );
}

/// Commit by the current term asks it of a leader's commits in the group it leads.
/// Server 1 leads A in term 2 and follows B in term 2, where the entry at index 1
/// is of term 1: a checker that remembers who leads by server alone reads the
/// follower's commit in B as the leader's and flags an older term's entry.
#[test]
fn a_leader_of_one_group_is_not_a_leader_of_another() {
    check(&[
        append(1, B, 1, 1, 0xbb),
        role(1, B, 2, "follower"),
        append(1, A, 1, 2, 0xaa),
        role(1, A, 2, "leader"),
        commit(1, B, 2, 1),
    ])
    .unwrap();
}

/// And in the group it does lead, a commit at an older term's entry is the
/// violation it always was.
#[test]
fn a_leader_may_not_commit_an_older_terms_entry_of_its_own_group() {
    assert_eq!(
        check(&[
            append(1, A, 1, 1, 0xaa),
            role(1, A, 2, "leader"),
            commit(1, A, 2, 1),
        ])
        .unwrap_err(),
        "commit by current term: leader 1 of term 2 committed index 1 of group 2, whose entry has term Some(1)"
    );
}

/// Committed entries stay, per (group, server): one server's commit index in A says
/// nothing about where it may truncate B. A checker keyed by the server alone reads
/// B's truncation as a truncation below A's commit index.
#[test]
fn a_commit_index_in_one_group_does_not_bind_another_groups_truncation() {
    check(&[commit(1, A, 1, 5), truncate(1, B, 1)]).unwrap();
}

/// And a truncation below the commit index of its own group is the violation it
/// always was.
#[test]
fn a_replica_may_not_truncate_below_its_own_groups_commit_index() {
    assert_eq!(
        check(&[commit(1, A, 1, 5), truncate(1, A, 3)]).unwrap_err(),
        "committed entries stay: server 1 truncated group 2 from index 3 with commit index 5"
    );
}

// --- Check 4: state machine safety, a map per group from index to the entry ---

/// Two groups' entries at index 1 are two entries. A checker whose applied map is
/// keyed by the index alone reads the second as the first applied differently.
#[test]
fn two_groups_may_apply_different_entries_at_one_index() {
    check(&[apply(1, A, 1, 1, 0xaa), apply(2, B, 1, 3, 0xbb)]).unwrap();
}

/// And within one group it is the violation it always was. The value compared is
/// (term, payload), so the message names both: a disagreement over the payload
/// alone — the second pair here — read as "term 1 ... and term 1" while the
/// message named the terms it did not differ in.
#[test]
fn one_group_may_not_apply_two_entries_at_one_index() {
    assert_eq!(
        check(&[apply(1, A, 1, 1, 0xaa), apply(2, A, 1, 3, 0xbb)]).unwrap_err(),
        "state machine safety: index 1 of group 2 was applied as term 1 payload 0xaa on one server and term 3 payload 0xbb on server 2"
    );
    assert_eq!(
        check(&[apply(1, A, 1, 1, 0xaa), apply(2, A, 1, 1, 0xbb)]).unwrap_err(),
        "state machine safety: index 1 of group 2 was applied as term 1 payload 0xaa on one server and term 1 payload 0xbb on server 2"
    );
}

/// The value folded per index is (term, hash, effect), so two replicas that apply
/// one entry to different effects — one executing a client's command, another
/// refusing it — are seen at the second (SHARD.md §8, check 4). Two groups' effects
/// at one index are unrelated.
#[test]
fn one_group_may_not_apply_one_entry_to_two_effects() {
    check(&[
        apply_to(1, A, 1, 1, 0xaa, ApplyEffect::Applied),
        apply_to(2, B, 1, 1, 0xaa, ApplyEffect::Refused),
    ])
    .unwrap();
    assert_eq!(
        check(&[
            apply_to(1, A, 1, 1, 0xaa, ApplyEffect::Applied),
            apply_to(2, A, 1, 1, 0xaa, ApplyEffect::Refused),
        ])
        .unwrap_err(),
        "state machine safety: index 1 of group 2 was applied to effect applied on one server and refused on server 2"
    );
}

/// Applies are consecutive per (group, server): one server's first apply in B
/// follows nothing of its applies in A. A checker that counts one server's applies
/// in one sequence reads B's index 1 as index 1 applied twice.
#[test]
fn a_servers_applies_are_consecutive_within_each_group() {
    check(&[apply(1, A, 1, 1, 0xaa), apply(1, B, 1, 1, 0xbb)]).unwrap();
}

/// And within one group an index applied twice is the violation it always was.
#[test]
fn a_replica_may_not_apply_one_index_twice() {
    assert_eq!(
        check(&[apply(1, A, 1, 1, 0xaa), apply(1, A, 1, 1, 0xaa)]).unwrap_err(),
        "state machine safety: server 1 applied index 1 of group 2 after 1"
    );
}

/// A `RangeRemoved` ends that (group, server)'s memory the way a node's
/// `RaftRefused` ends its store's, so a group removed from a node and later created
/// there again applies from its new floor (SHARD.md §8, check 4, Q26).
#[test]
fn a_removed_replica_created_again_applies_from_its_new_floor() {
    check_on(
        1,
        &[
            created(A, &[1, 2, 3], 0, 0),
            apply(1, A, 1, 1, 0xaa),
            apply(1, A, 2, 1, 0xab),
            removed(A),
            created(A, &[1, 2, 3], 0, 0),
            apply(1, A, 1, 1, 0xaa),
        ],
    )
    .unwrap();
}

/// It ends that replica's memory and no other's: the removal of A from node 1
/// leaves node 1's replica of B where it was, and leaves node 2's replica of A
/// where it was. A checker that read the removal as the node's, or as the group's
/// everywhere, would let either re-apply an index it had already applied.
#[test]
fn a_removal_ends_one_replicas_memory_and_no_other() {
    assert_eq!(
        check_on(
            1,
            &[apply(1, B, 1, 1, 0xbb), removed(A), apply(1, B, 1, 1, 0xbb)],
        )
        .unwrap_err(),
        "state machine safety: server 1 applied index 1 of group 3 after 1"
    );
    assert_eq!(
        check_nodes(&[
            (2, apply(2, A, 1, 1, 0xaa)),
            (1, removed(A)),
            (2, apply(2, A, 1, 1, 0xaa)),
        ])
        .unwrap_err(),
        "state machine safety: server 2 applied index 1 of group 2 after 1"
    );
}

/// A node's refusal takes its store with it, and with it every group on the node
/// (SHARD.md §8): both replicas re-apply from their re-seeded floors.
#[test]
fn a_nodes_refusal_ends_every_groups_memory_on_it() {
    check(&[
        apply(1, A, 1, 1, 0xaa),
        apply(1, B, 1, 1, 0xbb),
        refused(1),
        apply(1, A, 1, 1, 0xaa),
        apply(1, B, 1, 1, 0xbb),
    ])
    .unwrap();
}

// SHARD.md §8, check 13: catch-up before promotion.

fn joint(server: u64, range: u64, new: &[u64]) -> TraceEvent {
    TraceEvent::RaftConfig {
        server,
        range,
        index: 8,
        old: vec![1, 2, 3],
        new: new.to_vec(),
        joint: true,
        learners: vec![],
    }
}

fn learner_round(range: u64, learner: u64, ticks: u64, caught_up: bool) -> TraceEvent {
    TraceEvent::RaftLearnerRound {
        range,
        learner,
        from_index: 0,
        to_index: 7,
        ticks,
        caught_up,
    }
}

fn incoming_verdict(events: &[(u64, TraceEvent)]) -> Result<(), String> {
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    let whole = checker.verdict();
    // D-169: nothing else is wrong in these traces, so check 13's own verdict is the same.
    assert_eq!(checker.incoming_voters(), whole);
    whole
}

#[test]
fn each_incoming_voter_needs_a_short_round_in_this_group_and_leader_term() {
    let initial = [(1, leader(1, A, 3)), (4, append(4, A, 7, 3, 5))];
    let good = (1, learner_round(A, 4, 9, true));
    let change = (1, joint(1, A, &[1, 2, 4]));
    for bad in [
        (1, learner_round(A, 4, 10, true)),
        (1, learner_round(A, 4, 9, false)),
        (1, learner_round(B, 4, 9, true)),
        (2, learner_round(A, 4, 9, true)),
        (1, learner_round(A, 5, 9, true)),
    ] {
        let all = [initial.as_slice(), &[bad, change.clone()]].concat();
        assert!(
            incoming_verdict(&all)
                .unwrap_err()
                .starts_with("incoming voters:")
        );
    }
    let all = [initial.as_slice(), &[good.clone(), change.clone()]].concat();
    incoming_verdict(&all).unwrap();
    let another = [all.as_slice(), std::slice::from_ref(&change)].concat();
    incoming_verdict(&another).unwrap();
    let plain = TraceEvent::RaftConfig {
        server: 1,
        range: A,
        index: 9,
        old: vec![1, 2, 4],
        new: vec![],
        joint: false,
        learners: vec![],
    };
    let subsequent = [all.as_slice(), &[(1, plain), change.clone()]].concat();
    assert!(
        incoming_verdict(&subsequent)
            .unwrap_err()
            .starts_with("incoming voters:")
    );
    let new_term = [
        initial.as_slice(),
        &[good.clone(), (1, leader(1, A, 4)), change.clone()],
    ]
    .concat();
    assert!(
        incoming_verdict(&new_term)
            .unwrap_err()
            .starts_with("incoming voters:")
    );
    let extra = [initial.as_slice(), &[good, (1, joint(1, A, &[1, 2, 4, 5]))]].concat();
    assert!(incoming_verdict(&extra).unwrap_err().contains("added 5"));
}

#[test]
fn an_incoming_voters_round_is_confirmed_by_its_live_log_or_snapshot_floor() {
    let initial = [(1, leader(1, A, 3)), (1, learner_round(A, 4, 1, true))];
    let change = (1, joint(1, A, &[1, 2, 4]));
    for (node, range, index, passes) in [
        (4, A, 7, true),
        (4, A, 8, true),
        (4, A, 6, false),
        (5, A, 7, false),
        (4, B, 7, false),
    ] {
        let floor = TraceEvent::RaftSnapshot {
            server: node,
            range,
            last_index: index,
            last_term: 3,
            taken: false,
        };
        let all = [initial.as_slice(), &[(node, floor), change.clone()]].concat();
        let result = incoming_verdict(&all);
        if passes {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().starts_with("incoming voters:"));
        }
    }
    let truncated = [
        initial.as_slice(),
        &[
            (4, append(4, A, 7, 3, 5)),
            (4, truncate(4, A, 7)),
            change.clone(),
        ],
    ]
    .concat();
    assert!(
        incoming_verdict(&truncated)
            .unwrap_err()
            .starts_with("incoming voters:")
    );
    let restart = [
        initial.as_slice(),
        &[
            (
                1,
                TraceEvent::NodeCrashed {
                    node: ananke_env::NodeId::new(1),
                },
            ),
            change,
        ],
    ]
    .concat();
    incoming_verdict(&restart).unwrap();
    incoming_verdict(&[
        (1, leader(1, A, 3)),
        (2, joint(2, A, &[1, 2, 4])),
        (1, joint(1, A, &[1, 2])),
    ])
    .unwrap();
}

// Check 13 compares the log the learner had under the leader (D-216).

fn recovered(server: u64, range: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftRecovered {
        server,
        range,
        term,
        applied: 0,
        last_index: 0,
        incarnation: 2,
        state: RecoveredAs::Neither,
    }
}

fn crashed(node: u32) -> TraceEvent {
    TraceEvent::NodeCrashed {
        node: ananke_env::NodeId::new(node),
    }
}

/// `event`, a creation's or a recovery's, at this incarnation and not at the 2 that the helpers
/// give every replica.
fn at_incarnation(which: u64, mut event: TraceEvent) -> TraceEvent {
    if let TraceEvent::RangeCreated { incarnation, .. }
    | TraceEvent::RaftRecovered { incarnation, .. } = &mut event
    {
        *incarnation = which;
    }
    event
}

/// What other replicas than learner 4's of range A trace: node 3's of A, with what happens to
/// the whole of node 3, and node 4's own of range B.
fn of_other_replicas() -> Vec<(u64, TraceEvent)> {
    let mut events = vec![(3, crashed(3)), (3, refused(3))];
    for (node, range) in [(3, A), (4, B)] {
        for term in [1, 3] {
            events.push((node, role(node, range, term, "follower")));
            events.push((node, at_incarnation(9, recovered(node, range, term))));
        }
        events.push((node, at_incarnation(9, created(range, &[1, 2, 3], 9, 1))));
        events.push((node, removed(range)));
    }
    events
}

/// The verdict on leader 1's joint entry in term 2, which takes on learner 4 after a round to
/// index 7, where node 4 traced `learner` before that round ended. It is the same with each
/// record of another replica put in at each place.
fn joined_after(learner: &[TraceEvent]) -> Result<(), String> {
    let verdict = |learner: &[(u64, TraceEvent)]| {
        let mut events = vec![(1, leader(1, A, 2))];
        events.extend_from_slice(learner);
        events.push((1, learner_round(A, 4, 1, true)));
        events.push((1, joint(1, A, &[1, 2, 4])));
        incoming_verdict(&events)
    };
    let learner: Vec<_> = learner.iter().map(|event| (4, event.clone())).collect();
    let alone = verdict(&learner);
    for other in of_other_replicas() {
        for place in 0..=learner.len() {
            let mut beside = learner.clone();
            beside.insert(place, other.clone());
            assert_eq!(
                verdict(&beside),
                alone,
                "{other:?} at {place} of {learner:?}"
            );
        }
    }
    alone
}

/// #354, seed 822 of the run that found it. Node 3 leads range A in term 1, cut off from
/// nodes 1 and 2. Learner 4 holds node 3's entries through the round's target and answers.
/// Then it hears node 1's term 2 and cuts its log, as Raft asks. Node 3 hears the answer
/// last, ends the round and appends its joint entry. Every server was correct.
// D-216
#[test]
fn a_cut_under_a_later_term_says_nothing_against_the_leader_that_heard_the_answer() {
    let events = [
        (3, leader(3, A, 1)),
        (4, role(4, A, 1, "follower")),
        (4, append(4, A, 6, 1, 0xa6)),
        (4, append(4, A, 7, 1, 0xa7)),
        (4, role(4, A, 2, "follower")),
        (4, truncate(4, A, 7)),
        (3, learner_round(A, 4, 9, true)),
        (3, joint(3, A, &[1, 3, 4])),
    ];
    incoming_verdict(&events).unwrap();

    // The check says that it compared the log of a learner that had gone on.
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    let judged = |voters, gone_on| invariants::IncomingJudged { voters, gone_on };
    assert_eq!(checker.incoming_judged(), judged(1, 1));
    // With the answer first there is nothing to look back for.
    let mut first = events.to_vec();
    let answered: Vec<_> = first.drain(6..).collect();
    first.splice(4..4, answered);
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(first.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    assert_eq!(checker.incoming_voters(), Ok(()));
    assert_eq!(checker.incoming_judged(), judged(1, 0));
    // A checker that does not ask check 13 judged nothing.
    let mut unasked = invariants::Checker::new(SERVERS);
    unasked.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    assert_eq!(unasked.incoming_judged(), judged(0, 0));
}

/// One trace for each line of the rule, by what learner 4 did before the leader of term 2
/// ended its round at 7.
// D-216
#[test]
fn check_13_reads_the_log_the_learner_had_in_the_leaders_term() {
    let term = |term| role(4, A, term, "follower");
    let entry = |index| append(4, A, index, 1, 0xa0 + index);
    let cut = |from| truncate(4, A, from);
    let born = |floor| created(A, &[1, 2, 3], floor, 1);
    let restated = |at| [recovered(4, A, at), term(at)];
    let installed = |last_index| TraceEvent::RaftSnapshot {
        server: 4,
        range: A,
        last_index,
        last_term: 1,
        taken: false,
    };
    let before = "before the learner's log reached its round target 7";
    for (what, passes, learner) in [
        (
            "it went on to a later term, whose leader cut its log",
            true,
            vec![term(2), entry(7), term(3), cut(7)],
        ),
        (
            "only its log under a later term reached the target",
            false,
            vec![term(2), entry(6), term(3), entry(7)],
        ),
        (
            "the leader's own term cut its log",
            false,
            vec![term(2), entry(7), cut(7)],
        ),
        (
            "the leader's own term cut its log, and it went on after that",
            false,
            vec![term(2), entry(7), cut(7), term(3)],
        ),
        (
            "it is still at an earlier term, and its log holds the target",
            true,
            vec![term(1), entry(7)],
        ),
        (
            "it went from an earlier term to a later one, and never answered this leader",
            false,
            vec![term(1), entry(7), term(3)],
        ),
        (
            "a crash cut the later term and its cut from the trace",
            true,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "a second crash cut the restatement of that",
            true,
            [
                vec![term(2), entry(7), crashed(4), cut(7), crashed(4), cut(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "its log reached the target only on the disk that restated the later term",
            false,
            [
                vec![term(2), entry(6), crashed(4), entry(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it lost the target at a crash and is still at the leader's term",
            false,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "its node lost the store that had answered, and has another",
            true,
            [
                vec![term(2), entry(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "both stores left the leader's term, the first with the longer log",
            true,
            [
                vec![term(2), entry(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
                vec![term(3)],
            ]
            .concat(),
        ),
        (
            "the lost store never reached the target, and its successor did later",
            false,
            [
                vec![term(2), entry(6), crashed(4), refused(4), born(0)],
                restated(3).to_vec(),
                vec![entry(7)],
            ]
            .concat(),
        ),
        (
            "the lost store reached the target in an earlier term",
            false,
            [
                vec![term(1), entry(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "its node refused its store at a start with no crash before it",
            true,
            [
                vec![term(2), entry(7), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "a second crash cut the restatement, and the start after it refused the store",
            true,
            [
                vec![term(2), entry(7), crashed(4), cut(7), crashed(4)],
                vec![refused(4), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "only its log under a later term reached the target, and then its store was refused",
            false,
            vec![term(2), entry(6), term(3), entry(7), crashed(4), refused(4)],
        ),
        (
            "a snapshot took its log to the target, and it went on to a later term",
            true,
            vec![term(2), installed(7), term(3)],
        ),
        (
            "it was removed after its answer and made again past the target, in a later term",
            true,
            [
                vec![term(2), entry(7), removed(A), born(9)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it was removed after its answer and made again short of the target",
            true,
            [
                vec![term(2), entry(7), removed(A), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it was removed short of the target and made again past it, in a later term",
            false,
            [
                vec![term(2), entry(6), removed(A), born(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "only its log under a later term reached the target, and then it was removed",
            false,
            vec![term(2), entry(6), term(3), entry(7), removed(A)],
        ),
        (
            "a crash cut the removal from the trace",
            true,
            [
                vec![term(2), entry(7), crashed(4), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "crashes cut the removal and the creation after it, and it is at the same term again",
            true,
            vec![
                at_incarnation(1, born(0)),
                term(2),
                entry(7),
                crashed(4),
                cut(7),
                at_incarnation(2, recovered(4, A, 2)),
                term(2),
            ],
        ),
        (
            "crashes cut both, and a start had stated the first of the two replicas",
            true,
            vec![
                at_incarnation(1, recovered(4, A, 2)),
                term(2),
                entry(7),
                crashed(4),
                cut(7),
                at_incarnation(2, recovered(4, A, 2)),
                term(2),
            ],
        ),
        (
            "it lost the target at a crash under the leader's term, and went on to a later one",
            false,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(2).to_vec(),
                vec![term(3)],
            ]
            .concat(),
        ),
        (
            "its store is the same one after a crash, and has lost the target",
            false,
            vec![
                at_incarnation(1, born(0)),
                term(2),
                entry(7),
                crashed(4),
                cut(7),
                at_incarnation(1, recovered(4, A, 2)),
                term(2),
            ],
        ),
    ] {
        match joined_after(&learner) {
            Ok(()) => assert!(passes, "{what}: passed"),
            Err(why) => assert!(!passes && why.ends_with(before), "{what}: {why}"),
        }
    }
}

/// A step of the learner in the enumeration below.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// It goes on to this term.
    Term(u64),
    /// Its log grows, or is cut, to this many entries.
    Log(u64),
    /// It crashes and restates this term and this many entries: what its disk held, which a
    /// crash can leave ahead of the trace.
    Restart(u64, u64),
    /// Its store ends.
    Ends(End),
    /// Another store takes its place, at this term and with a log that begins after this floor.
    Made(u64, u64, Word),
}

/// How a store ends, and what the trace says of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The node removes the replica.
    Removed,
    /// The node removes it, and a crash cuts that from the trace.
    RemovedUnsaid,
    /// The node refuses its store, at the start after a crash.
    Refused,
    /// The node refuses it at a start with no crash before: a server that installs a snapshot
    /// starts again without one.
    RefusedLive,
}

/// What speaks first of a store that takes another one's place.
#[derive(Clone, Copy, Debug)]
enum Word {
    /// Its creation.
    Creation,
    /// The next start, since a crash cut its creation from the trace.
    NextStart,
    /// The start that refused the last store.
    SameStart,
}

/// Learner 4 as it is and not as its trace says: its stores one after another.
#[derive(Clone)]
struct Learner {
    /// Each store's floor, and the terms it was at with how many entries it had there.
    stores: Vec<(u64, Vec<(u64, u64)>)>,
    /// How the last store ended, if it did.
    ended: Option<End>,
}

impl Learner {
    /// The last store's floor, its term and how many entries it has.
    fn last(&self) -> (u64, u64, u64) {
        let (floor, went) = self.stores.last().unwrap();
        let &(term, entries) = went.last().unwrap();
        (*floor, term, entries)
    }

    /// Every step it can take, with terms up to 3 and logs of up to 2 entries.
    fn steps(&self) -> Vec<Step> {
        let (floor, term, entries) = self.last();
        let mut steps = Vec::new();
        let Some(ended) = self.ended else {
            steps.extend((term + 1..=3).map(Step::Term));
            steps.extend((floor..=2).filter(|n| *n != entries).map(Step::Log));
            steps.extend((term..=3).flat_map(|t| (floor..=2).map(move |n| Step::Restart(t, n))));
            let removed = [End::Removed, End::RemovedUnsaid];
            let refused = [End::Refused, End::RefusedLive];
            steps.extend(removed.map(Step::Ends));
            steps.extend(refused.map(Step::Ends));
            return steps;
        };
        let refused = matches!(ended, End::Refused | End::RefusedLive);
        for (at, after) in (1..=3).flat_map(|at| (0..=2).map(move |after| (at, after))) {
            steps.push(Step::Made(at, after, Word::Creation));
            // An install has made the store, so it has a snapshot.
            if after > 0 {
                steps.push(Step::Made(at, after, Word::NextStart));
            }
            // An empty store after one with a floor is left out. The start states no snapshot
            // of it, and the replayed log keeps the lost floor until another one is stated.
            if refused && (after > 0 || floor == 0) {
                steps.push(Step::Made(at, after, Word::SameStart));
            }
        }
        steps
    }

    /// Takes `step`, and answers with what node 4 traces of it.
    fn take(&mut self, step: Step) -> Vec<TraceEvent> {
        let (floor, term, entries) = self.last();
        let store = self.stores.len() as u64;
        let grown = |from: u64, to: u64| (from + 1..=to).map(|index| append(4, A, index, 1, index));
        let stated = |store: u64, term: u64| {
            let recovered = at_incarnation(store, recovered(4, A, term));
            [recovered, role(4, A, term, "follower")]
        };
        let start = |store: u64, floor: u64, term: u64, entries: u64| {
            let mut start = vec![truncate(4, A, entries + 1)];
            start.extend((floor > 0).then(|| TraceEvent::RaftSnapshot {
                server: 4,
                range: A,
                last_index: floor,
                last_term: 1,
                taken: false,
            }));
            start.extend(grown(floor, entries));
            start.extend(stated(store, term));
            start
        };
        let went = &mut self.stores.last_mut().unwrap().1;
        match step {
            Step::Term(later) => {
                went.push((later, entries));
                vec![role(4, A, later, "follower")]
            }
            Step::Log(to) => {
                went.push((term, to));
                if to > entries {
                    return grown(entries, to).collect();
                }
                vec![truncate(4, A, to + 1)]
            }
            Step::Restart(at, held) => {
                went.push((at, held));
                [vec![crashed(4)], start(store, floor, at, held)].concat()
            }
            Step::Ends(end) => {
                self.ended = Some(end);
                match end {
                    End::Removed => vec![removed(A)],
                    End::RemovedUnsaid => vec![crashed(4)],
                    End::Refused => vec![crashed(4), refused(4)],
                    End::RefusedLive => vec![refused(4)],
                }
            }
            Step::Made(at, after, word) => {
                self.ended = None;
                self.stores.push((after, vec![(at, after)]));
                let store = store + 1;
                match word {
                    Word::Creation => {
                        let created = created(A, &[1, 2, 3], after, u64::from(after > 0));
                        let mut traced = vec![at_incarnation(store, created)];
                        traced.extend(stated(store, at));
                        traced
                    }
                    Word::NextStart => [vec![crashed(4)], start(store, after, at, after)].concat(),
                    Word::SameStart => start(store, after, at, after),
                }
            }
        }
    }
}

/// Check 13 compares the target with the log the learner had under the leader, on every
/// history of up to four steps. The leader leads term 2 and its round's target is index 2.
/// The learner starts in term 1 or 2 with an empty log, as a split's right half does: its
/// creation is all that says which store it is. A step takes it to a later term, moves its log,
/// or restarts it with any term and log its disk can hold. Or its store ends, removed or
/// refused, and the next step puts another one in its place, at any term and from any floor.
/// The trace says what happened, or a crash has cut it.
///
/// The rule is asked of the history itself, each store as the terms and logs it went through,
/// and the fold of the events. A learner passes if its last store is, or ended, at the leader's
/// term or an earlier one with the target in its log. It passes too if one of its stores had the
/// target when it was last at the leader's term, whatever came after that: a leader of that term
/// may have heard it say so. Every other learner fails. Some of them did hold the target once,
/// at no later term than the leader's.
// D-216
#[test]
fn check_13_agrees_with_the_learners_own_history_on_every_short_one() {
    let round = [
        (
            1,
            TraceEvent::RaftLearnerRound {
                range: A,
                learner: 4,
                from_index: 0,
                to_index: 2,
                ticks: 1,
                caught_up: true,
            },
        ),
        (1, joint(1, A, &[1, 2, 4])),
    ];
    let mut open: Vec<_> = [1, 2]
        .map(|term| {
            let learner = Learner {
                stores: vec![(0, vec![(term, 0)])],
                ended: None,
            };
            let events = vec![
                (1, leader(1, A, 2)),
                (4, at_incarnation(1, created(A, &[1, 2, 3], 0, 0))),
                (4, role(4, A, term, "follower")),
            ];
            (learner, events, Vec::new())
        })
        .into();
    let (mut histories, mut failed, mut held_once) = (0, 0, 0);
    let (mut cut_after, mut grown_after) = (0, 0);
    while let Some((learner, events, taken)) = open.pop() {
        let (_, term, entries) = learner.last();
        let answered = learner.stores.iter().any(|(_, went)| {
            let last = went.iter().rfind(|(term, _)| *term == 2);
            last.is_some_and(|(_, entries)| *entries >= 2)
        });
        let passes = (term <= 2 && entries >= 2) || answered;
        let verdict = incoming_verdict(&[events.as_slice(), round.as_slice()].concat());
        assert_eq!(verdict.is_ok(), passes, "{taken:?}: {verdict:?}");

        let mut states = learner.stores.iter().flat_map(|(_, went)| went);
        let once = states.any(|(term, entries)| *term <= 2 && *entries >= 2);
        assert!(once || !passes, "{taken:?}");
        histories += 1;
        failed += usize::from(!passes);
        held_once += usize::from(once && !passes);
        // Where the log the learner has now would have answered otherwise.
        cut_after += usize::from(passes && entries < 2);
        grown_after += usize::from(!passes && entries >= 2);
        if taken.len() == 4 {
            continue;
        }
        for step in learner.steps() {
            let mut learner = learner.clone();
            let traced = learner.take(step);
            let mut events = events.clone();
            events.extend(traced.into_iter().map(|event| (4, event)));
            open.push((learner, events, [taken.as_slice(), &[step]].concat()));
        }
    }
    assert_eq!((histories, failed, held_once), (71_502, 47_422, 11_664));
    assert_eq!((cut_after, grown_after), (5_166, 10_464));
}

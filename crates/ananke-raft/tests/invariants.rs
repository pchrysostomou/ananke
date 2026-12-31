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

use std::collections::BTreeSet;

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
        kept: None,
    }
}

fn refused(server: u64) -> TraceEvent {
    TraceEvent::RaftRefused {
        server,
        reason: "a table the manifest names is gone".to_owned(),
    }
}

/// `server`'s answer to `candidate`, which asked for its vote in `term`, or, for `pre`,
/// for its pre-vote.
fn voted(
    server: u64,
    range: u64,
    term: u64,
    candidate: u64,
    granted: bool,
    pre: bool,
) -> TraceEvent {
    TraceEvent::RaftVote {
        server,
        range,
        term,
        candidate,
        granted,
        pre,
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

// --- A store that a re-seed built counts later than the store its server lost ---

/// The start of #348's trace. Every log ends at index 1. Server 1 leads term 1 and appends its
/// entry 2. Server 2 is elected in term 2 with server 3's vote, and commits its own entry 2
/// with it. Then server 3 loses its store.
// D-212
fn a_voter_lost_after_its_vote() -> Vec<TraceEvent> {
    vec![
        role(1, B, 1, "leader"),
        leader(1, B, 1),
        append(1, B, 1, 1, 0xa1),
        append(2, B, 1, 1, 0xa1),
        append(3, B, 1, 1, 0xa1),
        commit(1, B, 1, 1),
        append(1, B, 2, 1, 0xa2),
        role(2, B, 2, "leader"),
        leader(2, B, 2),
        append(2, B, 2, 2, 0xb2),
        append(3, B, 2, 2, 0xb2),
        commit(2, B, 2, 2),
        refused(3),
    ]
}

/// The store that server 1 gives server 3 back in term 1: its prefix as a snapshot, then
/// server 1's own entry 2.
// D-212
fn reseeded_by_server_1() -> Vec<TraceEvent> {
    vec![
        TraceEvent::RaftSnapshot {
            server: 3,
            range: B,
            last_index: 1,
            last_term: 1,
            taken: false,
        },
        append(3, B, 2, 1, 0xa2),
    ]
}

/// The verdict of every check, with the commit check as it was before D-212.
// D-212
fn counting_servers(events: &[TraceEvent]) -> Result<(), String> {
    let mut checker = invariants::Checker::new(SERVERS).counting_servers();
    checker.extend(events);
    checker.verdict()
}

/// A deposed leader commits through the voter that it re-seeded. Its entry is durable on two
/// servers of three. It is short of a majority all the same: the store that voted for the
/// next leader is gone, and the one that answers was built later. The check that counts
/// servers sees nothing wrong.
// D-212
#[test]
fn a_reseeded_follower_counts_for_nothing_before_an_entry_of_after_its_loss_is_committed() {
    let mut events = a_voter_lost_after_its_vote();
    events.extend(reseeded_by_server_1());
    invariants::commit_majority(&events, SERVERS).unwrap();
    events.push(commit(1, B, 1, 2));
    assert_eq!(
        invariants::commit_majority(&events, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 2 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its first was lost"
    );
    counting_servers(&events).unwrap();
}

/// The same where the voter had compacted the new leader's entry before its store went, and
/// where the new leader has. What a store compacted was committed, but not by the leader that
/// commits here, so the entries are compared and not taken as the same one.
// D-212
#[test]
fn a_replicas_own_snapshot_does_not_vouch_for_another_leaders_entry() {
    let taken = |server| TraceEvent::RaftSnapshot {
        server,
        range: B,
        last_index: 2,
        last_term: 2,
        taken: true,
    };
    for by in [2, 3] {
        let mut events = a_voter_lost_after_its_vote();
        let lost = events.pop();
        events.push(taken(by));
        events.extend(lost);
        events.extend(reseeded_by_server_1());
        events.push(commit(1, B, 1, 2));
        assert_eq!(
            invariants::commit_majority(&events, SERVERS).unwrap_err(),
            "commit majority: leader 1 committed index 2 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its first was lost",
            "compacted by server {by}"
        );
        counting_servers(&events).unwrap();
    }
}

/// The follower counts once its leader has committed, without it, an entry made after the
/// loss. It does not count for that entry itself.
// D-212
#[test]
fn a_reseeded_follower_counts_once_an_entry_of_after_its_loss_is_committed_without_it() {
    let before = [
        role(1, B, 1, "leader"),
        leader(1, B, 1),
        append(1, B, 1, 1, 0xa1),
        append(2, B, 1, 1, 0xa1),
        append(3, B, 1, 1, 0xa1),
        commit(1, B, 1, 1),
        refused(3),
        // Made after the loss.
        append(1, B, 2, 1, 0xf2),
    ];
    let reseeded = [
        TraceEvent::RaftSnapshot {
            server: 3,
            range: B,
            last_index: 1,
            last_term: 1,
            taken: false,
        },
        append(3, B, 2, 1, 0xf2),
        commit(1, B, 1, 2),
    ];
    // On servers 1 and 3 it is not enough.
    let mut short = before.to_vec();
    short.extend(reseeded.iter().cloned());
    assert_eq!(
        invariants::commit_majority(&short, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 2 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its first was lost"
    );
    // On servers 1 and 2 it is, and from there on server 3 counts.
    let mut events = before.to_vec();
    events.push(append(2, B, 2, 1, 0xf2));
    events.extend(reseeded);
    events.extend([
        append(1, B, 3, 1, 0xa3),
        append(3, B, 3, 1, 0xa3),
        commit(1, B, 1, 3),
    ]);
    invariants::commit_majority(&events, SERVERS).unwrap();
}

/// An entry that the leader appended before the loss clears nobody, though it is of the
/// leader's own term and is committed after the loss: a candidate that has the lost store's
/// vote may hold it. Entry 2 is such a one, and servers 1 and 2 commit it. Entry 3 is younger
/// than the loss, and only servers 1 and 3 hold it.
// D-212
#[test]
fn an_entry_of_before_the_loss_clears_nobody() {
    let mut events = vec![
        role(1, B, 1, "leader"),
        leader(1, B, 1),
        append(1, B, 1, 1, 0xa1),
        append(2, B, 1, 1, 0xa1),
        append(3, B, 1, 1, 0xa1),
        commit(1, B, 1, 1),
        append(1, B, 2, 1, 0xa2),
        refused(3),
        append(1, B, 3, 1, 0xf3),
        append(2, B, 2, 1, 0xa2),
        commit(1, B, 1, 2),
        TraceEvent::RaftSnapshot {
            server: 3,
            range: B,
            last_index: 2,
            last_term: 1,
            taken: false,
        },
        append(3, B, 3, 1, 0xf3),
    ];
    invariants::commit_majority(&events, SERVERS).unwrap();
    events.push(commit(1, B, 1, 3));
    assert_eq!(
        invariants::commit_majority(&events, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 3 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its first was lost"
    );
}

/// A leader that takes office again starts a new count of what is younger than the loss. In
/// term 1 its first entry after the loss is entry 4. Server 2 leads term 2 and takes entries 2
/// to 4 back from it. In term 3 the first is entry 3, and with that one committed server 3
/// counts for entry 4. A check that remembered the entry of term 1 would call this sound run a
/// violation.
// D-212
#[test]
fn a_leader_in_office_again_clears_the_loss_with_the_first_entry_of_its_new_term() {
    let events = [
        role(1, B, 1, "leader"),
        leader(1, B, 1),
        append(1, B, 1, 1, 0xa1),
        append(2, B, 1, 1, 0xa1),
        append(3, B, 1, 1, 0xa1),
        commit(1, B, 1, 1),
        append(1, B, 2, 1, 0xa2),
        append(1, B, 3, 1, 0xa3),
        refused(3),
        append(1, B, 4, 1, 0xf4),
        role(2, B, 2, "leader"),
        leader(2, B, 2),
        append(2, B, 2, 2, 0xb2),
        role(1, B, 2, "follower"),
        truncate(1, B, 2),
        append(1, B, 2, 2, 0xb2),
        role(1, B, 3, "leader"),
        leader(1, B, 3),
        append(1, B, 3, 3, 0xc3),
        role(2, B, 3, "follower"),
        append(2, B, 3, 3, 0xc3),
        commit(1, B, 3, 3),
        append(1, B, 4, 3, 0xc4),
        TraceEvent::RaftSnapshot {
            server: 3,
            range: B,
            last_index: 3,
            last_term: 3,
            taken: false,
        },
        append(3, B, 4, 3, 0xc4),
        commit(1, B, 3, 4),
    ];
    check(&events).unwrap();
    invariants::commit_majority(&events, SERVERS).unwrap();
}

/// What the lost store held stays counted. Its answer was on the way when the store went, and
/// the leader commits after the node has made the replica anew, with nothing in it. A check
/// that asked what each log holds at the commit would call this sound run a violation.
// D-212
#[test]
fn what_a_lost_store_had_acknowledged_stays_counted() {
    let events = [
        (1, role(1, B, 1, "leader")),
        (1, leader(1, B, 1)),
        (1, append(1, B, 1, 1, 0xa1)),
        (3, append(3, B, 1, 1, 0xa1)),
        (1, commit(1, B, 1, 1)),
        (1, append(1, B, 2, 1, 0xa2)),
        (3, append(3, B, 2, 1, 0xa2)),
        (3, refused(3)),
        (3, created(B, &[1, 2, 3], 0, 0)),
        (1, commit(1, B, 1, 2)),
    ];
    commit_majority_on(&events).unwrap();
}

/// The commit check over records that name their node.
// D-212
fn commit_majority_on(events: &[(u64, TraceEvent)]) -> Result<(), String> {
    invariants::commit_majority(
        events
            .iter()
            .map(|(node, event)| Traced::new(Some(*node), event)),
        SERVERS,
    )
}

/// A follower that counts again loses its rebuilt store too, with an answer on the way. What
/// that store held stays counted: no store after the first ever voted.
// D-212
#[test]
fn what_a_rebuilt_store_had_acknowledged_stays_counted_at_its_own_loss() {
    let empty = || (3, created(B, &[1, 2, 3], 0, 0));
    let mut events = vec![
        (1, role(1, B, 1, "leader")),
        (1, leader(1, B, 1)),
        (1, append(1, B, 1, 1, 0xa1)),
        (2, append(2, B, 1, 1, 0xa1)),
        (1, commit(1, B, 1, 1)),
        (3, append(3, B, 1, 1, 0xa1)),
        (3, refused(3)),
        empty(),
        (1, append(1, B, 2, 1, 0xf2)),
        (2, append(2, B, 2, 1, 0xf2)),
        (1, commit(1, B, 1, 2)),
        (3, append(3, B, 1, 1, 0xa1)),
        (3, append(3, B, 2, 1, 0xf2)),
        (1, append(1, B, 3, 1, 0xa3)),
        (3, append(3, B, 3, 1, 0xa3)),
        (3, refused(3)),
        empty(),
        (1, commit(1, B, 1, 3)),
    ];
    commit_majority_on(&events).unwrap();
    // Entry 4 it had acknowledged in none of its lives.
    events.extend([(1, append(1, B, 4, 1, 0xa4)), (1, commit(1, B, 1, 4))]);
    assert_eq!(
        commit_majority_on(&events).unwrap_err(),
        "commit majority: leader 1 committed index 4 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3]"
    );
}

/// An entry of after the loss clears the follower for the leaders of its term and of later
/// ones. For an older leader that is still in office it does not: the lost store may have
/// voted in between. Written by hand in a way that no run is, to keep it short: server 4 goes
/// back to term 1. With servers that keep their terms it takes seven of them and three lost
/// stores.
// D-212
#[test]
fn a_later_leaders_entry_does_not_clear_a_follower_for_an_older_leader() {
    let mut events = vec![created(B, &[1, 2, 3, 4, 5], 0, 0)];
    events.extend(a_voter_lost_after_its_vote());
    // Server 2's commit of index 2 is on two servers of five here, so it is left out.
    events.retain(|event| !matches!(event, TraceEvent::RaftCommit { server: 2, .. }));
    events.extend([
        // Server 2 commits an entry of after the loss with servers 4 and 5.
        append(2, B, 3, 2, 0xb3),
        append(4, B, 1, 1, 0xa1),
        append(4, B, 2, 2, 0xb2),
        append(4, B, 3, 2, 0xb3),
        append(5, B, 1, 1, 0xa1),
        append(5, B, 2, 2, 0xb2),
        append(5, B, 3, 2, 0xb3),
        commit(2, B, 2, 3),
    ]);
    invariants::commit_majority(&events, SERVERS).unwrap();
    events.extend(reseeded_by_server_1());
    events.extend([
        truncate(4, B, 2),
        append(4, B, 2, 1, 0xa2),
        commit(1, B, 1, 2),
    ]);
    assert_eq!(
        invariants::commit_majority(&events, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 2 of group 3 (term 1) in term 1 with it durable on [1, 4] of voters [1, 2, 3, 4, 5], and on [3] only in a store built after its first was lost"
    );
}

/// A server that lost its store before it held anything of the group lost no vote of it. Its
/// replica of the group came later, on the engine that the re-seed built, and is quarantined
/// from its start. It counts at once, and it still does after that engine is lost too. A
/// check that remembers the server and not the replica calls this sound run a violation.
// D-212
#[test]
fn a_replica_that_came_after_its_servers_loss_counts_at_once() {
    let mut events = vec![
        // Server 3 holds group A and not B when its store goes.
        (3, append(3, A, 1, 1, 0xaa)),
        (3, refused(3)),
        (1, role(1, B, 1, "leader")),
        (1, leader(1, B, 1)),
        (1, append(1, B, 1, 1, 0xa1)),
        (3, created(B, &[1, 2, 3], 0, 0)),
        (3, append(3, B, 1, 1, 0xa1)),
        (1, commit(1, B, 1, 1)),
    ];
    commit_majority_on(&events).unwrap();
    events.extend([
        (1, append(1, B, 2, 1, 0xa2)),
        (3, append(3, B, 2, 1, 0xa2)),
        (3, refused(3)),
        (3, created(B, &[1, 2, 3], 0, 0)),
        (1, commit(1, B, 1, 2)),
        (1, append(1, B, 3, 1, 0xa3)),
        (3, append(3, B, 1, 1, 0xa1)),
        (3, append(3, B, 2, 1, 0xa2)),
        (3, append(3, B, 3, 1, 0xa3)),
        (1, commit(1, B, 1, 3)),
    ]);
    commit_majority_on(&events).unwrap();
}

/// And a store that was lost with an empty log had still voted. Server 3 votes for server 2 in
/// term 2 before it holds anything of the group, loses its store, and is given its log by the
/// leader of term 1. A check that looks for a lost log finds none and lets the commit pass.
// D-212
#[test]
fn a_store_that_was_lost_with_an_empty_log_may_have_voted() {
    let mut events = vec![
        role(1, B, 1, "leader"),
        leader(1, B, 1),
        append(1, B, 1, 1, 0xa1),
        voted(3, B, 2, 2, true, false),
        refused(3),
        append(3, B, 1, 1, 0xa1),
        commit(1, B, 1, 1),
    ];
    assert_eq!(
        invariants::commit_majority(&events, SERVERS).unwrap_err(),
        "commit majority: leader 1 committed index 1 of group 3 (term 1) in term 1 with it durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its first was lost"
    );
    // A pre-vote is no vote, and one that was refused is none either.
    for (granted, pre) in [(true, true), (false, false)] {
        events[3] = voted(3, B, 2, 2, granted, pre);
        invariants::commit_majority(&events, SERVERS).unwrap();
    }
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

/// The leader that traces it takes on a change to `voters` in `term`.
fn accepted(range: u64, voters: &[u64], term: u64) -> TraceEvent {
    TraceEvent::RaftChangeAccepted {
        range,
        voters: voters.to_vec(),
        applied: 0,
        term,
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

/// What check 13 says with both its questions, and what it says for a caller that knows the
/// answers that were delivered, which here are none. That leaves out the strict question. What
/// the second names, the first names in the same words.
// D-216
fn with_and_without_the_strict_question(events: &[(u64, TraceEvent)]) -> [Result<(), String>; 2] {
    let both = incoming_verdict(events);
    let mut checker = invariants::Checker::for_membership(SERVERS, 10).with_deliveries();
    checker.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    let without = checker.verdict();
    assert_eq!(checker.incoming_voters(), without);
    if without.is_err() {
        assert_eq!(both, without);
    }
    [both, without]
}

/// What check 13 says of a joint entry that takes on a learner after a round to index 7.
// D-216
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Says {
    /// Both questions pass it.
    Passes,
    /// The strict question alone names it: a store of the learner took the target, and the
    /// learner's own log does not hold it now.
    Lost,
    /// It is named with the strict question left out too: no store that counts took the target.
    Short,
}

fn says([both, without]: [Result<(), String>; 2]) -> Says {
    let lost = "when the learner's own log no longer held its round target 7";
    let short = "before the learner's log reached its round target 7";
    match (both, without) {
        (Ok(()), Ok(())) => Says::Passes,
        (Err(why), Ok(())) if why.ends_with(lost) => Says::Lost,
        (Err(why), Err(_)) if why.ends_with(short) => Says::Short,
        other => panic!("{other:?}"),
    }
}

#[test]
fn each_incoming_voter_needs_a_short_round_in_this_group_and_leader_term() {
    let initial = [
        (1, leader(1, A, 3)),
        (1, accepted(A, &[1, 2, 4], 3)),
        (4, append(4, A, 7, 3, 5)),
    ];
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
    // The new voter holds an entry of the later term, so only the round is of the wrong term.
    let new_term = [
        initial.as_slice(),
        &[
            good.clone(),
            (1, leader(1, A, 4)),
            (4, append(4, A, 8, 4, 6)),
            change.clone(),
        ],
    ]
    .concat();
    assert!(
        incoming_verdict(&new_term)
            .unwrap_err()
            .ends_with("without a completed catch-up round")
    );
    let extra = [initial.as_slice(), &[good, (1, joint(1, A, &[1, 2, 4, 5]))]].concat();
    assert!(incoming_verdict(&extra).unwrap_err().contains("added 5"));
}

#[test]
fn an_incoming_voters_round_is_confirmed_by_its_live_log_or_snapshot_floor() {
    let initial = [
        (1, leader(1, A, 3)),
        (1, accepted(A, &[1, 2, 4], 3)),
        (1, learner_round(A, 4, 1, true)),
    ];
    let change = (1, joint(1, A, &[1, 2, 4]));
    for (node, range, index, last_term, passes) in [
        (4, A, 7, 3, true),
        (4, A, 8, 3, true),
        (4, A, 6, 3, false),
        (4, A, 7, 2, false),
        (5, A, 7, 3, false),
        (4, B, 7, 3, false),
    ] {
        let floor = TraceEvent::RaftSnapshot {
            server: node,
            range,
            last_index: index,
            last_term,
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

/// A round is evidence for the change that its leader has under way, and for no other (D-216).
/// Leader 1 leads term 3 of range A throughout, and learner 4 holds its entry at the target.
// D-216
#[test]
fn a_round_counts_for_the_change_that_its_leader_accepted_last() {
    let takes = accepted(A, &[1, 2, 4], 3);
    let round = learner_round(A, 4, 1, true);
    let entry = |index| (4, append(4, A, index, 3, index));
    let verdict = |middle: &[(u64, TraceEvent)]| {
        let mut events = vec![(1, leader(1, A, 3))];
        events.extend_from_slice(middle);
        events.push((1, joint(1, A, &[1, 2, 4])));
        incoming_verdict(&events)
    };
    let accepts = |event: &TraceEvent| (1, event.clone());
    let without = "without a completed catch-up round";
    let before = "before the learner's log reached its round target 7";
    for (what, fails, middle) in [
        (
            "the leader accepted no change",
            Some(without),
            vec![entry(7), (1, round.clone())],
        ),
        (
            "another server accepted it",
            Some(without),
            vec![(2, takes.clone()), entry(7), (1, round.clone())],
        ),
        (
            "the leader accepted it in another range",
            Some(without),
            vec![
                accepts(&accepted(B, &[1, 2, 4], 3)),
                entry(7),
                (1, round.clone()),
            ],
        ),
        (
            "the leader accepted it in a term that it no longer leads",
            Some(without),
            vec![
                accepts(&accepted(A, &[1, 2, 4], 2)),
                entry(7),
                (1, round.clone()),
            ],
        ),
        (
            "the leader accepted the same change in an earlier term too",
            None,
            vec![
                (1, leader(1, A, 2)),
                accepts(&accepted(A, &[1, 2, 4], 2)),
                (1, leader(1, A, 3)),
                accepts(&takes),
                entry(7),
                (1, round.clone()),
            ],
        ),
        (
            "the round ended while the server led no term",
            Some(without),
            vec![
                accepts(&takes),
                entry(7),
                (1, role(1, A, 3, "follower")),
                (1, round.clone()),
                (1, leader(1, A, 3)),
            ],
        ),
        (
            "the round ended before the change was accepted",
            Some(without),
            vec![entry(7), (1, round.clone()), accepts(&takes)],
        ),
        (
            "the round ended in another change of the term",
            Some(without),
            vec![
                accepts(&accepted(A, &[1, 4, 5], 3)),
                entry(7),
                (1, round.clone()),
                accepts(&takes),
                entry(8),
            ],
        ),
        (
            "the learner took the entry in another change of the term",
            Some(before),
            vec![
                accepts(&accepted(A, &[1, 4, 5], 3)),
                entry(7),
                accepts(&takes),
                (1, round.clone()),
            ],
        ),
        (
            "the same request came again, which changes nothing",
            None,
            vec![
                accepts(&takes),
                entry(7),
                (1, round.clone()),
                accepts(&takes),
            ],
        ),
    ] {
        let verdict = verdict(&middle);
        match fails {
            None => assert_eq!(verdict, Ok(()), "{what}"),
            Some(why) => assert!(verdict.is_err_and(|said| said.ends_with(why)), "{what}"),
        }
    }
}

// Check 13 compares what the learner took into its log from the leader (D-216).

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

fn installed(server: u64, range: u64, last_index: u64, last_term: u64) -> TraceEvent {
    TraceEvent::RaftSnapshot {
        server,
        range,
        last_index,
        last_term,
        taken: false,
    }
}

/// `server` leads, and an answer tells it that `follower` runs on another store than the one it
/// heard last.
fn heard(server: u64, range: u64, follower: u64, incarnation: u64) -> TraceEvent {
    TraceEvent::RaftProgressReset {
        server,
        range,
        follower,
        incarnation,
    }
}

/// What other replicas than learner 4's of range A trace: node 3's of A, with what happens to
/// the whole of node 3, and node 4's own of range B. And two changes that are not the leader's:
/// its own of range B, and a later leader's of A. And three words of another store that are not
/// the leader's of learner 4 in A.
fn of_other_replicas() -> Vec<(u64, TraceEvent)> {
    let mut events = vec![
        (3, crashed(3)),
        (3, refused(3)),
        (1, accepted(B, &[1, 2, 4], 2)),
        (3, accepted(A, &[1, 2, 4], 3)),
        (1, heard(1, A, 3, 9)),
        (1, heard(1, B, 4, 9)),
        (3, heard(3, A, 4, 9)),
    ];
    for (node, range) in [(3, A), (4, B)] {
        events.push((node, append(node, range, 20, 2, 0xb8)));
        events.push((node, truncate(node, range, 1)));
        events.push((node, installed(node, range, 9, 2)));
        for term in [1, 3] {
            events.push((node, role(node, range, term, "follower")));
            events.push((node, at_incarnation(9, recovered(node, range, term))));
        }
        events.push((node, at_incarnation(9, created(range, &[1, 2, 3], 9, 2))));
        events.push((node, removed(range)));
    }
    events
}

/// The verdict on leader 1's joint entry in term 2, which takes on learner 4 after a round to
/// index 7. Node 4 traced `before` when the leader accepted the change, and `since` when the
/// round ended. The leader's own word of another store is its record there ([`heard`]). The
/// verdict is the same with each record of another replica put in at each place.
fn joined(before: &[TraceEvent], since: &[TraceEvent]) -> Says {
    let verdict = |middle: &[(u64, TraceEvent)]| {
        let mut events = vec![(1, leader(1, A, 2))];
        events.extend_from_slice(middle);
        events.push((1, learner_round(A, 4, 1, true)));
        events.push((1, joint(1, A, &[1, 2, 4])));
        with_and_without_the_strict_question(&events)
    };
    let mut middle: Vec<_> = before.iter().map(|event| (4, event.clone())).collect();
    middle.push((1, accepted(A, &[1, 2, 4], 2)));
    middle.extend(since.iter().map(|event| {
        let of_the_leader = matches!(event, TraceEvent::RaftProgressReset { .. });
        (if of_the_leader { 1 } else { 4 }, event.clone())
    }));
    let alone = verdict(&middle);
    for other in of_other_replicas() {
        for place in 0..=middle.len() {
            let mut beside = middle.clone();
            beside.insert(place, other.clone());
            assert_eq!(
                verdict(&beside),
                alone,
                "{other:?} at {place} of {middle:?}"
            );
        }
    }
    says(alone)
}

/// #354, seed 822 of the run that found it. Node 3 leads range A in term 1, cut off from
/// nodes 1 and 2. Learner 4 holds node 3's entries through the round's target and answers.
/// Then it hears node 1's term 2 and cuts its log, as Raft asks. Node 3 hears the answer
/// last, ends the round and appends its joint entry. Every server was correct. The strict
/// question names the entry all the same, so a scenario that can come to this leaves it out.
// D-216
#[test]
fn a_cut_under_a_later_term_says_nothing_against_the_leader_that_heard_the_answer() {
    let events = [
        (3, leader(3, A, 1)),
        (3, accepted(A, &[1, 3, 4], 1)),
        (4, role(4, A, 1, "follower")),
        (4, append(4, A, 6, 1, 0xa6)),
        (4, append(4, A, 7, 1, 0xa7)),
        (4, role(4, A, 2, "follower")),
        (4, truncate(4, A, 7)),
        (3, learner_round(A, 4, 9, true)),
        (3, joint(3, A, &[1, 3, 4])),
    ];
    assert_eq!(
        says(with_and_without_the_strict_question(&events)),
        Says::Lost
    );

    // The check says that it compared the log of a learner that had gone on.
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    let judged = |voters, gone_on| invariants::IncomingJudged {
        voters,
        gone_on,
        answers: 0,
    };
    assert_eq!(checker.incoming_judged(), judged(1, 1));
    // With the answer first there is nothing to look back for.
    let mut first = events.to_vec();
    let answered: Vec<_> = first.drain(7..).collect();
    first.splice(5..5, answered);
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(first.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    assert_eq!(checker.incoming_voters(), Ok(()));
    assert_eq!(checker.incoming_judged(), judged(1, 0));
    // A checker that does not ask check 13 judged nothing.
    let mut unasked = invariants::Checker::new(SERVERS);
    unasked.extend(events.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    assert_eq!(unasked.incoming_judged(), judged(0, 0));
}

/// An answer of server `from` in term `term`, on the store at `incarnation`.
// D-237
fn answer(from: u64, term: u64, incarnation: u64) -> invariants::Answer {
    invariants::Answer {
        group: A,
        from,
        term,
        incarnation,
    }
}

/// Leader 1 of term 2 takes on learner 4 after a round to index 7. The store of 4 that took the
/// leader's entry there is gone since, and `answers` were delivered in that order. Whether the
/// check names the joint entry by them, and never without them.
// D-237
fn joined_on_a_lost_store(answers: &[(u64, invariants::Answer)]) -> bool {
    let before = [
        (1, leader(1, A, 2)),
        (4, at_incarnation(5, created(A, &[1, 2, 3], 3, 1))),
        (4, removed(A)),
        (1, accepted(A, &[1, 2, 4], 2)),
        (4, at_incarnation(6, created(A, &[1, 2, 3], 3, 1))),
        (4, append(4, A, 7, 2, 0xa7)),
        (4, removed(A)),
        (4, at_incarnation(7, created(A, &[1, 2, 3], 3, 1))),
    ];
    let after = [
        (1, learner_round(A, 4, 1, true)),
        (1, joint(1, A, &[1, 2, 4])),
    ];
    let mut checker = invariants::Checker::for_membership(SERVERS, 10).with_deliveries();
    checker.extend(before.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    for (to, answer) in answers {
        checker.delivered(*to, *answer);
    }
    checker.extend(after.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    let whole: Vec<_> = before.into_iter().chain(after).collect();
    assert_eq!(
        says(with_and_without_the_strict_question(&whole)),
        Says::Lost,
        "by the leader's word alone the entry passes"
    );
    match checker.incoming_voters() {
        Ok(()) => false,
        Err(why) => {
            let had = "though it had the learner's answer that the store which reached its round \
                       target 7 was gone";
            assert!(why.ends_with(had), "{why}");
            true
        }
    }
}

/// One case for each line of the rule on the answers that were delivered. Store 6 of learner 4
/// took the target and is gone. Store 5 was there before it, and store 7 is there now.
// D-237
#[test]
fn check_13_goes_by_the_answers_that_were_delivered_to_the_leader() {
    for (what, expected, answers) in [
        ("none came", false, vec![]),
        (
            "the store that took the target answered",
            false,
            vec![(1, answer(4, 2, 6))],
        ),
        ("an earlier one did", false, vec![(1, answer(4, 2, 5))]),
        ("the later one did", true, vec![(1, answer(4, 2, 7))]),
        (
            "the later one did, and an answer of the lost one came behind it",
            true,
            vec![(1, answer(4, 2, 7)), (1, answer(4, 2, 6))],
        ),
        (
            "4 said that it has no store",
            true,
            vec![(1, answer(4, 2, 0))],
        ),
        (
            "that came late, and the store that took the target answered after it",
            false,
            vec![(1, answer(4, 2, 0)), (1, answer(4, 2, 6))],
        ),
        (
            "it was in another term",
            false,
            vec![(1, answer(4, 1, 7)), (1, answer(4, 3, 7))],
        ),
        ("it was another server's", false, vec![(1, answer(3, 2, 7))]),
        (
            "it went to a node that does not lead",
            false,
            vec![(2, answer(4, 2, 7))],
        ),
    ] {
        assert_eq!(joined_on_a_lost_store(&answers), expected, "{what}");
    }
}

/// An answer that 4 has no store counts for nothing once the leader accepts another change: its
/// record of a learner begins anew there. And the check says how many answers it was given.
// D-237
#[test]
fn an_answer_from_before_the_change_says_nothing_of_it() {
    let before = [
        (1, leader(1, A, 2)),
        (4, at_incarnation(6, created(A, &[1, 2, 3], 3, 1))),
    ];
    let after = [
        (1, accepted(A, &[1, 2, 4], 2)),
        (4, append(4, A, 7, 2, 0xa7)),
        (4, removed(A)),
        (1, learner_round(A, 4, 1, true)),
        (1, joint(1, A, &[1, 2, 4])),
    ];
    let mut checker = invariants::Checker::for_membership(SERVERS, 10).with_deliveries();
    checker.extend(before.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    checker.delivered(1, answer(4, 2, 0));
    checker.extend(after.iter().map(|(node, e)| Traced::new(Some(*node), e)));
    assert_eq!(checker.incoming_voters(), Ok(()));
    assert_eq!(checker.incoming_judged().answers, 1);
}

/// One trace for each line of the rule, by what learner 4 did before the leader of term 2
/// accepted the change, and what it did from there until the leader ended its round at 7.
// D-216
#[test]
fn check_13_reads_the_log_the_learner_had_in_the_leaders_term() {
    let term = |term| role(4, A, term, "follower");
    let entry = |index| append(4, A, index, 2, 0xa0 + index);
    let older = |index| append(4, A, index, 1, 0xb0 + index);
    let cut = |from| truncate(4, A, from);
    let born = |floor| created(A, &[1, 2, 3], floor, 2);
    let restated = |at| [recovered(4, A, at), term(at)];
    let installed = |last_index, last_term| installed(4, A, last_index, last_term);
    for (what, expected, learner) in [
        (
            "it went on to a later term, whose leader cut its log",
            Says::Lost,
            vec![term(2), entry(7), term(3), cut(7)],
        ),
        (
            "only its log under a later term reached the target",
            Says::Short,
            vec![term(2), entry(6), term(3), entry(7)],
        ),
        (
            "the leader's own term cut its log",
            Says::Short,
            vec![term(2), entry(7), cut(7)],
        ),
        (
            "the leader's own term cut its log, and it went on after that",
            Says::Short,
            vec![term(2), entry(7), cut(7), term(3)],
        ),
        (
            "it is still at an earlier term, and its log holds the target",
            Says::Passes,
            vec![term(1), entry(7)],
        ),
        (
            "its log reaches the target with entries of another leader",
            Says::Short,
            vec![term(2), older(7)],
        ),
        (
            "it is at an earlier term, and its log reaches the target with that term's entries",
            Says::Short,
            vec![term(1), older(7)],
        ),
        (
            "it went from an earlier term to a later one, and never answered this leader",
            Says::Short,
            vec![term(1), older(7), term(3)],
        ),
        (
            "its start said the later term and nothing after it, and then that term cut its log",
            Says::Lost,
            vec![term(2), entry(7), crashed(4), recovered(4, A, 3), cut(7)],
        ),
        (
            "a crash cut the later term and its cut from the trace",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "a second crash cut the restatement of that",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), cut(7), crashed(4), cut(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "its log reached the target only on the disk that restated the later term",
            Says::Short,
            [
                vec![term(2), entry(6), crashed(4), entry(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it lost the target at a crash and is still at the leader's term",
            Says::Short,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "its node lost the store that had answered, and has another",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "both stores left the leader's term, the first with the longer log",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
                vec![term(3)],
            ]
            .concat(),
        ),
        (
            "the lost store never reached the target, and its successor did later",
            Says::Short,
            [
                vec![term(2), entry(6), crashed(4), refused(4), born(0)],
                restated(3).to_vec(),
                vec![entry(7)],
            ]
            .concat(),
        ),
        (
            "the lost store reached the target in an earlier term",
            Says::Short,
            [
                vec![term(1), older(7), crashed(4), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "its node refused its store at a start with no crash before it",
            Says::Lost,
            [
                vec![term(2), entry(7), refused(4), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "a second crash cut the restatement, and the start after it refused the store",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), cut(7), crashed(4)],
                vec![refused(4), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "only its log under a later term reached the target, and then its store was refused",
            Says::Short,
            vec![term(2), entry(6), term(3), entry(7), crashed(4), refused(4)],
        ),
        (
            "a snapshot took its log to the target, and it went on to a later term",
            Says::Passes,
            vec![term(2), installed(7, 2), term(3)],
        ),
        (
            "a snapshot below the target left the rest of its log",
            Says::Passes,
            vec![term(2), entry(7), installed(6, 2)],
        ),
        (
            "the snapshot that took its log to the target ends in another leader's entry",
            Says::Short,
            vec![term(2), installed(7, 1)],
        ),
        (
            "a snapshot made its store at the target",
            Says::Passes,
            [vec![born(7)], restated(2).to_vec()].concat(),
        ),
        (
            "it took entries after the target",
            Says::Passes,
            vec![term(2), entry(7), entry(8)],
        ),
        (
            "it was cut behind the target",
            Says::Passes,
            vec![term(2), entry(7), entry(8), cut(8)],
        ),
        (
            "it was removed after its answer and made again past the target, in a later term",
            Says::Passes,
            [
                vec![term(2), entry(7), removed(A), born(9)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it was removed after its answer and made again short of the target",
            Says::Lost,
            [
                vec![term(2), entry(7), removed(A), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "it was removed after its answer, and a crash cut its next creation from the trace",
            Says::Passes,
            [
                vec![term(2), entry(7), removed(A), crashed(4)],
                restated(2).to_vec(),
            ]
            .concat(),
        ),
        (
            "it was removed short of the target and made again past it, in a later term",
            Says::Short,
            [
                vec![term(2), entry(6), removed(A), born(7)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "only its log under a later term reached the target, and then it was removed",
            Says::Short,
            vec![term(2), entry(6), term(3), entry(7), removed(A)],
        ),
        (
            "a crash cut the removal from the trace",
            Says::Lost,
            [
                vec![term(2), entry(7), crashed(4), born(0)],
                restated(3).to_vec(),
            ]
            .concat(),
        ),
        (
            "crashes cut the removal and the creation after it, and it is at the same term again",
            Says::Lost,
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
            Says::Lost,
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
            Says::Short,
            [
                vec![term(2), entry(7), crashed(4), cut(7)],
                restated(2).to_vec(),
                vec![term(3)],
            ]
            .concat(),
        ),
        (
            "its store is the same one after a crash, and has lost the target",
            Says::Short,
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
        assert_eq!(joined(&[], &learner), expected, "{what}");
    }
    // What it did before the leader accepted the change, and what it did since.
    let lost = [crashed(4), refused(4), born(0)];
    for (what, expected, before, since) in [
        (
            "it was removed before the change, and the store that is there holds nothing (D-196)",
            Says::Short,
            [
                vec![term(2), entry(7), removed(A), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
            vec![],
        ),
        (
            "its store was refused before the change",
            Says::Short,
            [vec![term(2), entry(7)], lost.to_vec(), restated(2).to_vec()].concat(),
            vec![],
        ),
        (
            "it was removed since, and had taken nothing in since the change began",
            Says::Short,
            vec![term(2), entry(7)],
            [vec![removed(A), born(0)], restated(2).to_vec()].concat(),
        ),
        (
            "the target is an entry from before the change",
            Says::Short,
            vec![term(2), entry(7)],
            vec![],
        ),
        (
            "it had gone on to a later term before the change",
            Says::Short,
            vec![term(2), entry(7), term(3)],
            vec![],
        ),
        (
            "it was down as the change began, and what it held then was another store's",
            Says::Short,
            vec![term(2), entry(7), crashed(4)],
            [vec![born(0)], restated(2).to_vec()].concat(),
        ),
        (
            "the replayed log keeps the floor of a store that was lost",
            Says::Short,
            vec![term(2), installed(7, 2), crashed(4), refused(4)],
            vec![cut(1), at_incarnation(3, recovered(4, A, 2)), term(2)],
        ),
        (
            "it held the leader's log below the target, and took the rest since",
            Says::Passes,
            vec![term(2), entry(6)],
            vec![entry(7)],
        ),
        (
            "it started again since, and its disk holds the target",
            Says::Passes,
            vec![term(2), entry(7), crashed(4)],
            [vec![cut(8), entry(7)], restated(2).to_vec()].concat(),
        ),
        (
            "another store took the target since",
            Says::Passes,
            [
                vec![term(2), entry(6), removed(A), born(0)],
                restated(2).to_vec(),
            ]
            .concat(),
            vec![entry(7)],
        ),
    ] {
        assert_eq!(joined(&before, &since), expected, "{what}");
    }
}

/// What a store held counts until the leader hears a later one. Learner 4 has up to three
/// stores, one after the other, at the incarnations 1 to 3 or at 9 and then 2, and it answers with 0
/// while it has none. Such an answer can come late, and it takes nothing from a store that the leader hears
/// after it. Each trace is what the stores did since the leader of term 2 accepted the change,
/// with what the leader heard of them, until it ended its round at 7.
// D-216
#[test]
fn check_13_counts_what_a_store_held_until_the_leader_hears_a_later_one() {
    let store = |which| {
        vec![
            at_incarnation(which, created(A, &[1, 2, 3], 0, 0)),
            role(4, A, 2, "follower"),
        ]
    };
    let to = |index| vec![append(4, A, index, 2, 0xa0 + index)];
    let lost = || vec![refused(4)];
    let hears = |which| vec![heard(1, A, 4, which)];
    // A crash cuts the end of a store from the trace, and the next start states this one, empty.
    let stated = |which| {
        vec![
            crashed(4),
            truncate(4, A, 1),
            at_incarnation(which, recovered(4, A, 2)),
            role(4, A, 2, "follower"),
        ]
    };
    let gone_on = || vec![role(4, A, 3, "follower"), truncate(4, A, 7)];
    for (what, expected, since) in [
        (
            "the store that held the target is lost, and the leader has not heard of it",
            Says::Lost,
            vec![store(1), to(7), lost(), store(2)],
        ),
        (
            "the leader has heard the next store, which is empty",
            Says::Short,
            vec![store(1), to(7), lost(), store(2), hears(2)],
        ),
        (
            "the leader has heard that there is no store",
            Says::Short,
            vec![store(1), to(7), lost(), hears(0)],
        ),
        (
            "it has heard so last, and there is another store by now, which is empty",
            Says::Short,
            vec![store(1), to(7), lost(), hears(0), store(2)],
        ),
        (
            "another store by now, which took the target",
            Says::Passes,
            vec![store(1), to(7), lost(), hears(0), store(2), to(7)],
        ),
        (
            "the answer that there is no store comes late, behind that of the store that is there",
            Says::Passes,
            vec![store(1), to(7), hears(0)],
        ),
        // The trace is the same if the store was removed, a crash cut its removal from the trace, and
        // the node came back without it. Then the answer is not late, and the check cannot tell.
        (
            "it comes late, and the node of the store is down",
            Says::Passes,
            vec![store(1), to(7), vec![crashed(4)], hears(0)],
        ),
        (
            "it comes late, and the store that the leader hears after it is lost by then",
            Says::Passes,
            vec![store(1), to(7), lost(), hears(0), hears(1)],
        ),
        (
            "it comes between the answers of two stores, and the later one was empty",
            Says::Short,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                hears(2),
                hears(0),
                hears(1),
            ],
        ),
        (
            "the next store's answer comes behind it, and that store is empty",
            Says::Short,
            vec![store(1), to(7), lost(), hears(0), store(2), hears(2)],
        ),
        (
            "the next store held the target when the leader heard it",
            Says::Passes,
            vec![store(1), to(7), lost(), store(2), to(7), hears(2)],
        ),
        (
            "the next store took the target after that",
            Says::Passes,
            vec![store(1), to(7), lost(), store(2), hears(2), to(7)],
        ),
        (
            "the next store took the target after that, and went on to a later term",
            Says::Lost,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                hears(2),
                to(7),
                gone_on(),
            ],
        ),
        (
            "an answer of the first store comes behind the next one's",
            Says::Short,
            vec![store(1), to(7), lost(), store(2), hears(2), hears(1)],
        ),
        // A number is a random draw, so which store came later is not in it.
        (
            "the later store has the lower number, and it is empty",
            Says::Short,
            vec![store(9), to(7), lost(), store(2), hears(2)],
        ),
        (
            "the later store has the lower number, and an answer of the first one comes behind it",
            Says::Short,
            vec![store(9), to(7), lost(), store(2), hears(2), hears(9)],
        ),
        (
            "the later store has the lower number, and took the target",
            Says::Passes,
            vec![store(9), to(7), lost(), store(2), to(7), hears(2)],
        ),
        (
            "the store that the leader has heard held the target, and is lost since",
            Says::Lost,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                lost(),
                store(3),
                hears(2),
            ],
        ),
        (
            "the store that the leader has heard is lost since, and only the one before it held \
             the target",
            Says::Short,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                lost(),
                store(3),
                hears(2),
            ],
        ),
        (
            "an answer of the first store says nothing against the second",
            Says::Lost,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                lost(),
                store(3),
                hears(1),
            ],
        ),
        (
            "an answer of the first store comes while the node of the second is down",
            Says::Passes,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                vec![crashed(4)],
                hears(1),
            ],
        ),
        (
            "the node refused another store before it had named it, and the first one's answer \
             comes late",
            Says::Lost,
            vec![store(1), to(7), lost(), lost(), store(2), hears(1)],
        ),
        (
            "a crash cut the loss of the first store from the trace, and the leader has heard the \
             next one",
            Says::Short,
            vec![store(1), to(7), stated(2), hears(2)],
        ),
        (
            "a crash cut the loss of the first store from the trace, and its answer comes late",
            Says::Lost,
            vec![store(1), to(7), stated(2), hears(1)],
        ),
    ] {
        assert_eq!(joined(&[], &since.concat()), expected, "{what}");
    }

    // The leader's record of a learner begins anew with each change. What it heard before that,
    // with no change under way or during an earlier one, says nothing of the stores since.
    let since = [store(1), to(7), lost()].concat();
    assert_eq!(joined(&hears(0), &since), Says::Passes);
    let mut events = vec![
        (1, leader(1, A, 2)),
        (1, accepted(A, &[1, 3, 4], 2)),
        (1, heard(1, A, 4, 0)),
        (1, accepted(A, &[1, 2, 4], 2)),
    ];
    events.extend(since.into_iter().map(|event| (4, event)));
    events.push((1, learner_round(A, 4, 1, true)));
    events.push((1, joint(1, A, &[1, 2, 4])));
    assert_eq!(incoming_verdict(&events), Ok(()));

    // Another leader's word, and the word of another range, say nothing of what this leader has
    // heard. Each has a change under way there: server 3 in term 3, and this leader in range B.
    let held = [store(1), to(7), lost(), store(2)].concat();
    for (other, range, term) in [(3, A, 3), (1, B, 2)] {
        for word in [0, 2] {
            let mut events = vec![
                (1, leader(1, A, 2)),
                (1, accepted(A, &[1, 2, 4], 2)),
                (other, accepted(range, &[1, 2, 4], term)),
            ];
            events.extend(held.iter().map(|event| (4, event.clone())));
            events.push((other, heard(other, range, 4, word)));
            events.push((1, learner_round(A, 4, 1, true)));
            events.push((1, joint(1, A, &[1, 2, 4])));
            // Its next store holds nothing, so the strict question names it.
            assert_eq!(
                says(with_and_without_the_strict_question(&events)),
                Says::Lost,
                "server {other}, range {range}, word {word}"
            );
        }
    }
}

/// A log in the enumeration below: the term of each entry, from index 1 on.
type Entries = Vec<u64>;

/// A step in the enumeration below.
#[derive(Clone, Debug)]
enum Step {
    /// The leader accepts the change.
    Accepted,
    /// The learner goes on to this term.
    Term(u64),
    /// Its log grows, or is cut, to these entries.
    Log(Entries),
    /// It crashes and restates this term and these entries: what its disk held, which a crash
    /// can leave ahead of the trace.
    Restart(u64, Entries),
    /// Its store ends.
    Ends(End),
    /// Another store takes its place, at this term, made by a snapshot of these entries.
    Made(u64, Entries, Word),
    /// The leader hears this store, which is not the one that it heard last. With 0 it hears
    /// that the server has no store.
    Heard(u64),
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

/// Learner 4 as it is and not as its trace says, with what the leader of term 2 can have heard
/// from it.
#[derive(Clone)]
struct Learner {
    /// Which store it has: 1 is the first.
    store: u64,
    /// How many entries that store's snapshot stands for.
    floor: usize,
    /// How far the floor goes that the trace shows: that of the last store which had one, until a
    /// creation says another.
    shown: usize,
    term: u64,
    log: Entries,
    /// How many of the entries at the front of the log the store took before the change was
    /// accepted, and has not stated since.
    old: usize,
    /// The longest snapshot that made one of its stores. Snapshots hold what the group has
    /// committed, so no two of them differ.
    made: Entries,
    /// How the store ended, if it did.
    ended: Option<End>,
    accepted: bool,
    /// The stores that are at a later term now, or gone, and held the leader's entry at the
    /// target to their last moment under the leader. They took it since the change was accepted,
    /// and the leader has heard no later store.
    answered: BTreeSet<u64>,
    /// The store that the leader has heard last, or 0.
    heard: u64,
    /// The leader has heard last that there is no store, and has accepted no change since.
    no_store: bool,
}

impl Learner {
    /// Whether the store that is there holds the leader's entry at index 2, took it since the
    /// change was accepted, and is at no later term than the leader's.
    fn holds(&self) -> bool {
        self.ended.is_none() && self.term <= 2 && self.old < 2 && self.log.get(1) == Some(&2)
    }

    /// Whether the leader can have heard, from a store of it, that the store holds its entry at
    /// index 2, and has heard no later store. If it has heard last that there is none, only the
    /// store that is there counts, as far as the trace can say.
    fn has_answered(&self) -> bool {
        let there = matches!(self.ended, None | Some(End::RemovedUnsaid));
        let counts = |store: &u64| !self.no_store || there && *store == self.store;
        self.holds() || self.answered.iter().any(counts)
    }

    /// Every longer or shorter log that the store can come to have at `term`, up to 2 entries.
    /// A leader sends entries of its own term and older ones, and terms never fall along a log.
    fn logs(&self, term: u64) -> Vec<Entries> {
        let cut = (self.floor..self.log.len()).map(|n| self.log[..n].to_vec());
        let mut logs: Vec<Entries> = cut.collect();
        for of in term.saturating_sub(1).max(1)..=term {
            if self.log.last().is_none_or(|last| *last <= of) {
                for n in self.log.len() + 1..=2 {
                    let mut grown = self.log.clone();
                    grown.resize(n, of);
                    logs.push(grown);
                }
            }
        }
        logs
    }

    /// Every step it can take, with terms up to 3 and logs of up to 2 entries. An answer of a
    /// store can reach the leader at any time after the store was made. So can an answer from
    /// before the first store, when the server had none.
    fn steps(&self) -> Vec<Step> {
        let mut steps = Vec::new();
        if !self.accepted {
            steps.push(Step::Accepted);
        }
        let others = (0..=self.store).filter(|store| *store != self.heard);
        steps.extend(others.map(Step::Heard));
        let Some(ended) = self.ended else {
            steps.extend((self.term + 1..=3).map(Step::Term));
            steps.extend(self.logs(self.term).into_iter().map(Step::Log));
            for at in self.term..=3 {
                steps.push(Step::Restart(at, self.log.clone()));
                let other = self.logs(at).into_iter();
                steps.extend(other.map(|log| Step::Restart(at, log)));
            }
            let ends = [
                End::Removed,
                End::RemovedUnsaid,
                End::Refused,
                End::RefusedLive,
            ];
            steps.extend(ends.map(Step::Ends));
            return steps;
        };
        let refused = matches!(ended, End::Refused | End::RefusedLive);
        for at in 1..=3_u64 {
            let mut made = vec![vec![]];
            for of in 1..=at.min(2) {
                made.extend([vec![of], vec![of, of]]);
            }
            if at > 1 {
                made.push(vec![1, 2]);
            }
            made.retain(|log| log.iter().zip(&self.made).all(|(of, had)| of == had));
            for log in made {
                steps.push(Step::Made(at, log.clone(), Word::Creation));
                // An install has made the store, so it has a snapshot.
                if !log.is_empty() {
                    steps.push(Step::Made(at, log.clone(), Word::NextStart));
                }
                if refused {
                    steps.push(Step::Made(at, log, Word::SameStart));
                }
            }
        }
        steps
    }

    /// What node 4 traces of its replica at a start.
    fn start(&self) -> Vec<TraceEvent> {
        let mut start = vec![truncate(4, A, self.log.len() as u64 + 1)];
        if self.floor > 0 {
            let last = self.log[self.floor - 1];
            start.push(installed(4, A, self.floor as u64, last));
        }
        start.extend(self.appends(self.floor));
        start.extend(self.stated());
        start
    }

    /// The appends of the entries after the first `from`.
    fn appends(&self, from: usize) -> Vec<TraceEvent> {
        let after = self.log.iter().zip(1..).skip(from);
        let append = |(of, index): (&u64, u64)| append(4, A, index, *of, 10 * index + of);
        after.map(append).collect()
    }

    fn stated(&self) -> [TraceEvent; 2] {
        let recovered = at_incarnation(self.store, recovered(4, A, self.term));
        [recovered, role(4, A, self.term, "follower")]
    }

    /// Takes `step`, and answers with what node 4 traces of it.
    fn take(&mut self, step: Step) -> Vec<TraceEvent> {
        let held = self.holds();
        match step {
            Step::Accepted => {
                self.accepted = true;
                self.no_store = false;
                self.answered.clear();
                self.old = self.log.len();
                vec![]
            }
            Step::Heard(store) => {
                self.heard = store;
                self.no_store = store == 0;
                self.answered.retain(|of| *of >= store);
                vec![]
            }
            Step::Term(later) => {
                self.term = later;
                self.answered
                    .extend((held && later > 2).then_some(self.store));
                vec![role(4, A, later, "follower")]
            }
            Step::Log(log) => {
                let had = std::mem::replace(&mut self.log, log);
                self.old = self.old.min(self.log.len());
                if self.log.len() > had.len() {
                    return self.appends(had.len());
                }
                vec![truncate(4, A, self.log.len() as u64 + 1)]
            }
            Step::Restart(at, log) => {
                self.answered.extend((held && at > 2).then_some(self.store));
                (self.term, self.log, self.old) = (at, log, 0);
                [vec![crashed(4)], self.start()].concat()
            }
            Step::Ends(end) => {
                self.answered.extend(held.then_some(self.store));
                self.ended = Some(end);
                match end {
                    End::Removed => vec![removed(A)],
                    End::RemovedUnsaid => vec![crashed(4)],
                    End::Refused => vec![crashed(4), refused(4)],
                    End::RefusedLive => vec![refused(4)],
                }
            }
            Step::Made(at, log, word) => {
                let made = std::mem::take(&mut self.made);
                *self = Self {
                    made: if log.len() > made.len() {
                        log.clone()
                    } else {
                        made
                    },
                    store: self.store + 1,
                    floor: log.len(),
                    shown: if log.is_empty() && !matches!(word, Word::Creation) {
                        self.shown
                    } else {
                        log.len()
                    },
                    term: at,
                    log,
                    old: 0,
                    ended: None,
                    answered: std::mem::take(&mut self.answered),
                    ..*self
                };
                match word {
                    Word::Creation => {
                        let last = self.log.last().copied().unwrap_or(0);
                        let created = created(A, &[1, 2, 3], self.log.len() as u64, last);
                        let mut traced = vec![at_incarnation(self.store, created)];
                        traced.extend(self.stated());
                        traced
                    }
                    Word::NextStart => [vec![crashed(4)], self.start()].concat(),
                    Word::SameStart => self.start(),
                }
            }
        }
    }
}

/// Check 13 agrees with what the leader can have heard, on every short history of a learner.
/// The leader leads term 2 throughout, and it ends its round, whose target is index 2, at the
/// history's end. The learner starts in term 1 or 2 with an empty log, as a split's right half
/// does: its creation is all that says which store it is. A step takes it to a later term, moves
/// its log, or restarts it with any term and log its disk can hold. Or its store ends, removed
/// or refused, and the next step puts another one in its place, at any term and from any
/// snapshot. The trace says what happened, or a crash has cut it. The leader accepts the change
/// before the first step or after any of them. It has heard the first store before all of this,
/// and it can hear each other one, one again that is gone, and at any time that there is none.
///
/// The rule is asked of the history itself, and the fold of the events. The leader's entry at
/// the target is one of its own term. The learner passes if a store of it held that entry at the
/// last moment at which it was at no later term than the leader's, and had taken it, or stated it
/// at a start, since the leader accepted the change, and the leader has heard no later store.
/// If it has heard last that there is none, that store has to be the one that is there. Every
/// other learner fails. So does each one whose leader has accepted no change.
///
/// The strict question fails more of them: those whose log has no entry at the target, as the
/// trace shows it at the end. The trace keeps the log of a store that has ended until it shows
/// the next one, and its floor until it shows another.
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
                store: 1,
                floor: 0,
                shown: 0,
                term,
                log: vec![],
                old: 0,
                made: vec![],
                ended: None,
                accepted: false,
                answered: BTreeSet::new(),
                heard: 1,
                no_store: false,
            };
            let events = vec![
                (1, leader(1, A, 2)),
                (4, at_incarnation(1, created(A, &[1, 2, 3], 0, 0))),
                (4, role(4, A, term, "follower")),
            ];
            (learner, events, Vec::new(), (false, false))
        })
        .into();
    let (mut histories, mut failed, mut cut_after, mut grown_after) = (0, 0, 0, 0);
    let (mut before_alone, mut heard_since, mut strict_alone) = (0, 0, 0);
    while let Some((learner, events, taken, (had, known))) = open.pop() {
        let passes = learner.accepted && learner.has_answered();
        let events_of_all = [events.as_slice(), round.as_slice()].concat();
        let [both, without] = with_and_without_the_strict_question(&events_of_all);
        assert_eq!(without.is_ok(), passes, "{taken:?}: {without:?}");
        let there = learner.log.len().max(learner.shown) >= 2;
        assert_eq!(both.is_ok(), passes && there, "{taken:?}: {both:?}");

        let long = learner.ended.is_none() && learner.log.len() >= 2;
        histories += 1;
        failed += usize::from(!passes);
        // Where the log that the learner has now would have answered otherwise.
        cut_after += usize::from(passes && !long);
        // Where the strict question alone names the entry.
        strict_alone += usize::from(passes && !there);
        grown_after += usize::from(!passes && long);
        // Where the target was reached only before the change (D-196).
        before_alone += usize::from(!passes && had);
        // Where it was reached since, and the leader knows that the store is gone.
        heard_since += usize::from(!passes && known);
        let first = learner.accepted && matches!(taken.first(), Some(Step::Accepted));
        if taken.len() == if first { 5 } else { 4 } {
            continue;
        }
        for step in learner.steps() {
            let mut learner = learner.clone();
            let accepts = matches!(step, Step::Accepted);
            // A history whose leader accepts nothing has nothing more to say.
            if taken.len() == 3 && !learner.accepted && !accepts {
                continue;
            }
            let answered = learner.has_answered();
            let had = had || accepts && answered;
            let mut events = events.clone();
            if accepts {
                events.push((1, accepted(A, &[1, 2, 4], 2)));
            }
            let hears = matches!(step, Step::Heard(_));
            if let Step::Heard(store) = step {
                events.push((1, heard(1, A, 4, store)));
            }
            let taken = [taken.as_slice(), std::slice::from_ref(&step)].concat();
            events.extend(learner.take(step).into_iter().map(|event| (4, event)));
            let known = known || learner.accepted && hears && answered && !learner.has_answered();
            open.push((learner, events, taken, (had, known)));
        }
    }
    assert_eq!(
        (
            histories,
            failed,
            cut_after,
            grown_after,
            before_alone,
            heard_since,
            strict_alone
        ),
        (292_884, 247_998, 14_751, 84_161, 4_288, 1_230, 8_042)
    );
}

// --- A server that lost its store votes no more ---

/// What a server gave before it lost its store stands, and what it refuses afterwards is
/// right. Another server's votes are its own affair, and so is a term that another one leads
/// with an old vote of the lost store.
// D-212
#[test]
fn votes_from_before_the_loss_and_refusals_after_it_are_no_violation() {
    invariants::no_vote_after_a_loss(&[
        voted(3, A, 1, 2, true, true),
        voted(3, A, 1, 2, true, false),
        refused(3),
        leader(2, A, 1),
        voted(3, A, 2, 1, false, true),
        voted(3, A, 2, 1, false, false),
        voted(1, A, 2, 2, true, true),
        voted(1, A, 2, 2, true, false),
        leader(2, A, 2),
        role(3, A, 2, "follower"),
    ])
    .unwrap();
}

/// A vote after the loss is a violation, and so is a pre-vote, in every group on the server:
/// one store holds them all. The verdict is on the first of them.
// D-212
#[test]
fn a_vote_or_a_pre_vote_after_the_loss_is_a_violation_in_any_group() {
    for (range, pre, what) in [
        (A, false, "vote"),
        (B, false, "vote"),
        (B, true, "pre-vote"),
    ] {
        assert_eq!(
            invariants::no_vote_after_a_loss(&[
                voted(3, A, 4, 2, true, false),
                refused(3),
                refused(1),
                voted(3, range, 5, 2, true, pre),
                voted(1, range, 6, 2, true, false),
            ])
            .unwrap_err(),
            format!(
                "a lost store: server 3 lost its store and then gave server 2 its {what} in term 5 of group {range}"
            )
        );
    }
}

/// And so is a term that the server leads after its loss, with the votes of the others.
// D-212
#[test]
fn a_server_that_leads_after_its_loss_is_a_violation() {
    assert_eq!(
        invariants::no_vote_after_a_loss(&[
            leader(3, A, 1),
            refused(3),
            voted(1, A, 2, 3, true, false),
            voted(2, A, 2, 3, true, false),
            leader(3, A, 2),
        ])
        .unwrap_err(),
        "a lost store: server 3 lost its store and then led term 2 of group 2"
    );
}

// --- A re-seeded store is told once that its loss is settled ---

fn told(server: u64, range: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftReseedSettled {
        server,
        range,
        term,
    }
}

/// Each store of a server is told on its own, and in each group. The server's next loss ends
/// what its stores were told, and a removal ends it for one replica.
// D-212
#[test]
fn every_rebuilt_store_is_told_once_in_every_group() {
    let events = [
        (3, refused(3)),
        (3, told(3, A, 1)),
        (3, told(3, B, 1)),
        (2, refused(2)),
        (2, told(2, A, 1)),
        (3, refused(3)),
        (3, told(3, A, 2)),
        (3, told(3, B, 1)),
        (3, removed(B)),
        (3, told(3, B, 4)),
    ];
    invariants::settled_once(
        events
            .iter()
            .map(|(node, event)| Traced::new(Some(*node), event)),
    )
    .unwrap();
}

/// A second word for one store says that the first was lost. Another server's loss, and a
/// removal on another node, end nothing here.
// D-212
#[test]
fn a_store_that_is_told_a_second_time_is_a_violation() {
    let events = [
        (3, refused(3)),
        (3, told(3, A, 1)),
        (2, refused(2)),
        (2, removed(A)),
        (3, told(3, A, 4)),
    ];
    assert_eq!(
        invariants::settled_once(
            events
                .iter()
                .map(|(node, event)| Traced::new(Some(*node), event))
        )
        .unwrap_err(),
        "a lost store: server 3 was told in term 1 that the loss of group 2 is settled, and \
         again in term 4 on the same store"
    );
}

/// Check 13 holds a leader to the change that it says it gave up. It is the one that the leader
/// has open. A joint entry after it needs an acceptance and a round of its own. And the leader
/// takes no answer of the silent server until it accepts a change that names it again.
// D-245: a change whose new server is silent is given up.
#[test]
fn a_change_that_is_given_up_is_open_and_stays_given_up() {
    let leads = leader(1, 9, 4);
    let given_up = |voters: &[u64]| TraceEvent::RaftChangeGivenUp {
        range: 9,
        voters: voters.to_vec(),
        silent: 4,
        term: 4,
    };
    let matched = TraceEvent::RaftMatchStarted {
        range: 9,
        follower: 4,
        incarnation: 1,
        matched: 7,
    };
    let of_1 = |events: &[&TraceEvent]| {
        let events: Vec<_> = events.iter().map(|&event| (1, event.clone())).collect();
        incoming_verdict(&events)
    };
    let asked = accepted(9, &[1, 2, 4], 4);
    let up = given_up(&[1, 2, 4]);
    assert_eq!(of_1(&[&leads, &asked, &up]), Ok(()));
    assert_eq!(of_1(&[&leads, &asked, &up, &asked, &matched]), Ok(()));

    let not_open = "that it had not accepted";
    let took = "after it had given up the change that was to add it";
    let no_round = "without a completed catch-up round";
    let round = learner_round(9, 4, 3, true);
    let joint = joint(1, 9, &[1, 2, 4]);
    for (events, why) in [
        (vec![&leads, &up], not_open),
        (vec![&leads, &asked, &given_up(&[1, 2, 5])], not_open),
        (vec![&leads, &asked, &up, &up], not_open),
        (vec![&leads, &asked, &up, &matched], took),
        (vec![&leads, &asked, &up, &round], took),
        (vec![&leads, &asked, &round, &up, &joint], no_round),
        (vec![&leads, &asked, &round, &up, &asked, &joint], no_round),
    ] {
        let said = of_1(&events).expect_err(why);
        assert!(said.contains(why), "{said}");
    }
}

/// What a leader gave up counts in the term in which it did. A leader that comes back in a later
/// term takes an answer of the server that was silent, also once it has given up a change there
/// for another one's silence. Of that other one it takes none.
// D-248
#[test]
fn what_a_leader_gave_up_in_an_older_term_is_forgotten_in_a_later_one() {
    let given_up = |silent: u64, term: u64| TraceEvent::RaftChangeGivenUp {
        range: 9,
        voters: vec![1, 2, silent],
        silent,
        term,
    };
    let matched = |follower: u64| TraceEvent::RaftMatchStarted {
        range: 9,
        follower,
        incarnation: 1,
        matched: 7,
    };
    let mut events = vec![
        (1, leader(1, 9, 4)),
        (1, accepted(9, &[1, 2, 4], 4)),
        (1, given_up(4, 4)),
        (1, leader(1, 9, 6)),
        (1, matched(4)),
    ];
    assert_eq!(incoming_verdict(&events), Ok(()));
    events.push((1, accepted(9, &[1, 2, 5], 6)));
    events.push((1, given_up(5, 6)));
    events.push((1, matched(4)));
    assert_eq!(incoming_verdict(&events), Ok(()));
    events.push((1, matched(5)));
    let said = incoming_verdict(&events).expect_err("the server is silent in this term");
    assert!(said.contains("took an answer of 5"), "{said}");
}

/// A change can be given up for the silence of a voter that it keeps (D-317). That one stays a follower, so the leader takes
/// its answers. Of a server that the change was to add it takes none, whoever was silent. A server that the change did not
/// ask for is none of both.
// D-317: each wait for a voter has an end.
#[test]
fn a_leader_takes_the_answers_of_a_voter_whose_silence_ended_a_change() {
    let run = |silent: u64, configured: &[u64], answers: u64| {
        let matched = TraceEvent::RaftMatchStarted {
            range: 9,
            follower: answers,
            incarnation: 1,
            matched: 7,
        };
        let given_up = TraceEvent::RaftChangeGivenUp {
            range: 9,
            voters: vec![1, 2, 5],
            silent,
            term: 4,
        };
        let config = TraceEvent::RaftConfig {
            server: 1,
            range: 9,
            index: 3,
            old: configured.to_vec(),
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        incoming_verdict(&[
            (1, config),
            (1, leader(1, 9, 4)),
            (1, accepted(9, &[1, 2, 5], 4)),
            (1, given_up),
            (1, matched),
        ])
    };
    assert_eq!(run(2, &[1, 2, 3], 2), Ok(()));
    assert_eq!(run(5, &[1, 5, 3], 5), Ok(()));
    assert_eq!(run(5, &[1, 2, 3], 2), Ok(()));
    // The leader is none of these voters, so the trace does not say who is in force at it.
    assert_eq!(run(5, &[7, 8, 9], 2), Ok(()));
    for (silent, configured, answers, words) in [
        (5, [1, 2, 3], 5, "took an answer of 5"),
        (2, [1, 3, 5], 2, "took an answer of 2"),
        // The change had server 5 to add too, and the leader forgets both.
        (2, [1, 2, 3], 5, "took an answer of 5"),
        (2, [1, 3, 4], 5, "took an answer of 5"),
        (
            3,
            [1, 2, 3],
            3,
            "for the silence of 3, which is none of them",
        ),
    ] {
        let said = run(silent, &configured, answers).expect_err(words);
        assert!(said.contains(words), "{said}");
    }
}

//! Joint-consensus membership changes against the pure core (RAFT.md §1, thesis
//! §4.3), no simulator: a handful of cores stepped by hand with messages delivered
//! in the order each scenario needs. The joint entry commits only with majorities
//! of both voter sets and an election while joint needs both; a leader outside
//! `C_new` drives the change but does not count itself and steps down once `C_new`
//! commits; one change is in flight at a time; a change is under way, for a split's
//! refusal, from its acceptance until `C_new` commits; a learner's first catch-up
//! round runs to a no-op the leader appends as it accepts the change, so an answer
//! sent before the acceptance ends no round, and a round is judged on what the
//! answer that ends it acknowledged (D-196); a truncation reverts the
//! configuration to the latest surviving entry; and the buggy variant that counts
//! one merged majority is shown breaking its rule at the core level, before the
//! simulator sees it (CLAUDE.md, the pair rule).

use std::collections::BTreeMap;

use ananke_env::{ApplyEffect, RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants};
use ananke_raft::invariants::{self, Checker, Traced};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

fn s(n: u64) -> ServerId {
    ServerId(n)
}

fn ids(ns: &[u64]) -> Vec<ServerId> {
    ns.iter().copied().map(ServerId).collect()
}

fn config(variants: impl Into<Variants>) -> RaftConfig {
    RaftConfig {
        election_ticks: (10, 20),
        heartbeat_ticks: 2,
        max_batch: 1,
        max_inflight: 8,
        variants: variants.into(),
        ..RaftConfig::default()
    }
}

/// Whether a message is an AppendEntries carrying a configuration entry.
fn carries_config(message: &Message) -> bool {
    matches!(message, Message::AppendEntries { entries, .. }
        if entries.iter().any(|e| matches!(e.payload, Payload::Config(_))))
}

/// Whether the link runs between the leader (server 1) and a learner (4 or 5).
fn learner_link(from: ServerId, to: ServerId) -> bool {
    (from == s(1) && (to == s(4) || to == s(5))) || ((from == s(4) || from == s(5)) && to == s(1))
}

/// A few cores, the messages in flight between them, and the trace they produced:
/// enough to drive a membership change step by step. Servers outside the initial
/// configuration start with [`Configuration::default`], no voters at all, the way
/// a fresh server waiting to be added does.
struct Group {
    cores: BTreeMap<ServerId, Raft>,
    inbox: Vec<(ServerId, ServerId, Message)>,
    events: Vec<TraceEvent>,
    /// The store incarnation each server's AppendEntries answers carry, stamped at
    /// the send (D-042). The harness numbers a server's stores 0, 1, ...: 0 for its
    /// first store, and the next number from each [`Group::reseed`]. A server
    /// numbers its first store 1 (`FIRST_INCARNATION`), but the core reads only
    /// whether the number changed (D-087), so the harness's numbers serve.
    incarnations: BTreeMap<ServerId, u64>,
}

impl Group {
    fn new(members: &[(u64, &[u64])], variant: Variant) -> Self {
        let cores = members
            .iter()
            .map(|&(id, voters)| {
                let membership = if voters.is_empty() {
                    Configuration::default()
                } else {
                    Configuration::of(&ids(voters))
                };
                (
                    s(id),
                    Raft::restore(
                        s(id),
                        membership,
                        config(variant),
                        id * 7919,
                        0,
                        None,
                        vec![],
                    ),
                )
            })
            .collect();
        Self {
            cores,
            inbox: Vec::new(),
            events: Vec::new(),
            incarnations: BTreeMap::new(),
        }
    }

    fn step(&mut self, id: ServerId, input: Input) -> Vec<Output> {
        let outputs = self.cores.get_mut(&id).expect("a member").step(input);
        for output in &outputs {
            match output {
                Output::Send { to, message } => {
                    let mut message = message.clone();
                    if let Message::AppendEntriesResponse { incarnation, .. } = &mut message {
                        *incarnation = self.incarnation(id);
                    }
                    self.inbox.push((id, *to, message));
                }
                Output::Trace(event) => self.events.push(event.clone()),
                _ => {}
            }
        }
        outputs
    }

    /// Gives `id` a new store, as a replica collected and later re-seeded starts on
    /// one (SHARD.md §8): an empty log, no configuration, and an incarnation of its
    /// own, which its answers carry from here (D-042). Nothing the old store held
    /// survives; what the old store sent and is still in flight stays in flight.
    fn reseed(&mut self, id: ServerId) {
        let config = self.cores[&id].config().clone();
        let fresh = Raft::restore(
            id,
            Configuration::default(),
            config,
            id.0 * 7919 + 1,
            0,
            None,
            vec![],
        );
        self.cores.insert(id, fresh);
        *self.incarnations.entry(id).or_insert(0) += 1;
    }

    /// The incarnation of `id`'s current store, as [`Group::incarnations`]
    /// numbers it: what its AppendEntries answers carry from here.
    fn incarnation(&self, id: ServerId) -> u64 {
        self.incarnations.get(&id).copied().unwrap_or(0)
    }

    /// The catch-up rounds the trace shows ending for `learner`: each round's
    /// `from_index`, `to_index` and whether it caught the learner up.
    fn rounds(&self, learner: u64) -> Vec<(Index, Index, bool)> {
        self.events
            .iter()
            .filter_map(|event| match event {
                TraceEvent::RaftLearnerRound {
                    learner: l,
                    from_index,
                    to_index,
                    caught_up,
                    ..
                } if *l == learner => Some((*from_index, *to_index, *caught_up)),
                _ => None,
            })
            .collect()
    }

    /// Drains the messages in flight once: those `allow` lets through are
    /// delivered, the rest stay in flight, held back for a later drain; the
    /// deliveries' own sends join the inbox behind them. Returns whether anything
    /// was delivered.
    fn deliver_where(&mut self, allow: &impl Fn(ServerId, ServerId, &Message) -> bool) -> bool {
        let batch = std::mem::take(&mut self.inbox);
        let mut delivered = false;
        let mut kept = Vec::new();
        for (from, to, message) in batch {
            if allow(from, to, &message) {
                delivered = true;
                self.step(
                    to,
                    Input::Message {
                        from,
                        message,
                        now: 0,
                    },
                );
            } else {
                kept.push((from, to, message));
            }
        }
        kept.append(&mut self.inbox);
        self.inbox = kept;
        delivered
    }

    /// Delivers until nothing `allow` lets through is in flight; what it holds
    /// back stays in flight.
    fn settle_where(&mut self, allow: impl Fn(ServerId, ServerId, &Message) -> bool) {
        while self.deliver_where(&allow) {}
    }

    /// Delivers every message in flight until nothing is.
    fn settle(&mut self) {
        self.settle_where(|_, _, _| true);
    }

    fn tick(&mut self, id: ServerId, ticks: u64) {
        for _ in 0..ticks {
            self.step(id, Input::Tick);
        }
    }

    /// Makes `id` the leader: the other voters' timers age past the minimum, then
    /// `id` is ticked until its election fires and settles.
    fn elect(&mut self, id: ServerId) {
        let min = self.cores[&id].config().election_ticks.0;
        let others: Vec<ServerId> = self.cores.keys().copied().filter(|&o| o != id).collect();
        for other in others {
            self.tick(other, min);
        }
        self.inbox.clear();
        for _ in 0..200 {
            self.tick(id, 1);
            self.settle();
            if self.cores[&id].role() == Role::Leader {
                return;
            }
        }
        panic!("{id} was not elected");
    }

    fn propose(&mut self, id: ServerId, command: &str) {
        self.step(id, Input::Propose(Bytes::from(command.to_owned())));
    }

    fn commit(&self, id: ServerId) -> Index {
        self.cores[&id].commit()
    }

    /// Deliver the apply task's acknowledgement after the group has committed.
    fn apply_committed(&mut self, id: ServerId) {
        self.step(id, Input::Applied(self.commit(id)));
    }

    fn membership(&self, id: ServerId) -> &Configuration {
        self.cores[&id].membership()
    }
}

/// Whether the outputs refuse the request.
fn rejected(outputs: &[Output]) -> bool {
    outputs.iter().any(|o| matches!(o, Output::Rejected { .. }))
}

/// Q23 gates even an idempotent change on applying the first entry of this term.
#[test]
fn membership_changes_wait_for_the_leaders_first_apply_in_its_term() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    let first = group.commit(s(1));
    assert_eq!(first, 1, "the current term's no-op has committed");
    assert_eq!(group.cores[&s(1)].applied(), 0);

    for requested in [ids(&[1, 2, 3]), ids(&[1, 2, 3, 4])] {
        let outputs = group.step(s(1), Input::Change(requested));
        assert!(
            rejected(&outputs),
            "membership request before the first apply"
        );
        assert!(!group.cores[&s(1)].changing());
        assert!(
            !group
                .events
                .iter()
                .any(|e| matches!(e, TraceEvent::RaftChangeAccepted { .. }))
        );
    }

    group.step(s(1), Input::Applied(first));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs));
    assert!(group.cores[&s(1)].changing());
    assert!(group.events.iter().any(|e| matches!(e,
        TraceEvent::RaftChangeAccepted { applied, voters, .. }
        if *applied == first && voters == &[1, 2, 3, 4]
    )));
}

/// A group of {1, 2, 3} with servers 4 and 5 waiting outside, its leader elected
/// and one command committed: the configuration in force plain and committed, with
/// no change asked yet.
fn before_the_change(variant: Variant) -> Group {
    let mut group = Group::new(
        &[
            (1, &[1, 2, 3]),
            (2, &[1, 2, 3]),
            (3, &[1, 2, 3]),
            (4, &[]),
            (5, &[]),
        ],
        variant,
    );
    group.elect(s(1));
    group.propose(s(1), "a");
    group.settle();
    assert_eq!(group.commit(s(1)), 2, "the no-op and the command committed");
    group.apply_committed(s(1));
    group
}

/// [`before_the_change`]'s group with the change to {1, 2, 3, 4, 5} accepted, the
/// learners caught up and the change's no-op committed — with the joint entry
/// itself held back in flight, so each test decides who receives it. On return the
/// joint entry is in force on the leader only, uncommitted, and everything below it
/// is committed.
fn grown_to_joint(variant: Variant) -> (Group, Index) {
    let mut group = before_the_change(variant);
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4, 5])));
    assert!(!rejected(&outputs), "the change was accepted");
    // Catch-up: the learners catch up to the no-op the leader appended as it
    // accepted the change, the voters take that no-op too, and the joint entry the
    // catch-up ends in is held back in flight (D-196).
    group.settle_where(|_, _, m| !carries_config(m));
    let joint = group.cores[&s(1)].membership_index();
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "the joint entry is in force on the leader"
    );
    // D-196: the change's no-op at 3 sits between the command and the joint entry.
    assert_eq!(
        joint, 4,
        "the joint entry follows the no-op, the command and the change's no-op"
    );
    assert_eq!(
        group.commit(s(1)),
        joint - 1,
        "the joint entry is uncommitted, the change's no-op under it committed"
    );
    (group, joint)
}

/// The joint entry needs majorities of BOTH voter sets to commit (thesis §4.3):
/// the leader with both learners is not a majority of `C_old`, the leader with one
/// old voter is not a majority of `C_new`, and one of each completes it, after
/// which the change drives itself to `C_new`.
#[test]
fn a_joint_entry_commits_only_with_majorities_of_both_voter_sets() {
    // Missing the old majority: the learners' acknowledgements alone.
    let (mut group, joint) = grown_to_joint(Variant::Correct);
    group.settle_where(|from, to, _| learner_link(from, to));
    assert_eq!(
        group.commit(s(1)),
        joint - 1,
        "leader, 4 and 5 are no majority of the old voters"
    );
    // Server 2 completes both majorities: 1 and 2 of the old set, 1, 2, 4 and 5
    // of the new.
    group.settle_where(|from, to, _| to == s(2) || (from == s(2) && to == s(1)));
    assert!(
        group.commit(s(1)) >= joint,
        "both majorities commit the joint entry"
    );
    group.settle();
    let leader = group.membership(s(1));
    assert_eq!(leader.new_voters, None, "the change completed");
    assert_eq!(leader.voters, ids(&[1, 2, 3, 4, 5]));
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();

    // Missing the new majority: an old-majority acknowledgement alone. The
    // learners acknowledged only the log below the joint entry, so the count for
    // it is servers 1 and 2: a majority of the old three, two of the new five.
    let (mut group, joint) = grown_to_joint(Variant::Correct);
    group.settle_where(|from, to, _| to == s(2) || (from == s(2) && to == s(1)));
    assert_eq!(
        group.commit(s(1)),
        joint - 1,
        "an old majority alone does not commit the joint entry"
    );
    group.settle();
    assert!(group.commit(s(1)) >= joint);
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// An election while joint needs majorities of both voter sets (thesis §4.3): a
/// candidate with both learners' grants waits, one old voter's grant completes
/// it; the buggy variant elects on the merged majority alone.
#[test]
fn an_election_while_joint_needs_majorities_of_both_voter_sets() {
    for variant in [Variant::Correct, Variant::SingleMajorityInJointConsensus] {
        let (mut group, joint) = grown_to_joint(variant);
        // The leader's sends reach everyone, so every server holds the joint
        // entry, uncommitted; the acknowledgements stay held back, and the old
        // leader then goes quiet.
        group.settle_where(|from, _, _| from == s(1));
        group.inbox.clear();
        for id in [2, 3, 4, 5] {
            assert!(
                group.membership(s(id)).new_voters.is_some(),
                "server {id} holds the joint entry"
            );
        }
        assert_eq!(group.commit(s(3)), joint - 1, "uncommitted everywhere");
        // Server 3 campaigns; grants come from the learners first.
        let min = group.cores[&s(3)].config().election_ticks.0;
        group.tick(s(3), 2 * min);
        group.inbox.clear();
        let term = group.cores[&s(3)].term();
        let pre_vote = |group: &mut Group, from: u64| {
            group.step(
                s(3),
                Input::Message {
                    from: s(from),
                    message: Message::PreVoteResponse {
                        term: term + 1,
                        granted: true,
                    },
                    now: 0,
                },
            );
        };
        let vote = |group: &mut Group, from: u64| {
            group.step(
                s(3),
                Input::Message {
                    from: s(from),
                    message: Message::RequestVoteResponse {
                        term: term + 1,
                        granted: true,
                    },
                    now: 0,
                },
            );
        };
        pre_vote(&mut group, 4);
        pre_vote(&mut group, 5);
        match variant {
            Variant::Correct => {
                assert_eq!(
                    group.cores[&s(3)].role(),
                    Role::PreCandidate,
                    "3, 4 and 5 are no majority of the old voters"
                );
                pre_vote(&mut group, 2);
                assert_eq!(group.cores[&s(3)].role(), Role::Candidate);
                group.inbox.clear();
                vote(&mut group, 4);
                vote(&mut group, 5);
                assert_eq!(
                    group.cores[&s(3)].role(),
                    Role::Candidate,
                    "votes from 3, 4 and 5 alone elect nobody while joint"
                );
                vote(&mut group, 2);
                assert_eq!(group.cores[&s(3)].role(), Role::Leader);
            }
            _ => {
                assert_eq!(
                    group.cores[&s(3)].role(),
                    Role::Candidate,
                    "the buggy variant counts 3, 4 and 5 as one merged majority"
                );
                group.inbox.clear();
                vote(&mut group, 4);
                vote(&mut group, 5);
                assert_eq!(
                    group.cores[&s(3)].role(),
                    Role::Leader,
                    "the buggy variant elects without an old-set majority"
                );
            }
        }
    }
}

/// The buggy variant commits the joint entry on one merged majority, without a
/// majority of the old voters, and the commit-majority fold over the trace
/// reports it; the correct core waits (the pair rule, at the core level).
#[test]
fn the_single_majority_variant_commits_without_an_old_majority_and_is_seen() {
    for variant in [Variant::Correct, Variant::SingleMajorityInJointConsensus] {
        let (mut group, joint) = grown_to_joint(variant);
        // Only the learners acknowledge the joint entry: 1, 4 and 5 are three of
        // the five merged voters but one of the three old ones.
        group.settle_where(|from, to, _| learner_link(from, to));
        let verdict = invariants::commit_majority(&group.events, 3);
        match variant {
            Variant::Correct => {
                assert_eq!(group.commit(s(1)), joint - 1, "no old majority, no commit");
                verdict.unwrap();
            }
            _ => {
                assert!(
                    group.commit(s(1)) >= joint,
                    "the buggy variant committed on the merged majority"
                );
                let violation = verdict.unwrap_err();
                assert!(violation.contains("commit majority"), "{violation}");
            }
        }
    }
}

/// A leader that is not in `C_new` drives the change, does not count itself for
/// the majorities that commit `C_new`, and steps down once it is committed
/// (thesis §4.3).
#[test]
fn a_leader_outside_c_new_steps_down_once_c_new_commits_and_does_not_count_itself() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[2, 3])));
    assert!(
        !rejected(&outputs),
        "a change that only removes is accepted"
    );
    let joint = group.cores[&s(1)].membership_index();
    assert!(group.membership(s(1)).new_voters.is_some());
    // Everything flows except `C_new` towards server 3: the joint entry commits
    // on both majorities, `C_new` follows and server 2 acknowledges it — but 2
    // alone is one voter of {2, 3}, and the leader does not count itself.
    let c_new = joint + 1;
    group.settle_where(|_, to, m| {
        !(to == s(3)
            && matches!(m, Message::AppendEntries { entries, .. }
                if entries.iter().any(|e| e.index >= c_new)))
    });
    assert!(group.commit(s(1)) >= joint, "the joint entry committed");
    assert_eq!(
        group.cores[&s(1)].membership_index(),
        c_new,
        "C_new was proposed once the joint entry committed"
    );
    assert_eq!(group.membership(s(1)).new_voters, None);
    assert_eq!(group.membership(s(1)).voters, ids(&[2, 3]));
    assert_eq!(
        group.commit(s(1)),
        c_new - 1,
        "2 alone is no majority of C_new, and the leader does not count itself"
    );
    assert_eq!(
        group.cores[&s(1)].role(),
        Role::Leader,
        "still driving the change"
    );
    // Server 3 completes C_new's majority; the leader steps down.
    group.settle();
    assert!(group.commit(s(1)) >= c_new, "C_new committed");
    assert_eq!(
        group.cores[&s(1)].role(),
        Role::Follower,
        "a leader outside C_new steps down once C_new is committed"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// One change is in flight at a time, the learner catch-up phase included: a
/// request for different voters is refused, one for the voters of the change
/// under way asks for what is already happening, and the next change is accepted
/// only once the last completed.
#[test]
fn one_change_is_in_flight_at_a_time() {
    let mut group = Group::new(
        &[
            (1, &[1, 2, 3]),
            (2, &[1, 2, 3]),
            (3, &[1, 2, 3]),
            (4, &[]),
            (5, &[]),
        ],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4, 5])));
    assert!(!rejected(&outputs), "the change was accepted");
    // Catch-up is under way: a different change is refused, the same one is not.
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(
        rejected(&outputs),
        "a different change while one is in flight"
    );
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4, 5])));
    assert!(!rejected(&outputs), "the change already under way");
    // The joint phase refuses a different change too.
    group.settle_where(|from, to, _| learner_link(from, to));
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "joint in force"
    );
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2])));
    assert!(rejected(&outputs), "a different change while joint");
    // The change completes; the next one is accepted, with nobody to catch up.
    group.settle();
    assert_eq!(group.membership(s(1)).voters, ids(&[1, 2, 3, 4, 5]));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3])));
    assert!(
        !rejected(&outputs),
        "the next change, once the last completed"
    );
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "joint at once: nobody to catch up"
    );
    // A change to the voters already in force asks for nothing and is not refused.
    group.settle();
    assert_eq!(group.membership(s(1)).voters, ids(&[1, 2, 3]));
    let before = group.cores[&s(1)].membership_index();
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3])));
    assert!(!rejected(&outputs));
    assert_eq!(
        group.cores[&s(1)].membership_index(),
        before,
        "nothing was proposed for a change to the voters in force"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// A change is under way, as `Raft::changing` reads it, from the moment the leader
/// accepts it until its `C_new` commits: while the learners catch up, before any
/// joint entry; while the joint configuration is in force; and while `C_new`,
/// appended once the joint entry committed, is uncommitted. Before the change, once
/// `C_new` commits, and while an ordinary command after that commit is in flight, the
/// configuration in force is plain and committed and no change is under way: what
/// counts is the latest configuration entry against the commit index, not the last
/// entry. It is what a leader refuses a split under (SHARD.md §5, Q23), where §5 asks
/// the configuration in force plain and committed. The group is built as
/// [`grown_to_joint`] builds it, from [`before_the_change`] through the change and the
/// learners' catch-up, read at each state on the way, and then carried on to `C_new`'s
/// commit and a command after it.
// D-155
#[test]
fn a_change_is_under_way_from_its_acceptance_until_its_c_new_commits() {
    let mut group = before_the_change(Variant::Correct);
    let changing = |group: &Group| group.cores[&s(1)].changing();
    // The leader's configuration in force, that configuration's index, the commit index
    // and the last index.
    let state = |group: &Group| {
        let leader = &group.cores[&s(1)];
        (
            leader.membership().clone(),
            leader.membership_index(),
            leader.commit(),
            leader.last_index(),
        )
    };
    let before = state(&group);
    assert_eq!(
        before,
        (Configuration::of(&ids(&[1, 2, 3])), 0, 2, 2),
        "the initial configuration, plain and committed"
    );
    assert!(!changing(&group), "no change asked, none under way");

    // Accepted: the learners catch up first, and the one entry appended for them is
    // the no-op at 3 their first round runs to (D-196), so the initial configuration,
    // with no new voters, is still in force.
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4, 5])));
    assert!(!rejected(&outputs), "the change was accepted");
    let (config, index, commit, _) = before.clone();
    assert_eq!(
        state(&group),
        (config, index, commit, 3),
        "the learners catch up before any joint entry: no new voters in force, and the \
         change's no-op appended at 3, uncommitted"
    );
    assert!(changing(&group), "a change catching its learners up");

    // The learners caught up, and the voters took the no-op, as `grown_to_joint` has
    // it: the joint entry is appended and in force on the leader, and held back in
    // flight.
    group.settle_where(|_, _, m| !carries_config(m));
    let (joint_config, joint, commit, last) = state(&group);
    assert!(
        joint_config.new_voters.is_some(),
        "the joint entry in force"
    );
    assert_eq!(
        (joint, commit, last),
        (4, 3, 4),
        "the joint entry at 4, the last, uncommitted, over the committed no-op"
    );
    assert!(changing(&group), "the joint configuration in force");

    // What is in flight goes once, the joint entry to every server; then everything
    // but a configuration entry. The acknowledgements commit the joint entry, and
    // `C_new`, which the leader appends on that commit, stays in flight.
    group.deliver_where(&|_, _, _| true);
    group.settle_where(|_, _, m| !carries_config(m));
    let plain = Configuration::of(&ids(&[1, 2, 3, 4, 5]));
    let c_new = joint + 1;
    assert_eq!(
        state(&group),
        (plain.clone(), c_new, joint, c_new),
        "the joint entry committed, and C_new appended after it, uncommitted"
    );
    assert!(
        changing(&group),
        "C_new appended and uncommitted: the change is still under way"
    );

    // `C_new` delivered: it commits, and the change is over.
    group.settle();
    assert_eq!(
        state(&group),
        (plain.clone(), c_new, c_new, c_new),
        "C_new committed"
    );
    assert!(
        !changing(&group),
        "plain and committed again: no change under way"
    );

    // An ordinary command after it, its acknowledgements held back in flight: the last
    // entry is uncommitted, and the configuration in force is still plain and committed.
    group.propose(s(1), "b");
    assert_eq!(
        state(&group),
        (plain, c_new, c_new, c_new + 1),
        "a command appended after C_new, uncommitted"
    );
    assert!(
        !changing(&group),
        "a command in flight after C_new committed: no change under way"
    );
    group.settle();
    assert_eq!(group.commit(s(1)), c_new + 1, "the command commits");
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// A learner's catch-up is measured in rounds against the election timeout
/// (thesis §4.2.1): the first round runs to the no-op the leader appended as it
/// accepted the change (D-196), a round longer than the minimum timeout starts
/// another from there to the leader's then-last index, and only a round within it
/// promotes.
#[test]
fn a_slow_catch_up_round_starts_another_and_a_fast_one_promotes() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    group.elect(s(1));
    for i in 0..5 {
        group.propose(s(1), &format!("c{i}"));
    }
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs));
    // D-196: the no-op at 7, after the election's no-op and the five commands.
    let noop = group.cores[&s(1)].last_index();
    assert_eq!(noop, 7, "the change's no-op follows the commands");
    // The first round takes longer than the minimum election timeout: the
    // leader's clock ticks past it before the learner's acknowledgements arrive.
    let min = group.cores[&s(1)].config().election_ticks.0;
    group.inbox.clear();
    group.tick(s(1), min + 2);
    group.settle_where(|from, to, _| (from == s(1) && to == s(4)) || (from == s(4) && to == s(1)));
    assert!(
        group.membership(s(1)).new_voters.is_none(),
        "a round past the timeout does not promote"
    );
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false)],
        "the first round ran to the no-op, too slowly"
    );
    // The next round is quick: two ticks bring a heartbeat, the acknowledgement
    // covers the last index at once, and the joint entry follows.
    group.tick(s(1), 2);
    group.settle_where(|from, to, _| (from == s(1) && to == s(4)) || (from == s(4) && to == s(1)));
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "a round within the timeout promotes the learner"
    );
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false), (noop, noop, true)],
        "the second round ran from the first one's end to the leader's last index then"
    );
}

/// D-196's held success, up to the re-add. The leader of {1, 2, 3} removes 3; 3's
/// acknowledgement of the joint entry reaches the leader after the joint entry's
/// commit appended `C_new`, and the answer path sends 3 `C_new` too, though `C_new`
/// leaves 3 out. 3's success for it, at `C_new`'s index, is held. 3 then gets a new
/// store, empty, with an incarnation of its own, and the operator adds it back: the
/// leader takes 3 on as a learner behind a no-op of its term, the round's target.
/// Returns the group, with the no-op's appends in flight, the held success and
/// `C_new`'s index.
fn re_added_behind_a_held_success() -> (Group, Message, Index) {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));

    // 3 is removed, and the success it answers `C_new` with is held.
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2])));
    assert!(!rejected(&outputs), "the removal was accepted");
    let c_new = group.cores[&s(1)].membership_index() + 1;
    let held = |from: ServerId, to: ServerId, m: &Message| {
        from == s(3)
            && to == s(1)
            && matches!(m, Message::AppendEntriesResponse { success: true, match_index, .. }
                if *match_index == c_new)
    };
    group.settle_where(|from, to, m| !held(from, to, m));
    assert_eq!(
        (
            group.membership(s(1)),
            group.cores[&s(1)].membership_index(),
            group.commit(s(1))
        ),
        (&Configuration::of(&ids(&[1, 2])), c_new, c_new),
        "C_new, which leaves 3 out, committed"
    );
    let at = group
        .inbox
        .iter()
        .position(|(from, to, m)| held(*from, *to, m))
        .expect("3 acknowledged C_new, which the answer path sent it");
    let (_, _, success) = group.inbox.remove(at);
    assert!(group.inbox.is_empty(), "nothing else in flight");

    // 3's replica is collected and re-seeded, and the operator adds 3 back.
    group.reseed(s(3));
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3])));
    assert!(!rejected(&outputs), "the re-add was accepted");
    (group, success, c_new)
}

/// A success from a removed replica's old store, held on the wire while the replica
/// is collected, re-seeded and added back, ends no catch-up round of the new store
/// (D-196): [`re_added_behind_a_held_success`]'s schedule, with the held success
/// arriving before the new store has answered. It acknowledges `C_new`'s index, below
/// the no-op, so it ends no round and no joint entry names 3. It still raises the
/// fresh progress's match to `C_new`'s index on the collected store's incarnation,
/// SHARD.md §8's re-add window. The new store's first answer carries its own
/// incarnation and resets the progress, the round ends on the new store's
/// acknowledgement of the no-op, and the change completes. The core before D-196 ran
/// the round to its last index, `C_new`'s, and judged it on the running match the held
/// success had just raised from 0: the round ended at once, and the joint entry named
/// a server whose store held nothing.
// D-196
#[test]
fn a_success_held_from_a_removed_store_ends_no_round_of_the_re_added_one() {
    let (mut group, success, c_new) = re_added_behind_a_held_success();
    let term = group.cores[&s(1)].term();
    let range = group.cores[&s(1)].config().range;
    let Message::AppendEntriesResponse {
        incarnation: collected,
        ..
    } = success
    else {
        panic!("the held success is an AppendEntries answer: {success:?}");
    };
    let fresh = group.incarnation(s(3));
    assert_ne!(
        collected, fresh,
        "the new store answers with an incarnation of its own"
    );

    // The held success, from the old store, arrives now.
    let delivered = group.events.len();
    group.step(
        s(1),
        Input::Message {
            from: s(3),
            message: success,
            now: 0,
        },
    );
    assert_eq!(
        group.rounds(3),
        vec![],
        "the held success ends no round of the new store"
    );
    assert_eq!(
        group.membership(s(1)).new_voters,
        None,
        "no joint entry names 3 while its new store holds nothing"
    );
    assert!(group.cores[&s(1)].changing(), "3 is still catching up");
    let noop = c_new + 1;
    assert_eq!(
        group.cores[&s(1)].entry(noop),
        Some(&Entry {
            term,
            index: noop,
            payload: Payload::Noop,
        }),
        "the leader appended a no-op of its term as it accepted the change"
    );
    assert!(
        group.events[delivered..].contains(&TraceEvent::RaftMatchStarted {
            range,
            follower: 3,
            incarnation: collected,
            matched: c_new,
        }),
        "the held success raised the fresh match to C_new's index on the collected \
         store's incarnation: SHARD.md §8's re-add window"
    );

    // The new store catches up from nothing. Its first answer carries its own
    // incarnation, which resets the progress; the round ends on its acknowledgement
    // of the no-op, and the change completes.
    group.settle();
    assert_eq!(
        group.rounds(3),
        vec![(0, noop, true)],
        "one round, from nothing to the no-op"
    );
    let reset = group
        .events
        .iter()
        .position(|e| {
            matches!(e, TraceEvent::RaftProgressReset { server: 1, follower: 3, incarnation, .. }
                if *incarnation == fresh)
        })
        .expect("the new store's first answer reset 3's progress");
    let ended = group
        .events
        .iter()
        .position(|e| {
            matches!(
                e,
                TraceEvent::RaftLearnerRound {
                    learner: 3,
                    caught_up: true,
                    ..
                }
            )
        })
        .expect("3's round ended");
    assert!(
        delivered < reset && reset < ended,
        "the new store's first answer reset the progress after the held success arrived \
         and before the round ended"
    );
    let appended = group
        .events
        .iter()
        .position(
            |e| matches!(e, TraceEvent::RaftAppend { server: 3, index, .. } if *index == noop),
        )
        .expect("the new store appended the no-op");
    let joint = group
        .events
        .iter()
        .position(|e| {
            matches!(e, TraceEvent::RaftConfig { server: 1, joint: true, new, .. }
                if new.contains(&3))
        })
        .expect("a joint entry names 3");
    assert!(
        appended < joint,
        "the joint entry names 3 only once its new store holds the no-op"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2, 3])),
        "3 is a voter again"
    );
    assert_eq!(group.commit(s(1)), group.cores[&s(1)].last_index());
    assert_eq!(
        group.cores[&s(3)].log(),
        group.cores[&s(1)].log(),
        "the new store holds the leader's log"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// [`re_added_behind_a_held_success`]'s held success, arriving after the new store
/// has answered, ends no round either (D-196). The new store's first answer, its
/// rejection of the no-op's append, only records its incarnation on the fresh progress.
/// The held success carries the collected store's incarnation, which resets the
/// progress, and raises the match to `C_new`'s index, below the no-op, on that
/// incarnation. The new store's next answer resets the progress again, and the round
/// ends on its acknowledgement of the no-op.
// D-196
#[test]
fn a_success_held_past_the_new_stores_first_answer_ends_no_round() {
    let (mut group, success, c_new) = re_added_behind_a_held_success();
    let range = group.cores[&s(1)].config().range;
    let Message::AppendEntriesResponse {
        incarnation: collected,
        ..
    } = success
    else {
        panic!("the held success is an AppendEntries answer: {success:?}");
    };
    let fresh = group.incarnation(s(3));
    let noop = c_new + 1;

    // The new store answers first: holding nothing, it rejects the no-op's append,
    // and the leader records its incarnation on the fresh progress, resetting nothing.
    let added = group.events.len();
    assert!(group.deliver_where(&|from, to, _| from == s(1) && to == s(3)));
    assert!(group.deliver_where(&|from, to, _| from == s(3) && to == s(1)));
    assert!(
        !group.events[added..]
            .iter()
            .any(|e| matches!(e, TraceEvent::RaftProgressReset { follower: 3, .. })),
        "the new store's first answer resets nothing"
    );

    // The held success, from the old store, arrives now.
    let delivered = group.events.len();
    group.step(
        s(1),
        Input::Message {
            from: s(3),
            message: success,
            now: 0,
        },
    );
    assert_eq!(
        group.rounds(3),
        vec![],
        "the held success ends no round of the new store"
    );
    assert_eq!(
        group.membership(s(1)).new_voters,
        None,
        "no joint entry names 3 while its new store holds nothing"
    );
    let window: Vec<&TraceEvent> = group.events[delivered..]
        .iter()
        .filter(|e| {
            matches!(
                e,
                TraceEvent::RaftProgressReset { follower: 3, .. }
                    | TraceEvent::RaftMatchStarted { follower: 3, .. }
            )
        })
        .collect();
    assert_eq!(
        window,
        vec![
            &TraceEvent::RaftProgressReset {
                server: 1,
                range,
                follower: 3,
                incarnation: collected,
            },
            &TraceEvent::RaftMatchStarted {
                range,
                follower: 3,
                incarnation: collected,
                matched: c_new,
            },
        ],
        "the held success reset the progress on the collected store's incarnation and \
         raised the match to C_new's index on it"
    );

    // The new store's next answer resets the progress again; the round ends on its
    // acknowledgement of the no-op, and the change completes.
    group.settle();
    assert_eq!(
        group.rounds(3),
        vec![(0, noop, true)],
        "one round, from nothing to the no-op"
    );
    let reset = delivered
        + group.events[delivered..]
            .iter()
            .position(|e| {
                matches!(e, TraceEvent::RaftProgressReset { server: 1, follower: 3, incarnation, .. }
                    if *incarnation == fresh)
            })
            .expect("the new store's next answer reset 3's progress again");
    let ended = group
        .events
        .iter()
        .position(|e| {
            matches!(
                e,
                TraceEvent::RaftLearnerRound {
                    learner: 3,
                    caught_up: true,
                    ..
                }
            )
        })
        .expect("3's round ended");
    assert!(
        reset < ended,
        "the new store's next answer reset the progress before the round ended"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2, 3])),
        "3 is a voter again"
    );
    assert_eq!(group.commit(s(1)), group.cores[&s(1)].last_index());
    assert_eq!(
        group.cores[&s(3)].log(),
        group.cores[&s(1)].log(),
        "the new store holds the leader's log"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// The no-op belongs to the change the leader took on (D-196): a request for the
/// voters of the change under way appends nothing, and only a change taken on anew —
/// here after the leader that accepted the first one lost office, which abandoned it
/// (D-032), and won it back — appends a no-op of its own, in the new term, which its
/// learner's round runs to.
// D-196
#[test]
fn a_change_asked_again_appends_a_no_op_only_when_taken_on_anew() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let first_term = group.cores[&s(1)].term();
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    assert_eq!(
        group.cores[&s(1)].log().last(),
        Some(&Entry {
            term: first_term,
            index: 2,
            payload: Payload::Noop,
        }),
        "the change's no-op, at 2"
    );
    // Asked again while it is under way: accepted, and nothing appended (D-029).
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change already under way");
    assert_eq!(group.cores[&s(1)].last_index(), 2, "no second no-op");

    // Server 2 is elected, which abandons the change, and then 1 is again.
    group.elect(s(2));
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let term = group.cores[&s(1)].term();
    assert!(term > first_term, "1 leads in a later term");
    assert!(!group.cores[&s(1)].changing(), "the change was abandoned");
    let last = group.cores[&s(1)].last_index();

    // Asked again: taken on anew, with a no-op of the new term.
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change was accepted again");
    let noop = last + 1;
    assert_eq!(
        group.cores[&s(1)].log().last(),
        Some(&Entry {
            term,
            index: noop,
            payload: Payload::Noop,
        }),
        "a new no-op, of the new term"
    );
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change already under way");
    assert_eq!(group.cores[&s(1)].last_index(), noop, "no second no-op");

    group.settle();
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, true)],
        "the learner's round ran to the new no-op"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2, 3, 4])),
        "the change completed"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// A quarantined learner, a re-seeded store that echoes 0 and so makes no lease
/// promise (RAFT.md §3), still reports its true match: its round ends on its first
/// success at or past the no-op, and the change completes (D-196). An echo could not
/// have told a fresh acknowledgement from a stale one here; the match index does.
// D-196
#[test]
fn a_quarantined_learner_that_echoes_zero_ends_its_round_at_the_no_op() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    let quarantined = Raft::restore_compacted(
        s(4),
        Configuration::default(),
        config(Variant::Correct),
        4 * 7919,
        0,
        None,
        0,
        0,
        None,
        vec![],
        true,
    );
    group.cores.insert(s(4), quarantined);
    group.elect(s(1));
    group.propose(s(1), "a");
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    // The group's sends carry no send time: each AppendEntries in flight is given
    // one, as the server stamps it, so that an echo of 0 is the quarantined
    // learner's own. Every success's echo is noted before its delivery.
    let mut echoes: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    loop {
        for (from, _, message) in &mut group.inbox {
            match message {
                Message::AppendEntries { sent, .. } => *sent = 1,
                Message::AppendEntriesResponse {
                    success: true,
                    echo,
                    ..
                } => echoes.entry(from.0).or_default().push(*echo),
                _ => {}
            }
        }
        if !group.deliver_where(&|_, _, _| true) {
            break;
        }
    }
    assert!(
        echoes[&4].iter().all(|&echo| echo == 0),
        "the quarantined learner's successes echoed 0: {echoes:?}"
    );
    assert!(
        echoes[&2].iter().chain(&echoes[&3]).all(|&echo| echo == 1),
        "the voters' successes echoed the send time: {echoes:?}"
    );
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, true)],
        "its round ended at the no-op"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2, 3, 4])),
        "the change completed"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// A round is judged on what the answer that ends it acknowledged, not on the
/// leader's running match (D-196). The learner's success for the entry below the
/// no-op is held while a slow first round ends at the no-op, and the next round runs
/// from the no-op to the leader's last index, the no-op still, which the running
/// match already covers. The held success arrives then and ends no round; the next
/// heartbeat's success acknowledges the target and ends the round, caught up. The
/// step that accepts the change sends the no-op to each voter as well as to the
/// learner.
// D-196
#[test]
fn a_success_held_across_a_slow_round_ends_no_round() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    group.elect(s(1));
    for i in 0..5 {
        group.propose(s(1), &format!("c{i}"));
    }
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    assert_eq!(noop, 7, "the change's no-op follows the commands");
    // The no-op goes to every replication peer on the accepting step, the voters
    // included, as every entry a leader appends does.
    for voter in [2, 3] {
        assert!(
            outputs.iter().any(|o| matches!(o,
                Output::Send { to, message: Message::AppendEntries { entries, .. } }
                    if *to == s(voter) && entries.iter().any(|e| e.index == noop))),
            "the accepting step sends voter {voter} the no-op"
        );
    }

    // The first round takes longer than the minimum election timeout, and the
    // learner's success for the entry below the no-op is held.
    let min = group.cores[&s(1)].config().election_ticks.0;
    group.inbox.clear();
    group.tick(s(1), min + 2);
    let link =
        |from: ServerId, to: ServerId| (from == s(1) && to == s(4)) || (from == s(4) && to == s(1));
    let held = move |from: ServerId, m: &Message| {
        from == s(4)
            && matches!(m, Message::AppendEntriesResponse { success: true, match_index, .. }
                if *match_index == noop - 1)
    };
    group.settle_where(|from, to, m| link(from, to) && !held(from, m));
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false)],
        "the first round ran to the no-op, too slowly"
    );
    assert!(
        group.inbox.iter().any(|(from, _, m)| held(*from, m)),
        "the learner's success for the entry below the no-op is held"
    );

    // The held success arrives in the next round, whose target the running match
    // already covers: it acknowledges only the entry below, and ends no round.
    group.settle_where(|from, to, m| link(from, to) && held(from, m));
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false)],
        "the held success ends no round"
    );
    assert!(
        group.membership(s(1)).new_voters.is_none(),
        "no joint entry while the learner's round is under way"
    );

    // The next heartbeat's success acknowledges the target and ends the round.
    group.tick(s(1), 2);
    group.settle_where(|from, to, _| link(from, to));
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false), (noop, noop, true)],
        "the next round ended on the heartbeat's success, caught up"
    );
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "a round within the timeout promotes the learner"
    );
}

/// A success the learner sent before an install, delivered after it, ends no round
/// (D-196). The learner's success for its first entry is held; the learner goes
/// quiet, and the leader designates it snapshot-fed (D-037), compacts to the no-op
/// and installs the snapshot there. The install raises the running match to the
/// round's target, the no-op, and judges no round, as before. The held success then
/// arrives and ends no round either, since it acknowledges only the first entry; the
/// heartbeats' successes end the round, too slow after the learner's silence, and
/// then a fast one.
// D-196
#[test]
fn a_success_held_across_an_install_ends_no_round() {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    // A snapshot threshold of 2 puts a learner that has acknowledged nothing far
    // enough behind the no-op at 3 to be designated once it is quiet (D-037).
    let small = RaftConfig {
        snapshot_threshold: 2,
        ..config(Variant::Correct)
    };
    for (&id, core) in group.cores.iter_mut() {
        let membership = core.membership().clone();
        *core = Raft::restore(id, membership, small.clone(), id.0 * 7919, 0, None, vec![]);
    }
    group.elect(s(1));
    group.propose(s(1), "a");
    group.settle();
    group.apply_committed(s(1));
    assert_eq!(group.commit(s(1)), 2, "the no-op and the command committed");
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    assert_eq!(noop, 3, "the change's no-op follows the command");

    // The learner rejects the no-op's append, holding nothing, and acknowledges the
    // probe for the first entry; that success is held.
    let held = |from: ServerId, to: ServerId, m: &Message| {
        from == s(4)
            && to == s(1)
            && matches!(m, Message::AppendEntriesResponse { success: true, .. })
    };
    group.settle_where(|from, to, m| !held(from, to, m));
    let at = group
        .inbox
        .iter()
        .position(|(from, to, m)| held(*from, *to, m))
        .expect("the learner acknowledged the probe");
    let (_, _, success) = group.inbox.remove(at);
    assert!(
        matches!(
            success,
            Message::AppendEntriesResponse { match_index: 1, .. }
        ),
        "the held success acknowledges the first entry: {success:?}"
    );
    assert_eq!(group.commit(s(1)), noop, "the voters took the no-op");
    group.apply_committed(s(1));
    let term = group.cores[&s(1)].term();
    group.step(s(1), Input::SnapshotTaken { index: noop, term });

    // The learner goes quiet: two minimum timeouts on the leader's clock, the
    // voters' traffic delivered and the learner's dropped.
    let min = group.cores[&s(1)].config().election_ticks.0;
    for _ in 0..2 * min + 2 {
        group.tick(s(1), 1);
        group.settle_where(|from, to, _| from != s(4) && to != s(4));
        group
            .inbox
            .retain(|(from, to, _)| *from != s(4) && *to != s(4));
    }
    assert_eq!(
        group.cores[&s(1)].snapshot(),
        (noop, term),
        "the leader compacted to the no-op once the learner was designated"
    );

    // The install: the learner runs on the snapshot at the no-op, in the store it
    // had. The snapshot task's record of it is traced too, so that the folds see the
    // learner's floor.
    let installed = Raft::restore_compacted(
        s(4),
        Configuration::default(),
        small,
        4 * 7919,
        term,
        None,
        noop,
        term,
        Some(Configuration::of(&ids(&[1, 2, 3]))),
        vec![],
        false,
    );
    group.cores.insert(s(4), installed);
    let range = group.cores[&s(1)].config().range;
    group.events.push(TraceEvent::RaftSnapshot {
        server: 4,
        range,
        last_index: noop,
        last_term: term,
        taken: false,
    });
    let incarnation = group.incarnation(s(4));
    group.step(
        s(1),
        Input::SnapshotInstalled {
            to: s(4),
            index: noop,
            incarnation,
        },
    );
    assert_eq!(group.rounds(4), vec![], "an install judges no round");

    // The success sent before the install arrives now.
    group.step(
        s(1),
        Input::Message {
            from: s(4),
            message: success,
            now: 0,
        },
    );
    assert_eq!(
        group.rounds(4),
        vec![],
        "a success that acknowledges the first entry ends no round run to the no-op"
    );

    // The heartbeats' successes acknowledge the no-op: the first ends the round, too
    // slow, and the next ends a fast one.
    for _ in 0..6 {
        group.tick(s(1), 2);
        group.settle();
    }
    assert_eq!(
        group.rounds(4),
        vec![(0, noop, false), (noop, noop, true)],
        "the heartbeats' successes ended the slow round and then a fast one"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2, 3, 4])),
        "the change completed"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 3).unwrap();
}

/// A leader that is a quorum alone commits the change's no-op on the step that
/// accepts the change, as it commits its own no-op on taking office (D-196). Among
/// that step's events the no-op's `RaftCommit` comes before the
/// `RaftChangeAccepted` that reports the acceptance.
// D-196
#[test]
fn a_leader_of_one_commits_the_changes_no_op_on_the_accepting_step() {
    let mut group = Group::new(&[(1, &[1]), (2, &[])], Variant::Correct);
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let accepting = group.events.len();
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    assert_eq!(noop, 2, "the change's no-op follows the leader's own");
    assert_eq!(
        group.commit(s(1)),
        noop,
        "a leader of one commits the change's no-op on the accepting step"
    );
    let step = &group.events[accepting..];
    let committed = step
        .iter()
        .position(
            |e| matches!(e, TraceEvent::RaftCommit { server: 1, index, .. } if *index == noop),
        )
        .expect("the accepting step traces the no-op's commit");
    let accepted = step
        .iter()
        .position(|e| matches!(e, TraceEvent::RaftChangeAccepted { .. }))
        .expect("the accepting step traces the acceptance");
    assert!(
        committed < accepted,
        "the no-op's RaftCommit comes before RaftChangeAccepted"
    );

    group.settle();
    assert_eq!(
        group.rounds(2),
        vec![(0, noop, true)],
        "the learner's one round ran to the no-op"
    );
    assert_eq!(
        group.membership(s(1)),
        &Configuration::of(&ids(&[1, 2])),
        "the change completed"
    );
    invariants::all(&group.events).unwrap();
    invariants::commit_majority(&group.events, 1).unwrap();
}

/// A truncation that removes the configuration entry in force reverts to the
/// latest surviving one, or to the initial configuration, and the step's persist
/// carries the reverted configuration in the same batch (RAFT.md §1, §3).
#[test]
fn a_truncation_reverts_the_configuration_and_the_persist_carries_it() {
    let initial = Configuration::of(&ids(&[1, 2, 3]));
    let mut follower = Raft::restore(
        s(2),
        initial.clone(),
        config(Variant::Correct),
        1,
        1,
        None,
        vec![Entry {
            term: 1,
            index: 1,
            payload: Payload::Noop,
        }],
    );
    // The leader of term 1 appends a joint entry at index 2.
    let joint = Configuration {
        voters: ids(&[1, 2, 3]),
        new_voters: Some(ids(&[1, 2, 3, 4, 5])),
        learners: Vec::new(),
    };
    let outputs = follower.step(Input::Message {
        from: s(1),
        now: 0,
        message: Message::AppendEntries {
            term: 1,
            prev_index: 1,
            prev_term: 1,
            entries: vec![Entry {
                term: 1,
                index: 2,
                payload: Payload::Config(joint.clone()),
            }],
            commit: 1,
            sent: 0,
        },
    });
    assert_eq!(follower.membership(), &joint, "adopted on append");
    assert_eq!(follower.membership_index(), 2);
    let persisted = outputs.iter().find_map(|o| match o {
        Output::Persist(p) => p.config.clone(),
        _ => None,
    });
    assert_eq!(
        persisted,
        Some((2, joint)),
        "the persist carries the configuration in force"
    );
    // A new leader of term 2 never had the joint entry: its conflicting entry
    // truncates it, and the configuration reverts to the initial one.
    let outputs = follower.step(Input::Message {
        from: s(3),
        now: 0,
        message: Message::AppendEntries {
            term: 2,
            prev_index: 1,
            prev_term: 1,
            entries: vec![Entry {
                term: 2,
                index: 2,
                payload: Payload::Command(Bytes::from_static(b"x")),
            }],
            commit: 1,
            sent: 0,
        },
    });
    assert_eq!(
        follower.membership(),
        &initial,
        "reverted to the initial configuration"
    );
    assert_eq!(follower.membership_index(), 0);
    let persisted = outputs.iter().find_map(|o| match o {
        Output::Persist(p) => p.config.clone(),
        _ => None,
    });
    assert_eq!(persisted, Some((0, initial)));
}

/// A restart restores the configuration in force from the log the store hands
/// back: the latest configuration entry wins over the initial configuration.
#[test]
fn a_restart_restores_the_latest_configuration_entry_from_the_log() {
    let joint = Configuration {
        voters: ids(&[1, 2, 3]),
        new_voters: Some(ids(&[1, 2, 3, 4, 5])),
        learners: Vec::new(),
    };
    let restored = Raft::restore(
        s(2),
        Configuration::of(&ids(&[1, 2, 3])),
        config(Variant::Correct),
        1,
        1,
        None,
        vec![
            Entry {
                term: 1,
                index: 1,
                payload: Payload::Noop,
            },
            Entry {
                term: 1,
                index: 2,
                payload: Payload::Config(joint.clone()),
            },
        ],
    );
    assert_eq!(restored.membership(), &joint);
    assert_eq!(restored.membership_index(), 2);
}

/// A server with no configuration and an empty log sits quiet: its election
/// timer fires and fires and it campaigns for nothing, sends nothing, and stays
/// a follower, so a fresh server waiting to be added cannot disturb anyone.
#[test]
fn a_server_with_no_configuration_sits_quiet() {
    let mut fresh = Raft::restore(
        s(4),
        Configuration::default(),
        config(Variant::Correct),
        4,
        0,
        None,
        vec![],
    );
    let mut outputs = Vec::new();
    for _ in 0..200 {
        outputs.extend(fresh.step(Input::Tick));
    }
    assert_eq!(fresh.role(), Role::Follower);
    assert_eq!(fresh.term(), 0);
    assert!(
        outputs.is_empty(),
        "no sends, no persists, no role changes: {outputs:?}"
    );
}

// ---------------------------------------------------------------------------
// A collected replica added back from a checkpoint older than its removal.
// ---------------------------------------------------------------------------
//
// Range R is on {1, 2, 3}, led by 1, whose last checkpoint `c` names {1, 2, 3}. With
// server 2 cut off, a replica moves from 3 to 4; its joint entry J commits on {1, 3} of
// the old voters and {1, 4} of the new. Server 3 is collected and forgets J. It gets a
// replica again from `c`, by its own state a voter of {1, 2, 3} whose log ends at `c`.
// The tests ask whether servers 2 and 3, a majority of {1, 2, 3} neither of which holds
// J, elect a leader and commit beside {1, 4}.
//
// The cores are the crate's own. What stands around them, [`Nodes`], is the harness's:
// it copies the rebuild of #312 (branch phase-3-stage-d-collection at 8f60e80,
// crates/ananke-shard/src), and each part names the function it copies.

/// A checkpoint as its snapshot record states it (RAFT.md §1): its last index, that
/// entry's term, and the configuration in force there.
type Checkpoint = (Index, Term, Configuration);

/// What a link between two [`Nodes`] carries.
#[derive(Clone, Debug)]
enum Carried {
    /// A core's message, or a placeholder's answer.
    Raft(Message),
    /// A checkpoint streamed whole, with the stream's term: the leader's.
    Checkpoint(Term, Checkpoint),
    /// The answer of the node that installed one: its index, and the incarnation of
    /// the store the install made.
    Installed(Index, u64),
}

/// The nodes around a [`Group`]'s cores, on one clock. A message takes one tick on its
/// link; a cut link loses what it carries. A core's `Apply`, `Take` and `Record` are
/// done on the step that asked. A node with no replica of the range answers as the
/// rebuild's placeholder does and is given one by an install alone.
struct Nodes {
    group: Group,
    now: u64,
    wire: Vec<(ServerId, ServerId, Carried)>,
    cut: Vec<(ServerId, ServerId)>,
    down: Vec<ServerId>,
    /// Every trace event with its tick and the node that recorded it.
    trace: Vec<(u64, ServerId, TraceEvent)>,
    /// The last checkpoint each node took.
    checkpoints: BTreeMap<ServerId, Checkpoint>,
    /// The takes the cores asked for: the leader and the checkpoint's index.
    takes: Vec<(ServerId, Index)>,
    /// The streams the cores asked for: leader, follower, the checkpoint's index.
    streams: Vec<(ServerId, ServerId, Index)>,
    placeholders: Vec<ServerId>,
    /// When each node last heard a leader of the range: `QuietRanges::heard`.
    heard: BTreeMap<ServerId, u64>,
    raft: RaftConfig,
    seed: u64,
    /// The last incarnation an install drew.
    incarnation: u64,
    /// Whether an install onto a placeholder marks its replica quarantined: the
    /// rebuild's `on_a_reseed`, false on every node whose engine was never refused.
    quarantine: bool,
    loud: bool,
}

/// The voters of a configuration, of both sets while joint.
fn voters(config: &Configuration) -> String {
    let set = |servers: &[ServerId]| {
        let names: Vec<String> = servers.iter().map(|server| server.0.to_string()).collect();
        format!("{{{}}}", names.join(","))
    };
    match &config.new_voters {
        Some(new) => format!("{} and {}", set(&config.voters), set(new)),
        None => set(&config.voters),
    }
}

impl Nodes {
    /// {1, 2, 3} hosting the range, server 1 its leader with its no-op applied, and
    /// node 4 holding nothing of it.
    fn new(raft: RaftConfig, seed: u64, loud: bool) -> Self {
        let members: [(u64, &[u64]); 3] = [(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])];
        let mut group = Group::new(&members, Variant::Correct);
        for (&id, core) in &mut group.cores {
            *core = Raft::restore(
                id,
                Configuration::of(&ids(&[1, 2, 3])),
                raft.clone(),
                seed * 1_000_003 + id.0 * 7919,
                0,
                None,
                vec![],
            );
        }
        // A server numbers its first store 1 (`FIRST_INCARNATION`), and a placeholder
        // answers with 0, so the harness's own first number, 0, would hide the change.
        group.incarnations = (1..=3).map(|n| (s(n), 1)).collect();
        let mut nodes = Self {
            group,
            now: 0,
            wire: Vec::new(),
            cut: Vec::new(),
            down: Vec::new(),
            trace: Vec::new(),
            checkpoints: BTreeMap::new(),
            takes: Vec::new(),
            streams: Vec::new(),
            placeholders: Vec::new(),
            heard: BTreeMap::new(),
            raft,
            seed,
            incarnation: 80,
            quarantine: false,
            loud,
        };
        nodes.step(s(1), Input::Campaign);
        nodes.until("server 1 leads and applied its no-op", 20, |n| {
            n.core(1).role() == Role::Leader && n.core(1).applied() == 1
        });
        nodes
    }

    fn core(&self, id: u64) -> &Raft {
        &self.group.cores[&s(id)]
    }

    fn say(&self, text: &str) {
        if self.loud {
            println!("t={:<4} {text}", self.now);
        }
    }

    /// Steps `id`'s core and does what its host does with the outputs.
    fn step(&mut self, id: ServerId, input: Input) -> Vec<Output> {
        let outputs = self.group.step(id, input);
        for event in self.group.events.drain(..) {
            self.trace.push((self.now, id, event));
        }
        for (from, to, message) in self.group.inbox.drain(..) {
            self.wire.push((from, to, Carried::Raft(message)));
        }
        for output in &outputs {
            match output {
                Output::Apply { through } => self.apply(id, *through),
                Output::Snapshot(action) => self.snapshot(id, action),
                _ => {}
            }
        }
        outputs
    }

    /// The `apply` task: each committed entry traced as applied, then acknowledged.
    fn apply(&mut self, id: ServerId, through: Index) {
        let core = &self.group.cores[&id];
        for index in core.applied() + 1..=through {
            let entry = core.entry(index).expect("held until it is applied");
            let effect = match entry.payload {
                Payload::Command(_) => ApplyEffect::Applied,
                Payload::Noop | Payload::Config(_) => ApplyEffect::None,
            };
            self.trace.push((
                self.now,
                id,
                TraceEvent::RaftApply {
                    server: id.0,
                    range: self.raft.range,
                    index,
                    entry_term: entry.term,
                    hash: entry.payload.hash(),
                    key: None,
                    effect,
                },
            ));
        }
        self.step(id, Input::Applied(through));
    }

    /// The `apply` task's takes and records, and the `snapshot` task's streams
    /// (`Installs::open`): the checkpoint of the index the core named goes out whole,
    /// to whomever it named; one this node does not hold is taken afresh
    /// (`Installs::retake`).
    fn snapshot(&mut self, id: ServerId, action: &SnapshotAction) {
        match *action {
            SnapshotAction::Take | SnapshotAction::Record => {
                let core = &self.group.cores[&id];
                let index = core.applied();
                let term = core.term_at(index).expect("the applied index's term");
                let config = core.applied_membership();
                self.trace.push((
                    self.now,
                    id,
                    TraceEvent::RaftSnapshot {
                        server: id.0,
                        range: self.raft.range,
                        last_index: index,
                        last_term: term,
                        taken: true,
                    },
                ));
                if *action == SnapshotAction::Take {
                    self.checkpoints.insert(id, (index, term, config));
                    self.takes.push((id, index));
                }
                self.step(id, Input::SnapshotTaken { index, term });
            }
            SnapshotAction::Install { to, index, term } => {
                let stream = self.group.cores[&id].term();
                match self.checkpoints.get(&id) {
                    Some(held) if (held.0, held.1) == (index, term) => {
                        self.streams.push((id, to, index));
                        self.wire
                            .push((id, to, Carried::Checkpoint(stream, held.clone())));
                    }
                    _ => {
                        self.step(id, Input::SnapshotFailed { to, retake: true });
                    }
                }
            }
        }
    }

    /// One tick: what was on the links arrives, then every node's timer runs.
    fn tick(&mut self) {
        self.now += 1;
        for (from, to, carried) in std::mem::take(&mut self.wire) {
            if !self.cut.contains(&(from, to)) {
                self.arrive(from, to, carried);
            }
        }
        let up: Vec<ServerId> = self
            .group
            .cores
            .keys()
            .copied()
            .filter(|id| !self.down.contains(id))
            .collect();
        for id in up {
            self.step(id, Input::Tick);
        }
    }

    fn run(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.tick();
        }
    }

    /// Ticks until `done`, at most `limit` ticks.
    fn until(&mut self, what: &str, limit: u64, done: impl Fn(&Self) -> bool) {
        let start = self.now;
        while !done(self) {
            assert!(
                self.now - start < limit,
                "{what}: not within {limit} ticks\n{}",
                self.show()
            );
            self.tick();
        }
    }

    /// Ticks until `done`, printing after each tick what is on the links between 1 and 3.
    fn watching(&mut self, what: &str, limit: u64, done: impl Fn(&Self) -> bool) {
        let start = self.now;
        while !done(self) {
            assert!(self.now - start < limit, "{what}\n{}", self.show());
            self.tick();
            for (from, to) in [(1, 3), (3, 1)] {
                for sent in self.on_link(from, to) {
                    self.say(&format!("          s{from} -> s{to}: {sent}"));
                }
            }
        }
    }

    /// What a node does with what a link brought it.
    fn arrive(&mut self, from: ServerId, to: ServerId, carried: Carried) {
        match carried {
            Carried::Raft(message) => {
                if matches!(
                    message,
                    Message::AppendEntries { .. } | Message::TimeoutNow { .. }
                ) {
                    self.heard.insert(to, self.now);
                }
                if self.group.cores.contains_key(&to) {
                    self.step(
                        to,
                        Input::Message {
                            from,
                            message,
                            now: 0,
                        },
                    );
                } else {
                    self.unheld(to, from, &message);
                }
            }
            Carried::Checkpoint(term, checkpoint) => {
                self.heard.insert(to, self.now);
                self.install(to, from, term, checkpoint);
            }
            Carried::Installed(index, incarnation) => {
                self.step(
                    to,
                    Input::SnapshotInstalled {
                        to: from,
                        index,
                        incarnation,
                    },
                );
            }
        }
    }

    /// `ServerHost::unheld`: a message for a range the node holds nothing of makes a
    /// placeholder; it refuses an AppendEntries with the hint that asks for the
    /// checkpoint and leaves everything else unanswered.
    fn unheld(&mut self, at: ServerId, from: ServerId, message: &Message) {
        if !self.placeholders.contains(&at) {
            self.placeholders.push(at);
            let range = self.raft.range;
            self.trace
                .push((self.now, at, TraceEvent::RangeReplicaCreated { range }));
        }
        if let Message::AppendEntries {
            term, prev_index, ..
        } = *message
        {
            let refusal = Message::AppendEntriesResponse {
                term,
                success: false,
                prev_index,
                match_index: 0,
                hint: 1,
                echo: 0,
                local: 0,
                incarnation: 0,
                refused: true,
            };
            self.wire.push((at, from, Carried::Raft(refusal)));
        }
    }

    /// `Installs::chunk`, `Installs::install_placeholder` and
    /// `ServerHost::created_by_install`: a node with no placeholder drops the stream;
    /// one with a placeholder makes the replica, its store at the stream's term with no
    /// vote and an empty tail, its core on the checkpoint's configuration, quarantined
    /// only on a node a re-seed rebuilt.
    fn install(&mut self, at: ServerId, from: ServerId, stream: Term, checkpoint: Checkpoint) {
        if self.group.cores.contains_key(&at) {
            self.install_live(at, from, stream, checkpoint);
            return;
        }
        let Some(placeholder) = self.placeholders.iter().position(|&held| held == at) else {
            return;
        };
        self.placeholders.remove(placeholder);
        let (index, term, config) = checkpoint;
        self.incarnation += 1;
        let incarnation = self.incarnation;
        // `ServerHost::initial`: the bootstrap's voters on a bootstrap node.
        let initial = if at.0 <= 3 {
            Configuration::of(&ids(&[1, 2, 3]))
        } else {
            Configuration::default()
        };
        let core = Raft::restore_compacted(
            at,
            initial,
            self.raft.clone(),
            self.seed * 1_000_003 + at.0 * 7919 + incarnation,
            stream,
            None,
            index,
            term,
            Some(config.clone()),
            Vec::new(),
            self.quarantine,
        );
        let range = self.raft.range;
        let plain = |servers: &[ServerId]| -> Vec<u64> { servers.iter().map(|v| v.0).collect() };
        let mut events = vec![
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                parent: None,
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(b"z"),
                generation: 1,
                voters: plain(&config.voters),
                floor_index: index,
                floor_term: term,
                incarnation,
            },
            TraceEvent::RaftSnapshot {
                server: at.0,
                range,
                last_index: index,
                last_term: term,
                taken: false,
            },
        ];
        if self.quarantine {
            events.push(TraceEvent::RaftReseeded {
                server: at.0,
                range,
            });
        }
        events.extend([
            TraceEvent::RaftConfig {
                server: at.0,
                range,
                index: core.membership_index(),
                old: plain(&core.membership().voters),
                new: plain(core.membership().new_voters.as_deref().unwrap_or_default()),
                joint: core.membership().new_voters.is_some(),
                learners: Vec::new(),
            },
            TraceEvent::RaftRecovered {
                server: at.0,
                range,
                term: core.term(),
                applied: index,
                last_index: core.last_index(),
                incarnation,
                state: if self.quarantine {
                    RecoveredAs::Quarantined
                } else {
                    RecoveredAs::Neither
                },
            },
            TraceEvent::RaftTerm {
                server: at.0,
                range,
                term: core.term(),
                role: "follower",
                received: None,
            },
        ]);
        for event in events {
            self.trace.push((self.now, at, event));
        }
        self.group.cores.insert(at, core);
        self.group.incarnations.insert(at, incarnation);
        self.wire
            .push((at, from, Carried::Installed(index, incarnation)));
    }

    /// `ServerHost::repair` and `ServerHost::installed`: an install onto a replica the
    /// node holds keeps its term, vote, incarnation and quarantine, and the tail of its
    /// log where that agrees with the checkpoint.
    fn install_live(
        &mut self,
        at: ServerId,
        from: ServerId,
        stream: Term,
        (index, term, config): Checkpoint,
    ) {
        let core = &self.group.cores[&at];
        if stream < core.term() {
            return;
        }
        let incarnation = self.group.incarnation(at);
        if index > core.applied() {
            let tail = if core.term_at(index) == Some(term) {
                (index + 1..=core.last_index())
                    .filter_map(|i| core.entry(i).cloned())
                    .collect()
            } else {
                Vec::new()
            };
            let restored = Raft::restore_compacted(
                at,
                Configuration::of(&ids(&[1, 2, 3])),
                self.raft.clone(),
                self.seed * 1_000_003 + at.0 * 7919 + self.now,
                core.term(),
                core.vote(),
                index,
                term,
                Some(config),
                tail,
                core.quarantined(),
            );
            self.group.cores.insert(at, restored);
            let event = TraceEvent::RaftSnapshot {
                server: at.0,
                range: self.raft.range,
                last_index: index,
                last_term: term,
                taken: false,
            };
            self.trace.push((self.now, at, event));
        }
        self.wire
            .push((at, from, Carried::Installed(index, incarnation)));
    }

    /// The rebuild's collection of `at`'s replica. `QuietRanges::due`: no leader heard
    /// for ten times the longest election timeout. `Candidate::exclusion`: the leader's
    /// applied configuration is of a higher generation than `at`'s own and leaves `at`
    /// out. Then `Installs::collect`: the log, the vote, the configuration and the
    /// placeholder are gone, and nothing is kept that says so.
    fn collect(&mut self, at: ServerId, leader: ServerId) {
        let silence = 10 * self.raft.election_ticks.1;
        assert!(
            self.now - self.heard[&at] >= silence,
            "{at} heard a leader {} ticks ago",
            self.now - self.heard[&at]
        );
        let (own, proof) = (&self.group.cores[&at], &self.group.cores[&leader]);
        assert_eq!(proof.role(), Role::Leader, "the range's leader answers");
        assert_eq!(proof.applied_membership().new_voters, None);
        assert!(
            !proof.applied_membership().is_voter(at),
            "the leader's descriptor leaves {at} out"
        );
        assert!(
            own.applied() < proof.membership_index(),
            "{at} never applied its removal, so its descriptor is of an older generation"
        );
        assert_ne!(own.role(), Role::Leader);
        self.group.cores.remove(&at);
        self.placeholders.retain(|&held| held != at);
        let event = TraceEvent::RangeRemoved {
            range: self.raft.range,
            generation: 1,
            incarnation: self.group.incarnation(at),
            cause: RangeRemovedCause::Collected,
        };
        self.trace.push((self.now, at, event));
    }

    /// Cuts every link between two of `sides`, losing what is on it, and opens every
    /// link inside one, until the next call.
    fn partition(&mut self, sides: &[&[u64]]) {
        let side = |id: u64| {
            sides
                .iter()
                .position(|side| side.contains(&id))
                .expect("every node is on a side")
        };
        let mut cut = Vec::new();
        for from in 1..=4 {
            for to in 1..=4 {
                if side(from) != side(to) {
                    cut.push((s(from), s(to)));
                }
            }
        }
        self.wire
            .retain(|(from, to, _)| !cut.contains(&(*from, *to)));
        self.cut = cut;
    }

    /// A burst of client commands at `at`, and the ticks that commit them.
    fn commands(&mut self, at: u64, name: &str, count: u64) {
        for n in 1..=count {
            self.step(s(at), Input::Propose(Bytes::from(format!("{name}{n}"))));
        }
        self.run(8);
    }

    /// The operator's change at leader 1.
    fn change(&mut self, voters: &[u64]) {
        let outputs = self.step(s(1), Input::Change(ids(voters)));
        assert!(!rejected(&outputs), "the leader took the change on");
    }

    /// Takes the first message from `from` to `to` that `which` names off its link.
    fn hold(
        &mut self,
        from: u64,
        to: u64,
        which: impl Fn(&Message) -> bool,
    ) -> Option<(ServerId, ServerId, Carried)> {
        let at = self.wire.iter().position(|(f, t, carried)| {
            *f == s(from) && *t == s(to) && matches!(carried, Carried::Raft(m) if which(m))
        })?;
        Some(self.wire.remove(at))
    }

    /// The messages on the link from `from` to `to`.
    fn on_link(&self, from: u64, to: u64) -> Vec<String> {
        self.wire
            .iter()
            .filter(|(f, t, _)| *f == s(from) && *t == s(to))
            .map(|(_, _, carried)| match carried {
                Carried::Raft(Message::AppendEntries {
                    prev_index,
                    entries,
                    commit,
                    ..
                }) => format!(
                    "AppendEntries prev {prev_index} entries {:?} commit {commit}",
                    entries.iter().map(|e| e.index).collect::<Vec<_>>()
                ),
                Carried::Raft(Message::AppendEntriesResponse {
                    success,
                    prev_index,
                    match_index,
                    hint,
                    incarnation,
                    refused,
                    ..
                }) => format!(
                    "AppendEntriesResponse success {success} prev {prev_index} match {match_index} hint {hint} incarnation {incarnation} refused {refused}"
                ),
                Carried::Raft(message) => format!("{message:?}"),
                Carried::Checkpoint(stream, (index, term, config)) => format!(
                    "checkpoint at {index} (term {term}, voters {}) in a stream of term {stream}",
                    voters(config)
                ),
                Carried::Installed(index, incarnation) => {
                    format!("installed {index}, incarnation {incarnation}")
                }
            })
            .collect()
    }

    /// One node's replica, in a line.
    fn line(&self, id: u64) -> String {
        let Some(core) = self.group.cores.get(&s(id)) else {
            let held = self.placeholders.contains(&s(id));
            return format!(
                "s{id}: no replica{}",
                if held { ", a placeholder" } else { "" }
            );
        };
        format!(
            "s{id}: {:?}, term {}, voters {} at {}, floor {}, log to {}, commit {}, vote {:?}, quarantined {}",
            core.role(),
            core.term(),
            voters(core.membership()),
            core.membership_index(),
            core.snapshot().0,
            core.last_index(),
            core.commit(),
            core.vote().map(|v| v.0),
            core.quarantined(),
        )
    }

    fn show(&self) -> String {
        (1..=4)
            .map(|id| format!("       {}", self.line(id)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// What `id` holds at `index`.
    fn at(&self, id: u64, index: Index) -> String {
        let core = self.core(id);
        if index <= core.snapshot().0 {
            return "under its floor".to_owned();
        }
        let Some(entry) = core.entry(index) else {
            return "nothing".to_owned();
        };
        let what = match &entry.payload {
            Payload::Noop => "no-op".to_owned(),
            Payload::Command(bytes) => format!("command {}", String::from_utf8_lossy(bytes)),
            Payload::Config(config) => format!("configuration {}", voters(config)),
        };
        let fate = if index <= core.commit() {
            "committed"
        } else {
            "not committed"
        };
        format!("term {} {what}, {fate}", entry.term)
    }

    /// The indices two servers have both committed with different entries: the index
    /// and the two servers.
    fn divergence(&self) -> Vec<(Index, u64, u64)> {
        let mut found = Vec::new();
        let cores: Vec<(&ServerId, &Raft)> = self.group.cores.iter().collect();
        for (n, (a, one)) in cores.iter().enumerate() {
            for (b, other) in &cores[n + 1..] {
                let floor = one.snapshot().0.max(other.snapshot().0);
                for index in floor + 1..=one.commit().min(other.commit()) {
                    if one.entry(index) != other.entry(index) {
                        found.push((index, a.0, b.0));
                    }
                }
            }
        }
        found.sort_unstable();
        found
    }

    /// The configuration entry server 1 appended first of the kind asked: the joint
    /// entry's index, or the plain one's.
    fn configuration_at(&self, joint: bool) -> Index {
        self.trace
            .iter()
            .find_map(|(_, node, event)| match event {
                TraceEvent::RaftConfig {
                    joint: is, index, ..
                } if *node == s(1) && *is == joint && *index > 0 => Some(*index),
                _ => None,
            })
            .expect("server 1 appended it")
    }

    /// Each check of `ananke_raft::invariants` alone, then the checker the sweeps run.
    fn verdicts(&self) -> Vec<(&'static str, Result<(), String>)> {
        let records: Vec<Traced<'_>> = self
            .trace
            .iter()
            .map(|(_, node, event)| Traced::new(Some(node.0), event))
            .collect();
        let all = || records.iter().copied();
        let mut checker = Checker::for_membership(3, self.raft.election_ticks.0);
        checker.extend(all());
        vec![
            ("election_safety", invariants::election_safety(all())),
            ("log_matching", invariants::log_matching(all())),
            (
                "leader_completeness",
                invariants::leader_completeness(all()),
            ),
            (
                "commit_by_current_term",
                invariants::commit_by_current_term(all()),
            ),
            (
                "committed_never_truncated",
                invariants::committed_never_truncated(all()),
            ),
            (
                "state_machine_safety",
                invariants::state_machine_safety(all()),
            ),
            ("commit_majority", invariants::commit_majority(all(), 3)),
            ("Checker::for_membership", checker.verdict()),
        ]
    }

    /// Whether `check` holds.
    fn holds(&self, check: &str) -> bool {
        self.verdicts()
            .iter()
            .find(|(name, _)| *name == check)
            .is_some_and(|(_, verdict)| verdict.is_ok())
    }

    fn print_verdicts(&self) {
        for (name, verdict) in self.verdicts() {
            self.say(&match verdict {
                Ok(()) => format!("  {name}: holds"),
                Err(why) => format!("  {name}: FAILS: {why}"),
            });
        }
    }

    /// The first record at which the sweeps' checker holds a violation.
    fn first_violation(&self) -> Option<(u64, ServerId, &TraceEvent, String)> {
        let mut checker = Checker::for_membership(3, self.raft.election_ticks.0);
        self.trace.iter().find_map(|(now, node, event)| {
            checker.push(Traced::new(Some(node.0), event));
            checker.verdict().err().map(|why| (*now, *node, event, why))
        })
    }

    /// The votes and pre-votes `node` answered since tick `since`.
    fn votes(&self, node: u64, since: u64) -> Vec<String> {
        self.trace
            .iter()
            .filter(|(now, _, _)| *now >= since)
            .filter_map(|(now, _, event)| match event {
                TraceEvent::RaftVote {
                    server,
                    term,
                    candidate,
                    granted,
                    pre,
                    ..
                } if *server == node => Some(format!(
                    "t={now} {} for {candidate} in term {term}: {}",
                    if *pre { "pre-vote" } else { "vote" },
                    if *granted { "granted" } else { "refused" }
                )),
                _ => None,
            })
            .collect()
    }
}

/// How one run of the schedule's first half goes: the move from 3 to 4.
#[derive(Clone, Copy, Debug)]
struct How {
    /// Whether the leader's last checkpoint is one its log's growth asked for before
    /// the move, or the one the move itself made it take, to feed node 4.
    own_checkpoint: bool,
    /// How many commands past the checkpoint server 2 is given before it is cut off;
    /// `None` cuts it off before the checkpoint.
    past: Option<u64>,
    /// Entries per AppendEntries: 1 in this file's groups, 64 on a node by default.
    batch: usize,
    /// The election timers' seed.
    seed: u64,
    loud: bool,
}

/// The claim's own case, printed: a checkpoint of the leader's own, and server 2 cut
/// off one command after it.
const CLAIM: How = How {
    own_checkpoint: true,
    past: Some(1),
    batch: 1,
    seed: 1,
    loud: true,
};

/// The schedule after the move: the nodes, the leader's last checkpoint `c`, the joint
/// entry's index and `C_new`'s, and the leader's term.
struct Moved {
    nodes: Nodes,
    checkpoint: Index,
    joint: Index,
    c_new: Index,
    term: Term,
}

/// Steps 1 and 2: the checkpoint `c`, server 2's cut, and the move's two configuration
/// entries committed without it.
fn moved(how: How) -> Moved {
    let raft = RaftConfig {
        // The default threshold, 4096, for the runs whose checkpoint the move takes; a
        // small one where the log's growth is to ask for it.
        snapshot_threshold: if how.own_checkpoint { 16 } else { 4096 },
        max_batch: how.batch,
        ..config(Variant::Correct)
    };
    let old = Configuration::of(&ids(&[1, 2, 3]));
    let mut nodes = Nodes::new(raft, how.seed, how.loud);
    let term = nodes.core(1).term();
    nodes.commands(1, "a", 10);
    if how.past.is_none() {
        nodes.partition(&[&[2], &[1, 3, 4]]);
        nodes.say(&format!(
            "server 2 is cut off before the checkpoint, its log to {}",
            nodes.core(2).last_index()
        ));
    }
    nodes.commands(1, "b", 10);
    if how.own_checkpoint {
        nodes.until("the leader took a checkpoint", 60, |n| !n.takes.is_empty());
    } else {
        assert_eq!(nodes.takes, vec![], "no checkpoint before the move");
        nodes.change(&[1, 2, 4]);
        nodes.until("the leader took a checkpoint for node 4", 20, |n| {
            !n.takes.is_empty()
        });
    }
    let (checkpoint, at_term, config) = nodes.checkpoints[&s(1)].clone();
    assert_eq!(config, old, "the checkpoint names the old configuration");
    nodes.say(&format!(
        "leader 1 of term {term} took checkpoint c at index {checkpoint} (term {at_term}), which names {}",
        voters(&config)
    ));

    // Step 1: server 2 is cut off.
    if let Some(past) = how.past {
        for n in 1..=past {
            nodes.step(s(1), Input::Propose(Bytes::from(format!("p{n}"))));
        }
        nodes.tick();
        nodes.partition(&[&[2], &[1, 3, 4]]);
        assert!(nodes.core(2).last_index() >= checkpoint + past);
        nodes.say(&format!(
            "step 1: server 2 is cut off, its log to {}",
            nodes.core(2).last_index()
        ));
    }
    assert_eq!(nodes.core(2).membership(), &old);
    let behind = nodes.core(2).last_index();
    nodes.commands(1, "w", 2);

    // Step 2: the move from 3 to 4.
    if how.own_checkpoint {
        nodes.change(&[1, 2, 4]);
    }
    let new = Configuration::of(&ids(&[1, 2, 4]));
    nodes.until("the move is committed and applied", 80, |n| {
        let core = n.core(1);
        core.membership() == &new && core.applied() >= core.membership_index()
    });
    let (joint, c_new) = (nodes.configuration_at(true), nodes.configuration_at(false));
    let fed: Vec<Index> = nodes
        .streams
        .iter()
        .filter(|(_, to, _)| *to == s(4))
        .map(|&(_, _, index)| index)
        .collect();
    assert_eq!(fed, vec![checkpoint], "node 4 was fed the same checkpoint");
    assert!(behind < joint, "server 2 lacks the joint entry");
    assert_eq!(nodes.core(2).last_index(), behind);
    for id in [1, 3, 4] {
        assert!(
            matches!(
                nodes.core(id).entry(joint).map(|e| (&e.payload, e.term)),
                Some((Payload::Config(c), t)) if t == term
                    && c.voters == ids(&[1, 2, 3]) && c.new_voters == Some(ids(&[1, 2, 4]))
            ),
            "server {id} holds the joint entry"
        );
    }
    assert!(nodes.core(1).commit() >= c_new, "and C_new committed");
    assert!(nodes.verdicts().iter().all(|(_, v)| v.is_ok()));
    nodes.say(&format!(
        "step 2: joint entry J at j = {joint} committed on {{1,3}} of the old voters and {{1,4}} of the new, C_new = {} at {c_new} committed on {{1,4}}",
        voters(&new)
    ));
    if how.loud {
        println!("{}", nodes.show());
    }
    Moved {
        nodes,
        checkpoint,
        joint,
        c_new,
        term,
    }
}

/// Step 3: server 3 hears no leader for ten times the longest election timeout, and its
/// replica is collected on the leader's proof.
fn collected(nodes: &mut Nodes) {
    nodes.until("server 3 is quiet", 260, |n| {
        n.now - n.heard[&s(3)] >= 10 * n.raft.election_ticks.1
    });
    nodes.say(&format!(
        "step 3: server 3 last heard the leader at t={}; before the collection {}",
        nodes.heard[&s(3)],
        nodes.line(3)
    ));
    nodes.collect(s(3), s(1));
    nodes.say(&format!("        collected: {}", nodes.line(3)));
}

/// Steps 4 and 5: server 3 is added back, the leader's core chooses what to stream, and
/// the install makes the replica.
fn added_back(run: &mut Moved, voters_asked: &[u64]) {
    let nodes = &mut run.nodes;
    let took = nodes.takes.len();
    nodes.change(voters_asked);
    let noop = nodes.core(1).last_index();
    nodes.say(&format!(
        "step 4: the operator asks for {voters_asked:?}; the leader takes 3 on as a learner behind a no-op at {noop}; its last checkpoint is {:?}, {} entries behind its log",
        nodes.checkpoints[&s(1)].0,
        noop - nodes.checkpoints[&s(1)].0
    ));
    nodes.watching("the leader asks for a stream to 3", 20, |n| {
        n.streams.last().is_some_and(|&(_, to, _)| to == s(3))
    });
    assert_eq!(nodes.takes.len(), took, "it took no fresh checkpoint");
    assert_eq!(
        nodes.streams.last(),
        Some(&(s(1), s(3), run.checkpoint)),
        "the leader's core streams its last checkpoint, whatever its age"
    );
    assert!(nodes.placeholders.contains(&s(3)));
    nodes.say(&format!(
        "        the core's own output: SnapshotAction::Install to 3 at index {}; J is at {}, C_new at {}",
        run.checkpoint, run.joint, run.c_new
    ));
    nodes.watching("node 3 runs the replica", 5, |n| {
        n.group.cores.contains_key(&s(3))
    });
    created(nodes, run.checkpoint, run.term);
}

/// Step 5's checks: what the install made of the old checkpoint.
fn created(nodes: &Nodes, checkpoint: Index, term: Term) {
    let core = nodes.core(3);
    assert_eq!(core.membership(), &Configuration::of(&ids(&[1, 2, 3])));
    assert!(core.membership().is_voter(s(3)));
    assert_eq!(core.membership_index(), checkpoint);
    assert_eq!((core.term(), core.vote()), (term, None));
    assert_eq!((core.last_index(), core.log().len()), (checkpoint, 0));
    assert!(!core.quarantined() && !core.refused());
    assert!(
        !nodes.core(1).membership().is_voter(s(3)),
        "in the leader's configuration 3 is no voter"
    );
    nodes.say(&format!("step 5: {}", nodes.line(3)));
    nodes.say(&format!("        {}", nodes.line(1)));
}

/// Step 6: {2, 3} on one side, {1, 4} on the other, until 2 or 3 leads and commits and
/// 1 has committed beside it. Returns the new leader.
fn parted(run: &mut Moved) -> u64 {
    let nodes = &mut run.nodes;
    assert_eq!(
        nodes.core(3).term_at(run.joint),
        None,
        "J has not reached server 3"
    );
    nodes.partition(&[&[2, 3], &[1, 4]]);
    let (since, before) = (nodes.now, nodes.core(1).commit());
    nodes.say("step 6: {2,3} is cut from {1,4}");
    nodes.until("a server of {2, 3} leads", 100, |n| {
        [2, 3].iter().any(|&id| n.core(id).role() == Role::Leader)
    });
    let leader = if nodes.core(2).role() == Role::Leader {
        2
    } else {
        3
    };
    let start = nodes.core(leader).last_index();
    nodes.say(&format!(
        "        server {leader} leads term {} with its log to {start}, its no-op; server 3 answered {:?}; server 2 answered {:?}",
        nodes.core(leader).term(),
        nodes.votes(3, since),
        nodes.votes(2, since)
    ));
    nodes.until("it commits its no-op", 40, |n| {
        n.core(leader).commit() >= start
    });
    nodes.commands(leader, "y", 2);
    nodes.commands(1, "x", 2);
    assert_eq!(nodes.core(1).role(), Role::Leader, "server 1 still leads");
    assert!(nodes.core(1).commit() >= before + 2, "and commits");
    if nodes.loud {
        println!("{}", nodes.show());
    }
    leader
}

/// What the two sides committed, and what the group checker says.
fn report(run: &Moved, leader: u64) {
    let nodes = &run.nodes;
    let diverged = nodes.divergence();
    let of_leaders: Vec<Index> = diverged
        .iter()
        .filter(|&&(_, a, b)| (a, b) == (1, leader))
        .map(|&(index, _, _)| index)
        .collect();
    assert!(!of_leaders.is_empty(), "the two leaders' commits differ");
    assert!(of_leaders[0] <= run.joint, "at or below j");
    for &index in &of_leaders {
        nodes.say(&format!(
            "  index {index}: s1 {} | s{leader} {}",
            nodes.at(1, index),
            nodes.at(leader, index)
        ));
    }
    nodes.say("the group checker, each check alone and then the sweeps' checker:");
    nodes.print_verdicts();
    let (now, node, event, why) = nodes.first_violation().expect("a violation");
    nodes.say(&format!(
        "first violation at t={now}, node {node}: {event:?}"
    ));
    assert!(
        matches!(event, TraceEvent::RaftLeader { server, .. } if *server == leader),
        "it is caught at the election"
    );
    assert!(why.starts_with("leader completeness:"), "{why}");
}

/// The claim, step by step. The checkpoint is the leader's own, taken before the move;
/// server 2 is cut off one command after it; the operator, whose server 2 is gone, moves
/// 2's replica to the free server 3; the partition comes as server 3's replica is made,
/// before the leader hears of it.
#[test]
fn a_collected_replica_added_back_from_an_old_checkpoint_elects_the_old_configuration() {
    let mut run = moved(CLAIM);
    collected(&mut run.nodes);
    added_back(&mut run, &[1, 3, 4]);
    let leader = parted(&mut run);
    assert_eq!(leader, 2, "server 2 wins with server 3's vote");
    report(&run, leader);
}

/// The premise needs no old checkpoint lying about: the move takes it. At the default
/// threshold the leader has none; node 4's placeholder asks for one, and the leader
/// takes it at its applied index, before it appends J. It is still the last one when 3
/// is added back.
#[test]
fn the_move_itself_takes_the_checkpoint_the_re_add_streams() {
    let mut run = moved(How {
        own_checkpoint: false,
        past: Some(0),
        ..CLAIM
    });
    collected(&mut run.nodes);
    added_back(&mut run, &[1, 2, 3, 4]);
    let leader = parted(&mut run);
    report(&run, leader);
}

/// Server 2 need not reach the checkpoint: cut off before it, it is the shorter log of
/// the two, and server 3 leads the old configuration with server 2's vote.
#[test]
fn a_server_cut_off_before_the_checkpoint_elects_the_added_back_one() {
    let mut run = moved(How {
        past: None,
        ..CLAIM
    });
    collected(&mut run.nodes);
    added_back(&mut run, &[1, 3, 4]);
    let leader = parted(&mut run);
    assert_eq!(leader, 3, "server 3 wins with server 2's vote");
    report(&run, leader);
}

/// Both sides of the partition elect in one term, and then the links heal. Server 1
/// hands its office to 4 as the partition starts, so 4 leads the term 2 then wins
/// too: election safety and log matching go with leader completeness. Healed, server
/// 1 truncates entries it committed and applied.
#[test]
fn both_configurations_lead_one_term_and_committed_entries_are_truncated() {
    let mut run = moved(CLAIM);
    collected(&mut run.nodes);
    added_back(&mut run, &[1, 3, 4]);
    let nodes = &mut run.nodes;
    nodes.partition(&[&[2, 3], &[1, 4]]);
    nodes.step(s(1), Input::Transfer(s(4)));
    nodes.say("{2,3} is cut from {1,4}, and 1 hands its office to 4");
    nodes.until("both sides elected", 100, |n| {
        n.core(2).role() == Role::Leader && n.core(4).role() == Role::Leader
    });
    nodes.commands(2, "y", 14);
    nodes.commands(4, "z", 4);
    println!("{}", nodes.show());
    nodes.print_verdicts();
    assert_eq!(nodes.core(2).term(), nodes.core(4).term(), "one term");
    for check in [
        "election_safety",
        "log_matching",
        "leader_completeness",
        "state_machine_safety",
    ] {
        assert!(!nodes.holds(check), "{check} fails");
    }
    assert!(nodes.holds("commit_majority"), "each side had its majority");

    let mut run = moved(CLAIM);
    collected(&mut run.nodes);
    added_back(&mut run, &[1, 3, 4]);
    let leader = parted(&mut run);
    let nodes = &mut run.nodes;
    let committed = nodes.core(1).commit();
    let since = nodes.trace.len();
    nodes.partition(&[&[1, 2, 3, 4]]);
    nodes.say("every link heals");
    nodes.run(30);
    println!("{}", nodes.show());
    for (now, node, event) in &nodes.trace[since..] {
        if matches!(event, TraceEvent::RaftTruncate { .. }) {
            nodes.say(&format!("  t={now} node {node}: {event:?}"));
        }
    }
    nodes.print_verdicts();
    nodes.say(&format!(
        "server 1 had committed and applied to {committed}; server {leader} leads term {}",
        nodes.core(leader).term()
    ));
    assert!(!nodes.holds("committed_never_truncated"));
}

/// What closes the hole, each against the schedule it closes: J reaching 3 before the
/// cut, no collection, a checkpoint taken after the move, a quarantined replica, and the
/// placeholder before its install.
#[test]
fn what_keeps_the_added_back_replica_from_electing_the_old_configuration() {
    let quiet = How {
        loud: false,
        ..CLAIM
    };
    let nobody = |nodes: &mut Nodes| {
        nodes.partition(&[&[2, 3], &[1, 4]]);
        let since = nodes.now;
        nodes.run(300);
        for id in [2, 3] {
            assert!(
                nodes
                    .group
                    .cores
                    .get(&s(id))
                    .is_none_or(|core| core.role() != Role::Leader && core.term() == 1),
                "server {id} leads or moved its term\n{}",
                nodes.show()
            );
        }
        assert!(nodes.verdicts().iter().all(|(_, v)| v.is_ok()));
        nodes
            .votes(3, since)
            .iter()
            .filter(|vote| vote.contains("granted"))
            .count()
    };

    // J on server 3 before the cut.
    for batch in [1, 64] {
        let mut run = moved(How { batch, ..quiet });
        collected(&mut run.nodes);
        added_back(&mut run, &[1, 3, 4]);
        let made = run.nodes.now;
        let joint = run.joint;
        run.nodes.loud = true;
        run.nodes.watching("J reaches server 3", 40, |n| {
            n.core(3).term_at(joint).is_some()
        });
        let window = run.nodes.now - made;
        let granted = nobody(&mut run.nodes);
        println!(
            "{batch} entries per message: J, at {joint}, reached server 3 {window} ticks after its replica was made; cut then, 3 granted {granted} (pre-)votes, nobody led"
        );
    }

    // Server 3 never collected.
    let mut run = moved(quiet);
    let granted = nobody(&mut run.nodes);
    println!("server 3 not collected: granted {granted}, nobody led");

    // The placeholder, before its install.
    let mut run = moved(quiet);
    collected(&mut run.nodes);
    run.nodes.change(&[1, 3, 4]);
    run.nodes.until("node 3 holds a placeholder", 5, |n| {
        n.placeholders.contains(&s(3))
    });
    let granted = nobody(&mut run.nodes);
    println!("server 3 a placeholder: granted {granted}, nobody led");

    // A checkpoint taken after the move.
    let mut run = moved(quiet);
    collected(&mut run.nodes);
    run.nodes.snapshot(s(1), &SnapshotAction::Take);
    let fresh = run.nodes.checkpoints[&s(1)].clone();
    run.nodes.change(&[1, 3, 4]);
    run.nodes.until("node 3 runs the replica", 20, |n| {
        n.group.cores.contains_key(&s(3))
    });
    let line = run.nodes.line(3);
    let granted = nobody(&mut run.nodes);
    println!(
        "a checkpoint at {} naming {}: {line}; granted {granted}, nobody led",
        fresh.0,
        voters(&fresh.2)
    );

    // The replica quarantined as a re-seeded one is.
    let mut run = moved(quiet);
    collected(&mut run.nodes);
    run.nodes.quarantine = true;
    run.nodes.change(&[1, 3, 4]);
    run.nodes.until("node 3 runs the replica", 20, |n| {
        n.group.cores.contains_key(&s(3))
    });
    let line = run.nodes.line(3);
    let granted = nobody(&mut run.nodes);
    println!("quarantined: {line}; granted {granted}, nobody led");
}

/// The second path, with no re-add: one message sent before the collection and held on
/// its link until after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Held {
    /// An answer of server 3's to the leader.
    Answer,
    /// An AppendEntries of the leader's to server 3.
    Request,
}

/// Holds one message as the move commits, collects server 3, optionally commits a
/// command, and lets the message go. Returns the run and whether the leader's core
/// asked for a stream to server 3 within ten ticks.
fn released(held: Held, written_since: bool, how: How) -> (Moved, bool) {
    let mut run = moved(how);
    let nodes = &mut run.nodes;
    let mut message = None;
    for _ in 0..6 {
        message = match held {
            Held::Answer => {
                nodes.hold(3, 1, |m| matches!(m, Message::AppendEntriesResponse { .. }))
            }
            Held::Request => nodes.hold(1, 3, |m| matches!(m, Message::AppendEntries { .. })),
        };
        if message.is_some() {
            break;
        }
        nodes.tick();
    }
    let message = message.expect("server 3 and the leader still spoke");
    nodes.say(&format!("held on the wire: {message:?}"));
    collected(nodes);
    if written_since {
        nodes.commands(1, "x", 1);
    }
    let leader = nodes.core(1);
    assert_eq!((leader.role(), leader.term()), (Role::Leader, run.term));
    assert_eq!(
        leader.membership(),
        &Configuration::of(&ids(&[1, 2, 4])),
        "server 3 is in no configuration of the leader's"
    );
    assert!(!leader.changing(), "and in no change");
    let streams = nodes.streams.len();
    nodes.wire.push(message);
    nodes.say("the held message arrives");
    for _ in 0..10 {
        nodes.tick();
        for (from, to) in [(1, 3), (3, 1)] {
            for sent in nodes.on_link(from, to) {
                nodes.say(&format!("  s{from} -> s{to}: {sent}"));
            }
        }
    }
    let streamed = nodes.streams.len() > streams;
    if streamed {
        assert_eq!(nodes.streams[streams], (s(1), s(3), run.checkpoint));
    }
    (run, streamed)
}

/// No re-add at all: the leader still tracks the follower it removed, and one answer or
/// one request of the old replica's, held past the collection, makes it stream its old
/// checkpoint to a server outside its configuration. The leader then sends it nothing
/// more, so the replica stays at `c`, a voter of {1, 2, 3} by its own state, until the
/// next collection.
#[test]
fn a_message_held_past_the_collection_streams_an_old_checkpoint_to_a_removed_server() {
    for held in [Held::Answer, Held::Request] {
        for written_since in [false, true] {
            println!(
                "--- held {held:?}, a command committed since the collection: {written_since}"
            );
            let (run, streamed) = released(held, written_since, CLAIM);
            println!(
                "--- held {held:?}, written since {written_since}: streamed {streamed}; {}",
                if run.nodes.group.cores.contains_key(&s(3)) {
                    run.nodes.line(3)
                } else {
                    "no replica on 3".to_owned()
                }
            );
        }
    }

    println!("--- the held answer again, to the end of the schedule");
    let (mut run, streamed) = released(Held::Answer, true, CLAIM);
    assert!(streamed, "the leader streamed c to a server it had removed");
    created(&run.nodes, run.checkpoint, run.term);
    let made = run.nodes.now;
    let mut sent = 0;
    for tick in 0..150 {
        if tick % 50 == 0 {
            run.nodes
                .step(s(1), Input::Propose(Bytes::from(format!("v{tick}"))));
        }
        run.nodes.tick();
        sent += run
            .nodes
            .wire
            .iter()
            .filter(|(from, to, carried)| {
                *from == s(1)
                    && *to == s(3)
                    && !matches!(carried, Carried::Raft(Message::PreVoteResponse { .. }))
            })
            .count();
    }
    run.nodes.say(&format!(
        "in the {} ticks since, three commands committed among them, the leader sent server 3 {sent} messages other than pre-vote answers; {}",
        run.nodes.now - made,
        run.nodes.line(3)
    ));
    assert_eq!(run.nodes.core(3).last_index(), run.checkpoint);
    let leader = parted(&mut run);
    report(&run, leader);
}

/// How a run of the sweep below ends.
#[derive(Clone, Copy, Debug)]
enum Ending {
    /// {2, 3} cut from {1, 4}.
    Parted,
    /// Server 1 crashes, and server 2's cut heals: {2, 3, 4} are up and connected.
    Crashed,
}

/// What follows `ending`, `after` ticks past the making of server 3's replica: whether
/// the first leader to appear beside or after server 1 leads the old configuration,
/// whether two servers then hold different committed entries at one index, and whether
/// the sweeps' checker says so.
fn ends(how: How, readd: &[u64], after: u64, ending: Ending) -> (bool, bool, bool) {
    let mut run = moved(how);
    collected(&mut run.nodes);
    added_back(&mut run, readd);
    let nodes = &mut run.nodes;
    nodes.run(after);
    match ending {
        Ending::Parted => nodes.partition(&[&[2, 3], &[1, 4]]),
        Ending::Crashed => {
            nodes.partition(&[&[1], &[2, 3, 4]]);
            nodes.down.push(s(1));
        }
    }
    let mut leader = None;
    for _ in 0..200 {
        nodes.tick();
        leader = [2, 3, 4]
            .into_iter()
            .find(|&id| nodes.core(id).role() == Role::Leader);
        if leader.is_some() {
            break;
        }
    }
    let old = Configuration::of(&ids(&[1, 2, 3]));
    let old_leads = leader.is_some_and(|id| nodes.core(id).membership() == &old);
    if old_leads {
        nodes.run(24);
    }
    let diverged = !nodes.divergence().is_empty();
    let caught = nodes.first_violation().is_some();
    (old_leads, diverged, caught)
}

/// How wide the window is: over fifty seeds of the election timers, each tick after
/// the replica is made and both endings, how many runs elect the old configuration and
/// commit beside the new one.
#[test]
fn how_often_the_old_configuration_elects_by_when_the_link_is_cut() {
    let seeds = 50;
    for (name, own_checkpoint, past, readd) in [
        (
            "own checkpoint, 2 one past c, to {1,3,4}",
            true,
            Some(1),
            &[1, 3, 4][..],
        ),
        (
            "own checkpoint, 2 behind c, to {1,3,4}",
            true,
            None,
            &[1, 3, 4][..],
        ),
        (
            "the move's checkpoint, 2 at c, to {1,2,3,4}",
            false,
            Some(0),
            &[1, 2, 3, 4][..],
        ),
    ] {
        for ending in [Ending::Parted, Ending::Crashed] {
            let mut row = Vec::new();
            for after in 0..=14 {
                let (mut old, mut diverged, mut caught) = (0, 0, 0);
                for seed in 1..=seeds {
                    let how = How {
                        own_checkpoint,
                        past,
                        batch: 64,
                        seed,
                        loud: false,
                    };
                    let (leads, differs, seen) = ends(how, readd, after, ending);
                    old += u32::from(leads);
                    diverged += u32::from(differs);
                    caught += u32::from(seen);
                }
                row.push(format!("{after}:{old}/{diverged}/{caught}"));
            }
            println!(
                "{name}, {ending:?}, of {seeds} seeds, by ticks after the install, old configuration led/diverged/caught: {}",
                row.join(" ")
            );
        }
    }
}

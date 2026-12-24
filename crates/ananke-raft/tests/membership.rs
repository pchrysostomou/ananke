//! Joint-consensus membership changes against the pure core (RAFT.md §1, thesis
//! §4.3), no simulator: a handful of cores stepped by hand with messages delivered
//! in the order each scenario needs. The joint entry commits only with majorities
//! of both voter sets and an election while joint needs both; a leader outside
//! `C_new` drives the change but does not count itself and steps down once `C_new`
//! commits; one change is in flight at a time; a change is under way, for a split's
//! refusal, from its acceptance until `C_new` commits; a learner's first catch-up
//! round runs to a no-op the leader appends as it accepts the change, so an answer
//! sent before the acceptance ends no round, and a round is judged on what the
//! answer that ends it acknowledged (D-196); a leader with the early joint entry has
//! neither the round nor the no-op (D-169); a truncation reverts the
//! configuration to the latest surviving entry; and the buggy variant that counts
//! one merged majority is shown breaking its rule at the core level, before the
//! simulator sees it (CLAUDE.md, the pair rule).

use std::collections::BTreeMap;

use ananke_env::{RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId};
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
    /// the send (D-042). A server's first store has the number 1, as a server numbers
    /// it (`FIRST_INCARNATION`), and each [`Group::reseed`] gives the next number. The
    /// core reads only whether the number changed (D-087). Check 13 reads 0 as a
    /// server that has no store (D-216).
    incarnations: BTreeMap<ServerId, u64>,
}

impl Group {
    fn new(members: &[(u64, &[u64])], variant: Variant) -> Self {
        Self::with_config(members, &config(variant))
    }

    fn with_config(members: &[(u64, &[u64])], config: &RaftConfig) -> Self {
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
                        config.clone(),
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
        *self.incarnations.entry(id).or_insert(1) += 1;
    }

    /// The incarnation of `id`'s current store, as [`Group::incarnations`]
    /// numbers it: what its AppendEntries answers carry from here.
    fn incarnation(&self, id: ServerId) -> u64 {
        self.incarnations.get(&id).copied().unwrap_or(1)
    }

    /// `id`'s node refuses its store and gives it another one, which is empty
    /// ([`Group::reseed`]). The trace says so as the node's next start does.
    fn lose_store(&mut self, id: ServerId) {
        self.reseed(id);
        let (server, range) = (id.0, self.cores[&id].config().range);
        self.events.extend([
            TraceEvent::RaftRefused {
                server,
                reason: "lost".into(),
            },
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index: 1,
            },
            TraceEvent::RaftRecovered {
                server,
                range,
                term: 0,
                applied: 0,
                last_index: 0,
                incarnation: self.incarnation(id),
                state: RecoveredAs::Refused,
            },
            TraceEvent::RaftTerm {
                server,
                range,
                term: 0,
                role: "follower",
                received: None,
            },
        ]);
    }

    /// How often leader 1 heard that `follower` answers from another store than before.
    fn resets(&self, follower: u64) -> usize {
        let of_it = |event: &&TraceEvent| matches!(event, TraceEvent::RaftProgressReset { server: 1, follower: of, .. } if *of == follower);
        self.events.iter().filter(of_it).count()
    }

    /// Whether a joint entry of leader 1 takes `voter` on.
    fn takes_on(&self, voter: u64) -> bool {
        self.events.iter().any(|event| {
            matches!(event, TraceEvent::RaftConfig { server: 1, joint: true, new, .. }
                if new.contains(&voter))
        })
    }

    /// What check 13 says of the trace. The records that name no server are leader 1's.
    fn check_13(&self) -> Result<(), String> {
        let minimum = self.cores[&s(1)].config().election_ticks.0;
        let mut checker = invariants::Checker::for_membership(3, minimum);
        let traced = |event| invariants::Traced::new(Some(1), event);
        checker.extend(self.events.iter().map(traced));
        checker.incoming_voters()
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
fn re_added_behind_a_held_success(config: &RaftConfig) -> (Group, Message, Index) {
    let mut group =
        Group::with_config(&[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])], config);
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

/// Check 13 on [`re_added_behind_a_held_success`]'s schedule, where the held success arrives
/// before the new store has answered. A leader whose first round runs to the entry before the
/// no-op, as every round did before D-196, takes that success for the end of its round. Its joint
/// entry names 3, whose store is empty. The check names the entry, whether the trace says that
/// 3's first store went and another one came, as a node's does, or says nothing of it, as the
/// cores alone. The correct core waits until the new store has taken the no-op, and the check
/// passes its joint entry.
// D-216
#[test]
fn check_13_names_a_joint_entry_on_the_answer_of_a_store_gone_before_the_change() {
    for early in [false, true] {
        let config = RaftConfig {
            round_before_the_noop: early,
            ..config(Variant::Correct)
        };
        let (mut group, success, c_new) = re_added_behind_a_held_success(&config);
        group.step(
            s(1),
            Input::Message {
                from: s(3),
                message: success,
                now: 0,
            },
        );
        let named = group.membership(s(1)).new_voters.is_some();
        assert_eq!(named, early, "the held success ends the early round alone");
        assert_eq!(group.cores[&s(3)].last_index(), 0, "3 holds nothing yet");
        if !early {
            group.settle();
        }

        // The cores' trace, and the same one with what node 3 says of its two stores.
        let quiet = group.events.clone();
        let accepting = quiet
            .iter()
            .position(|event| {
                matches!(event, TraceEvent::RaftAppend { server: 1, index, .. }
                    if *index == c_new + 1)
            })
            .expect("the leader appended the no-op");
        let range = config.range;
        let mut said = quiet.clone();
        said.splice(
            accepting..accepting,
            [
                TraceEvent::RangeRemoved {
                    range,
                    generation: 1,
                    incarnation: 1,
                    cause: ananke_env::RangeRemovedCause::Collected,
                },
                TraceEvent::RangeCreated {
                    range,
                    cause: ananke_env::RangeCause::Snapshot,
                    parent: None,
                    start: Bytes::new(),
                    end: Bytes::new(),
                    generation: 1,
                    voters: vec![1, 2, 3],
                    floor_index: 0,
                    floor_term: 0,
                    incarnation: 2,
                },
            ],
        );
        for events in [quiet, said] {
            let mut checker = invariants::Checker::for_membership(3, config.election_ticks.0);
            checker.extend(events.iter().map(|event| {
                // The records that name no server are the leader's, but for node 3's two.
                let of_node_3 = matches!(
                    event,
                    TraceEvent::RangeRemoved { .. } | TraceEvent::RangeCreated { .. }
                );
                invariants::Traced::new(Some(if of_node_3 { 3 } else { 1 }), event)
            }));
            assert_eq!(checker.incoming_judged().voters, 1);
            let verdict = checker.incoming_voters();
            if early {
                let why = format!("before the learner's log reached its round target {c_new}");
                assert!(verdict.unwrap_err().ends_with(&why));
            } else {
                assert_eq!(verdict, Ok(()));
            }
        }
    }
}

/// Leader 1 of servers 1, 2 and 3, once it has accepted a change that adds `learners`, and the
/// index of the change's no-op. That is the target of their first rounds.
fn adding(learners: &[u64], config: &RaftConfig) -> (Group, Index) {
    let voters: &[u64] = &[1, 2, 3];
    let mut members = vec![(1, voters), (2, voters), (3, voters)];
    members.extend(learners.iter().map(|id| (*id, &[][..])));
    let mut group = Group::with_config(&members, config);
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let outputs = group.step(s(1), Input::Change(ids(&[voters, learners].concat())));
    assert!(!rejected(&outputs), "the change was accepted");
    let target = group.cores[&s(1)].last_index();
    (group, target)
}

/// Whether the message carries entries to server 4.
fn fills_4(to: ServerId, message: &Message) -> bool {
    to == s(4) && matches!(message, Message::AppendEntries { entries, .. } if !entries.is_empty())
}

/// Two servers join in one change. Server 4 ends its round, and then its store is lost. The
/// leader hears the next one, which is empty, and forgets the server's progress (D-042). It
/// keeps the round. So once 5 has ended its own, the joint entry names 4 too, whose leader
/// knows that it holds nothing. The check names the entry. A leader that takes back the round
/// is D-212's.
// D-216
#[test]
fn a_new_voter_whose_empty_store_its_leader_has_heard_fails_check_13() {
    let (mut group, target) = adding(&[4, 5], &config(Variant::Correct));
    let of_5 = |from: ServerId, to: ServerId| from == s(5) || to == s(5);
    group.settle_where(|from, to, _| !of_5(from, to));
    assert_eq!(group.rounds(4), [(0, target, true)], "4 has caught up");

    group.lose_store(s(4));
    // What the leader sends to fill the next store stays on its way.
    group.tick(s(1), 2);
    group.settle_where(|from, to, message| !of_5(from, to) && !fills_4(to, message));
    assert_eq!(group.resets(4), 1, "the leader has heard the next store");
    assert_eq!(group.check_13(), Ok(()), "no joint entry yet");
    group.settle_where(|_, to, message| !fills_4(to, message));

    assert!(group.takes_on(4));
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    let why = format!("before the learner's log reached its round target {target}");
    assert!(group.check_13().unwrap_err().ends_with(&why));
}

/// Server 4 joins alone. Its first store takes the change's no-op, and the answer is held on
/// the wire. The store is lost, and the leader hears the next one, which is empty. Then the held
/// answer comes and ends the round, and the joint entry names 4. The check names the entry.
// D-216
#[test]
fn a_new_voter_on_a_lost_stores_answer_behind_the_next_ones_fails_check_13() {
    let (mut group, target) = adding(&[4], &config(Variant::Correct));
    let answers = |from: ServerId, message: &Message| {
        from == s(4)
            && matches!(message, Message::AppendEntriesResponse { success: true, match_index, .. }
                if *match_index >= target)
    };
    group.settle_where(|from, _, message| !answers(from, message));
    assert_eq!(group.cores[&s(4)].last_index(), target, "4 took the no-op");

    group.lose_store(s(4));
    group.tick(s(1), 2);
    group.settle_where(|from, to, message| !answers(from, message) && !fills_4(to, message));
    assert_eq!(group.resets(4), 1, "the leader has heard the next store");
    assert_eq!(group.rounds(4), [], "and no answer has ended the round");
    group.settle_where(|_, to, message| !fills_4(to, message));

    assert_eq!(group.rounds(4), [(0, target, true)]);
    assert!(group.takes_on(4));
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    let why = format!("before the learner's log reached its round target {target}");
    assert!(group.check_13().unwrap_err().ends_with(&why));
}

/// The same leader after server 4 has lost two stores. It heard the first one, which was empty.
/// The second took the change's no-op, and is lost too before the leader hears it. By its
/// answers the leader learns that the first is gone, and nothing of what came after. So the
/// joint entry rests on what the leader knows, and the check passes it.
// D-216
#[test]
fn a_new_voter_whose_loss_its_leader_has_not_heard_passes_check_13() {
    let whole = RaftConfig {
        max_batch: 8,
        ..config(Variant::Correct)
    };
    let (mut group, target) = adding(&[4], &whole);
    // The first store refuses the no-op, which does not fit an empty log. The leader hears that,
    // and the whole log that it sends then comes to the second store.
    for _ in 0..2 {
        group.deliver_where(&|_, _, _| true);
    }
    group.lose_store(s(4));
    group.settle_where(|from, _, _| from != s(4));
    assert_eq!(
        group.cores[&s(4)].last_index(),
        target,
        "the second took the no-op"
    );

    group.lose_store(s(4));
    group.settle_where(|_, to, _| to != s(4));
    assert_eq!(group.resets(4), 1, "the leader has heard the second");
    assert_eq!(group.rounds(4), [(0, target, true)]);
    assert!(group.takes_on(4));
    assert_eq!(
        group.cores[&s(4)].last_index(),
        0,
        "the third holds nothing"
    );
    assert_eq!(group.check_13(), Ok(()));
}

/// What server 4 answers leader 1 while it has no store, as a placeholder does or a refused
/// server.
fn without_a_store(group: &Group) -> Input {
    Input::Message {
        from: s(4),
        message: Message::AppendEntriesResponse {
            term: group.cores[&s(1)].term(),
            success: false,
            prev_index: 0,
            match_index: 0,
            hint: 1,
            echo: 0,
            local: 0,
            incarnation: 0,
            refused: true,
        },
        now: 0,
    }
}

/// Two servers join in one change, and server 4 loses its store after it has ended its round.
/// It has no other one yet, and says so. The leader keeps the round all the same, and names 4
/// once 5 has ended its own. The check names the entry.
// D-216
#[test]
fn a_new_voter_that_has_said_that_it_has_no_store_fails_check_13() {
    let (mut group, target) = adding(&[4, 5], &config(Variant::Correct));
    let of = |id: ServerId, from: ServerId, to: ServerId| from == id || to == id;
    group.settle_where(|from, to, _| !of(s(5), from, to));
    assert_eq!(group.rounds(4), [(0, target, true)], "4 has caught up");

    group.lose_store(s(4));
    let answer = without_a_store(&group);
    group.step(s(1), answer);
    assert_eq!(group.resets(4), 1, "the leader has heard that 4 has none");
    group.tick(s(1), 2);
    group.settle_where(|from, to, _| !of(s(4), from, to));

    assert!(group.takes_on(4));
    let why = format!("before the learner's log reached its round target {target}");
    assert!(group.check_13().unwrap_err().ends_with(&why));
}

/// Server 4 joins alone, and an answer from before it had a store comes late: behind the first
/// answer of the store that it has now, and before the one that ends the round. That store is
/// lost by then, and the leader has not heard so. Its joint entry rests on what it knows, and
/// the check passes it.
// D-216
#[test]
fn a_new_voter_whose_answer_from_before_its_store_comes_late_passes_check_13() {
    let whole = RaftConfig {
        max_batch: 8,
        ..config(Variant::Correct)
    };
    let (mut group, target) = adding(&[4], &whole);
    // The trace names the store that takes the first one's place. It refuses the no-op, which
    // does not fit an empty log. The leader hears that, and sends the whole log.
    group.lose_store(s(4));
    for _ in 0..2 {
        group.deliver_where(&|_, _, _| true);
    }
    group.settle_where(|from, _, _| from != s(4));
    assert_eq!(group.cores[&s(4)].last_index(), target, "4 took the no-op");
    group.lose_store(s(4));

    let answer = without_a_store(&group);
    group.step(s(1), answer);
    assert_eq!(group.resets(4), 1, "the leader has heard that 4 has none");
    assert_eq!(group.rounds(4), [], "and no answer has ended the round");
    group.settle_where(|_, to, _| to != s(4));

    assert_eq!(group.resets(4), 2, "then it has heard the store");
    assert_eq!(group.rounds(4), [(0, target, true)]);
    assert!(group.takes_on(4));
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    assert_eq!(group.check_13(), Ok(()));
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
    let (mut group, success, c_new) = re_added_behind_a_held_success(&config(Variant::Correct));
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
    let (mut group, success, c_new) = re_added_behind_a_held_success(&config(Variant::Correct));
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

/// The early joint entry (`RaftConfig::joint_before_caught_up`), on and off. The leader
/// of {1, 2, 3} is asked to add 4, whose log is empty. On, the step that accepts the
/// change appends the joint entry and nothing before it, and the change completes with no
/// round of 4's. Off, that step appends D-196's no-op alone, the joint entry comes after
/// it, and 4's round to the no-op is what brings it. Either way the step sends 4 what it
/// appended, and 4 ends with the leader's log: what is early is the vote alone.
// D-169
#[test]
fn an_early_joint_entry_has_no_round_and_no_no_op_before_it() {
    let new = ids(&[1, 2, 3, 4]);
    let joint = Payload::Config(Configuration {
        new_voters: Some(new.clone()),
        ..Configuration::of(&ids(&[1, 2, 3]))
    });
    let last = Payload::Config(Configuration::of(&new));
    for early in [true, false] {
        let mut group = Group::with_config(
            &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
            &RaftConfig {
                joint_before_caught_up: early,
                ..config(Variant::Correct)
            },
        );
        group.elect(s(1));
        group.settle();
        group.apply_committed(s(1));
        let before = group.cores[&s(1)].last_index();
        let appended = |group: &Group| -> Vec<Payload> {
            let log = group.cores[&s(1)].log().iter();
            log.filter(|entry| entry.index > before)
                .map(|entry| entry.payload.clone())
                .collect()
        };

        let outputs = group.step(s(1), Input::Change(new.clone()));
        assert!(
            !rejected(&outputs),
            "early {early}: the change was accepted"
        );
        let first = if early { &joint } else { &Payload::Noop };
        assert_eq!(
            appended(&group),
            std::slice::from_ref(first),
            "early {early}: what the accepting step appended"
        );
        assert!(
            outputs.iter().any(|output| matches!(output,
                Output::Send { to, message: Message::AppendEntries { prev_index, entries, .. } }
                    if *to == s(4) && *prev_index == before
                        && entries.iter().any(|entry| entry.payload == *first))),
            "early {early}: the accepting step sends it to 4: {outputs:?}"
        );
        assert_eq!(
            group.membership(s(1)).new_voters.is_some(),
            early,
            "early {early}: whether the joint entry is in force with 4's log empty"
        );
        assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing yet");

        group.settle();
        let (rounds, entries) = if early {
            (vec![], vec![joint.clone(), last.clone()])
        } else {
            let noop = before + 1;
            let all = vec![Payload::Noop, joint.clone(), last.clone()];
            (vec![(0, noop, true)], all)
        };
        assert_eq!(group.rounds(4), rounds, "early {early}: 4's rounds");
        assert_eq!(
            appended(&group),
            entries,
            "early {early}: the change's entries"
        );
        assert_eq!(
            group.membership(s(1)),
            &Configuration::of(&new),
            "early {early}: the change completed"
        );
        assert_eq!(
            group.cores[&s(4)].log(),
            group.cores[&s(1)].log(),
            "early {early}: 4 holds the leader's log"
        );
    }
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

#[test]
fn rev13_a_crash_cut_the_removal_and_the_leader_heard_that_there_is_no_store() {
    let (mut group, target) = adding(&[4, 5], &config(Variant::Correct));
    let of = |id: ServerId, from: ServerId, to: ServerId| from == id || to == id;
    group.settle_where(|from, to, _| !of(s(5), from, to));
    group.reseed(s(4));
    group.events.push(TraceEvent::NodeCrashed { node: ananke_env::NodeId::new(4) });
    group.events.push(TraceEvent::RangesRestated { ranges: vec![], run: 1 });
    let answer = without_a_store(&group);
    group.step(s(1), answer);
    group.tick(s(1), 2);
    group.settle_where(|from, to, _| !of(s(4), from, to));
    println!("REV13 cut removal: target {target}, named {}, resets {}, check 13 {:?}", group.takes_on(4), group.resets(4), group.check_13());
}

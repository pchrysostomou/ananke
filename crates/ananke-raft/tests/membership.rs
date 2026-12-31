//! Joint-consensus membership changes against the pure core (RAFT.md §1, thesis
//! §4.3), no simulator: a handful of cores stepped by hand with messages delivered
//! in the order each scenario needs. The joint entry commits only with majorities
//! of both voter sets and an election while joint needs both; a leader outside
//! `C_new` drives the change but does not count itself and steps down once `C_new`
//! commits; one change is in flight at a time; a change is under way, for a split's
//! refusal, from its acceptance until `C_new` commits, and names the servers it adds
//! until its joint entry does (D-166); a learner's first catch-up
//! round runs to a no-op the leader appends as it accepts the change, so an answer
//! sent before the acceptance ends no round, and a round is judged on what the
//! answer that ends it acknowledged (D-196); a leader with the early joint entry has
//! neither the round nor the no-op (D-169); a truncation reverts the
//! configuration to the latest surviving entry; a replica that a node makes after it
//! deleted another one goes on in that one's last term, or it counts the votes that
//! were given to it (D-211); a change that stopped half way leaves a server that can
//! lead, also where the last configuration leaves that server out, and it is silent
//! once it knows that it is out (D-213); until then a removed server can win one term,
//! also with what was written after its removal; each late copy of a vote request keeps
//! the name of a leader that is gone for one timeout more; a leader that an answer
//! deposes waits the election timeout that it had drawn, also where its own configuration
//! leaves it out (D-219); and the buggy variant that counts one merged majority is shown
//! breaking its rule at the core level, before the simulator sees it (CONTRIBUTING.md, the pair
//! rule).

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants};
use ananke_raft::invariants;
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
    /// the send (D-042). A server's first store has the number 1, as a server numbers
    /// it (`FIRST_INCARNATION`), and each [`Group::reseed`] gives the next number. The
    /// core reads only whether the number changed (D-087). Check 13 reads 0 as a
    /// server that has no store (D-216).
    incarnations: BTreeMap<ServerId, u64>,
    /// The reads that the cores confirmed: the server, the read, and whether its lease did.
    ready: Vec<(ServerId, u64, bool)>,
    /// Every server's clock. While it stands at 0 an answer confirms no read and promises
    /// no lease.
    now: u64,
    /// What the cores have asked of their snapshot tasks, oldest first. The harness
    /// has no such task: a test that needs one answers for it.
    asked: Vec<(ServerId, SnapshotAction)>,
    /// The answers that were delivered: before which record of the trace, to whom, and what they
    /// say to check 13. A core here steps with the delivery.
    // D-237
    answers: Vec<(usize, ServerId, invariants::Answer)>,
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
        // A server's start states which store it runs on, and check 13 knows a store by that.
        // D-237
        let starts = members.iter().map(|&(id, _)| TraceEvent::RaftRecovered {
            server: id,
            range: config.range,
            term: 0,
            applied: 0,
            last_index: 0,
            incarnation: 1,
            state: RecoveredAs::Neither,
        });
        Self {
            cores,
            inbox: Vec::new(),
            events: starts.collect(),
            incarnations: BTreeMap::new(),
            ready: Vec::new(),
            now: 0,
            asked: Vec::new(),
            answers: Vec::new(),
        }
    }

    fn step(&mut self, id: ServerId, input: Input) -> Vec<Output> {
        if let Input::Message { from, message, .. } = &input {
            let range = self.cores[&id].config().range;
            let answer = invariants::Answer::of(range, from.0, message);
            let at = self.events.len();
            self.answers.extend(answer.map(|answer| (at, id, answer)));
        }
        let outputs = self.cores.get_mut(&id).expect("a member").step(input);
        for output in &outputs {
            match output {
                Output::Send { to, message } => {
                    let mut message = message.clone();
                    match &mut message {
                        Message::AppendEntries { sent, .. } => *sent = self.now,
                        Message::AppendEntriesResponse { incarnation, .. } => {
                            // D-276: a replica that stalled answers as one with no store.
                            let none = *incarnation == ananke_raft::message::NO_STORE;
                            *incarnation = if none { 0 } else { self.incarnation(id) };
                        }
                        _ => {}
                    }
                    self.inbox.push((id, *to, message));
                }
                Output::Trace(event) => self.events.push(event.clone()),
                Output::ReadReady {
                    id: read, lease, ..
                } => self.ready.push((id, *read, *lease)),
                Output::Snapshot(action) => self.asked.push((id, action.clone())),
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

    /// A checker that asks check 13 by the answers that were delivered.
    fn checker(&self) -> invariants::Checker {
        self.strict().with_deliveries()
    }

    /// A checker that asks check 13 with its strict question.
    // D-237
    fn strict(&self) -> invariants::Checker {
        let minimum = self.cores[&s(1)].config().election_ticks.0;
        invariants::Checker::for_membership(3, minimum)
    }

    /// `checker` over the trace, and over the answers where they were delivered. The records that
    /// name no server are leader 1's.
    fn checked(&self, mut checker: invariants::Checker) -> invariants::Checker {
        let mut answers = self.answers.iter().peekable();
        for (at, event) in self.events.iter().enumerate() {
            while let Some((_, to, answer)) = answers.next_if(|(before, ..)| *before <= at) {
                checker.delivered(to.0, *answer);
            }
            checker.push(invariants::Traced::new(Some(1), event));
        }
        checker
    }

    /// What check 13 says of the trace.
    fn check_13(&self) -> Result<(), String> {
        self.checked(self.checker()).incoming_voters()
    }

    /// The same by the leader's own word for what it has heard, with no answer given.
    // D-237
    fn by_its_word(&self) -> Result<(), String> {
        let mut checker = self.checker();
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
                let now = self.now;
                self.step(to, Input::Message { from, message, now });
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
    committed_once(&config(variant))
}

/// [`before_the_change`] with these parameters of the cores.
fn committed_once(config: &RaftConfig) -> Group {
    let mut group = Group::with_config(
        &[
            (1, &[1, 2, 3]),
            (2, &[1, 2, 3]),
            (3, &[1, 2, 3]),
            (4, &[]),
            (5, &[]),
        ],
        config,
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
                        asker: None,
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

/// `Raft::change_in_flight` names the voters a leader was asked for, and the learners
/// among them, from the moment it accepts the change until it appends the joint entry.
/// The configuration in force takes over there: it names nobody the change adds before
/// that entry and all of them from it on, so one of the two always names a server the
/// change adds. The accessor is empty on every other server, for a change that only
/// removes, whose joint entry is appended at once, and after a step-down, which abandons
/// the change. A leader reads both before it answers a node that asks whether the range
/// dropped its replica.
// D-166
#[test]
fn a_change_in_flight_names_whom_it_adds_until_the_joint_entry_does() {
    let in_flight = |group: &Group, id: u64| {
        group.cores[&s(id)]
            .change_in_flight()
            .map(|change| (change.new_voters.to_vec(), change.learners))
    };
    // Whether the leader's configuration in force names 4 and 5, the servers added.
    let added = |group: &Group| [4, 5].map(|id| group.membership(s(1)).is_voter(s(id)));

    let mut group = before_the_change(Variant::Correct);
    assert_eq!(in_flight(&group, 1), None, "no change asked");

    // 2 leaves and 4 and 5 join, asked out of order: 4 and 5 catch up as learners.
    let outputs = group.step(s(1), Input::Change(ids(&[5, 1, 4, 3])));
    assert!(!rejected(&outputs), "the change was accepted");
    assert_eq!(
        in_flight(&group, 1),
        Some((ids(&[1, 3, 4, 5]), ids(&[4, 5]))),
        "the voters asked for, and the two the configuration in force does not name"
    );
    assert_eq!(
        added(&group),
        [false, false],
        "nothing in the log names them"
    );
    for id in 2..=5 {
        assert_eq!(in_flight(&group, id), None, "server {id} does not lead it");
    }

    // Caught up: the joint entry is appended, and held back in flight.
    group.settle_where(|_, _, m| !carries_config(m));
    assert!(
        group.membership(s(1)).new_voters.is_some(),
        "the joint entry is in force on the leader"
    );
    assert_eq!(in_flight(&group, 1), None, "the change is the log's now");
    assert_eq!(added(&group), [true, true], "the joint entry names them");

    // A change that only removes: its joint entry is appended as it is accepted.
    let mut group = before_the_change(Variant::Correct);
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2])));
    assert!(!rejected(&outputs), "the change was accepted");
    assert_eq!(group.membership(s(1)).new_voters, Some(ids(&[1, 2])));
    assert_eq!(in_flight(&group, 1), None, "no server catches up");

    // A leader that hears of a later term steps down, and its change with it.
    let mut group = before_the_change(Variant::Correct);
    group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])));
    assert_eq!(in_flight(&group, 1), Some((ids(&[1, 2, 3, 4]), ids(&[4]))));
    let term = group.cores[&s(1)].term() + 1;
    group.step(
        s(1),
        Input::Message {
            from: s(2),
            message: Message::RequestVoteResponse {
                term,
                granted: false,
                asker: None,
            },
            now: 0,
        },
    );
    assert_eq!(group.cores[&s(1)].role(), Role::Follower);
    assert_eq!(
        in_flight(&group, 1),
        None,
        "a step-down abandons the change"
    );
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
                    kept: None,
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

/// The correct leader has taken back the round of server 4, and it names nobody. Once 4 has
/// taken the log again it ends another round, and check 13 passes the joint entry that names it.
// D-212, D-216
fn names_4_once_it_is_filled(mut group: Group) {
    assert!(!group.takes_on(4), "the leader waits");
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    group.settle();
    assert!(group.takes_on(4));
    assert_eq!(group.check_13(), Ok(()));
}

/// Leader 1's joint entry names server 4, whose own log does not hold the target. No answer that
/// the leader had says so, and it went by all of them. So check 13 passes the entry, and the
/// strict question alone names it.
// D-216
// D-237: by the answers that were delivered.
fn the_strict_question_alone_names_4(group: &Group, target: Index) {
    assert!(group.takes_on(4));
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    assert_eq!(group.checked(group.checker()).verdict(), Ok(()));
    let why = format!("when the learner's own log no longer held its round target {target}");
    let verdict = group.checked(group.strict()).verdict();
    assert!(
        verdict.as_ref().is_err_and(|said| said.ends_with(&why)),
        "{verdict:?}"
    );
}

/// What check 13 says of a joint entry of a leader that had the answer of a later store and did
/// not go by it.
// D-237
fn had_the_answer(target: Index) -> String {
    format!(
        "though it had the learner's answer that the store which reached its round target {target} \
         was gone"
    )
}

/// Two servers join in one change. Server 4 ends its round, and then its store is lost. The
/// leader hears the next one, which is empty, and forgets the server's progress (D-042). The
/// leader before D-212 keeps the round. So once 5 has ended its own, the joint entry names 4
/// too, whose leader knows that it holds nothing. The check names the entry. The correct leader
/// takes the round back.
///
/// A leader that ignores the answer of another store names 4 as well, and it never says that it
/// has heard one. By its word alone the entry passes. The check names it by the answer that was
/// delivered.
// D-216
// D-237: by the answers that were delivered.
#[test]
fn a_new_voter_whose_empty_store_its_leader_has_heard_fails_check_13() {
    for leader in [
        Variant::ReseededCountsAtOnce,
        Variant::IgnoreIncarnation,
        Variant::Correct,
    ] {
        let (mut group, target) = adding(&[4, 5], &config(leader));
        let of_5 = |from: ServerId, to: ServerId| from == s(5) || to == s(5);
        group.settle_where(|from, to, _| !of_5(from, to));
        assert_eq!(group.rounds(4), [(0, target, true)], "4 has caught up");

        group.lose_store(s(4));
        // What the leader sends to fill the next store stays on its way.
        group.tick(s(1), 2);
        group.settle_where(|from, to, message| !of_5(from, to) && !fills_4(to, message));
        let says_so = leader != Variant::IgnoreIncarnation;
        let resets = usize::from(says_so);
        assert_eq!(
            group.resets(4),
            resets,
            "{leader:?} has heard the next store"
        );
        assert_eq!(group.check_13(), Ok(()), "no joint entry yet");
        group.settle_where(|_, to, message| !fills_4(to, message));

        if leader == Variant::Correct {
            names_4_once_it_is_filled(group);
            continue;
        }
        if !says_so {
            assert!(group.takes_on(4));
            assert_eq!(group.by_its_word(), Ok(()));
            let why = group.check_13().unwrap_err();
            assert!(why.ends_with(&had_the_answer(target)), "{why}");
            continue;
        }
        assert!(group.takes_on(4));
        assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
        let why = format!("before the learner's log reached its round target {target}");
        assert!(group.check_13().unwrap_err().ends_with(&why));
    }
}

/// Server 4 joins alone. Its first store takes the change's no-op, and the answer is held on
/// the wire. The store is lost, and the leader hears the next one, which is empty. Then the held
/// answer comes. It ends the round, and the joint entry names 4. The check names the entry.
/// So does the leader before D-231, which takes back a round that is still open only at an answer
/// with the re-seeded mark. The correct one takes it back at the change of the store.
// D-212, D-216, D-231
#[test]
fn a_new_voter_on_a_lost_stores_answer_behind_the_next_ones_fails_check_13() {
    for leader in [
        Variant::ReseededCountsAtOnce,
        Variant::LostStoreEndsTheOpenRound,
        Variant::Correct,
    ] {
        a_lost_stores_answer_comes_behind_the_next_ones(leader);
    }
}

/// The run of the test above with one leader.
// D-216
fn a_lost_stores_answer_comes_behind_the_next_ones(leader: Variant) {
    let (mut group, target) = adding(&[4], &config(leader));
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

    if leader == Variant::Correct {
        assert_eq!(group.rounds(4), [], "the late answer ends no round");
        return names_4_once_it_is_filled(group);
    }
    assert_eq!(group.rounds(4), [(0, target, true)]);
    assert!(group.takes_on(4));
    assert_eq!(group.cores[&s(4)].last_index(), 0, "4 holds nothing");
    let why = format!("before the learner's log reached its round target {target}");
    assert!(group.check_13().unwrap_err().ends_with(&why));
}

/// What leader 1 hears next of a server, with the number of the store that says it.
#[derive(Clone, Copy, Debug)]
enum Says {
    /// It has no store, and its answer has no re-seeded mark: a placeholder's on a node that
    /// lost nothing.
    HasNone,
    /// It refuses an append.
    Refuses(u64),
    /// The same with the re-seeded mark (D-212).
    Marked(u64),
    /// It holds the log up to this index.
    Holds(u64, Index),
    /// A snapshot was installed on it up to this index.
    Installed(u64, Index),
}

/// Leader 1 hears this of server `from`. What it sends is of no interest here.
fn hears(group: &mut Group, from: u64, says: Says) {
    let answer = |success, match_index, incarnation, reseeded| Input::Message {
        from: s(from),
        message: Message::AppendEntriesResponse {
            term: group.cores[&s(1)].term(),
            success,
            prev_index: match_index,
            match_index,
            hint: 1,
            echo: 0,
            local: 0,
            incarnation,
            refused: incarnation == 0,
            reseeded,
        },
        now: 0,
    };
    let input = match says {
        Says::HasNone => answer(false, 0, 0, false),
        Says::Refuses(store) => answer(false, 0, store, false),
        Says::Marked(store) => answer(false, 0, store, true),
        Says::Holds(store, index) => answer(true, index, store, false),
        Says::Installed(incarnation, index) => Input::SnapshotInstalled {
            to: s(from),
            index,
            incarnation,
        },
    };
    group.step(s(1), input);
}

/// Which answer ends the open round of a server that joins. Store 7 holds the round's target,
/// and its answer that says so comes last. Where the leader heard another store since it last
/// heard store 7, or that there is none, the answer may be a late one of a store that is lost.
/// It ends no round, and the leader starts the catch-up over. That holds too where an older
/// answer of store 7, or that of its install, comes late first and puts the store's number back.
/// Where the server has said that it has none and store 7 is new after that, nothing was lost,
/// and the round ends: a late answer of a replica that was removed before the change is in front
/// of it in D-211's re-adds.
// D-231
#[test]
fn a_late_answer_of_a_lost_store_ends_no_round() {
    use Says::{HasNone, Holds, Installed, Refuses};
    let ends: [&[Says]; 6] = [
        &[],
        &[HasNone],
        &[Refuses(7)],
        &[HasNone, Installed(7, 1)],
        &[Holds(8, 1), HasNone, Installed(7, 1)],
        &[Holds(8, 1), HasNone],
    ];
    let ends_none: [&[Says]; 11] = [
        &[Refuses(8)],
        &[Refuses(7), Refuses(8)],
        &[Refuses(7), Installed(8, 1)],
        &[Refuses(7), Holds(8, 1)],
        &[Refuses(7), Refuses(8), Refuses(7)],
        &[Refuses(7), Refuses(8), Installed(7, 1)],
        &[Refuses(7), HasNone],
        &[Refuses(7), HasNone, Refuses(8), HasNone],
        &[Refuses(7), HasNone, Installed(8, 1), HasNone],
        &[HasNone, Refuses(7), HasNone, Holds(8, 1), HasNone],
        &[Refuses(7), HasNone, Refuses(8), HasNone, HasNone],
    ];
    let run = |variant: Variant, before: &[Says]| {
        let (mut group, target) = adding(&[4], &config(variant));
        for &says in before {
            hears(&mut group, 4, says);
            assert!(!group.takes_on(4), "{before:?}");
        }
        hears(&mut group, 4, Holds(7, target));
        group
    };
    // Every row is asked before the test fails, so that its output shows each one that is wrong.
    let stays_open = |before: &&&[Says]| !run(Variant::Correct, before).takes_on(4);
    let kept: Vec<_> = ends.iter().filter(stays_open).collect();
    let ended: Vec<_> = ends_none.iter().filter(|row| !stays_open(row)).collect();
    assert!(
        kept.is_empty() && ended.is_empty(),
        "the round stays open after {kept:?}, and a late answer ends it after {ended:?}"
    );
    for before in ends_none {
        let mut group = run(Variant::Correct, before);
        // The store that is there takes the no-op behind which the catch-up starts over.
        let last = group.cores[&s(1)].last_index();
        hears(&mut group, 4, Refuses(8));
        hears(&mut group, 4, Holds(8, last));
        assert!(
            !group.takes_on(4),
            "{before:?}: another store than the last"
        );
        let last = group.cores[&s(1)].last_index();
        hears(&mut group, 4, Holds(8, last));
        assert!(group.takes_on(4), "{before:?}");
        let as_built = run(Variant::LostStoreEndsTheOpenRound, before);
        assert!(as_built.takes_on(4), "{before:?}: the leader before");
    }
}

/// Two late answers of no store hide no lost store. Server 4's placeholder answers twice before
/// its first store is there, and both answers come late. That store takes the target, and it is
/// lost while its answer is on the way. The leader hears the first store, none, the next store,
/// none, and then the late answer. It knows the first store again, so no round ends, and no joint
/// entry names a server whose log is empty.
// D-231
#[test]
fn a_lost_store_is_known_again_behind_two_late_answers_of_none() {
    let (mut group, target) = adding(&[4], &config(Variant::Correct));
    let holds_it = |from: ServerId, message: &Message| {
        from == s(4)
            && matches!(message, Message::AppendEntriesResponse { success: true, match_index, .. }
                if *match_index >= target)
    };
    group.settle_where(|from, _, message| !holds_it(from, message));
    assert_eq!(group.cores[&s(4)].last_index(), target, "4 took the target");
    group.lose_store(s(4));
    hears(&mut group, 4, Says::HasNone);
    group.tick(s(1), 2);
    group.settle_where(|from, to, message| !holds_it(from, message) && !fills_4(to, message));
    assert_eq!(group.rounds(4), [], "no answer has ended the round");
    assert_eq!(group.resets(4), 2, "none, and then the next store");
    hears(&mut group, 4, Says::HasNone);
    group.settle_where(|_, to, message| !fills_4(to, message));
    names_4_once_it_is_filled(group);
}

/// A server that has caught up waits for the fence of a voter that stays, and meanwhile a
/// snapshot is installed on another store of it. What it came to is taken back, so the commit of
/// the fence brings no joint entry in.
// D-231
#[test]
fn an_install_on_another_store_takes_back_a_server_that_waits_for_a_fence() {
    let (mut group, target) = adding(&[4], &config(Variant::Correct));
    hears(&mut group, 3, Says::Marked(9));
    let fence = group.cores[&s(1)].last_index();
    hears(&mut group, 4, Says::Holds(7, target));
    assert_eq!(group.rounds(4), [(0, target, true)], "4 has caught up");
    hears(&mut group, 4, Says::Installed(8, 1));
    assert!(!joint(&group), "the fence is open");
    hears(&mut group, 2, Says::Holds(1, fence));
    assert_eq!(group.commit(s(1)), fence, "the fence is committed");
    assert!(
        !joint(&group),
        "4 is on another store than the one that caught up"
    );
}

/// Whether leader 1's configuration is joint.
fn joint(group: &Group) -> bool {
    group.cores[&s(1)].membership().new_voters.is_some()
}

/// The joint entry of a change that brings server 4 in waits for three things: server 4 has
/// caught up, the host has said where it is (D-223), and the fence behind voter 3, which stays,
/// is committed. They come in each of the six orders. The entry goes in with the last one and not
/// before. Where that is the host's word, the learner ends one round more first.
// D-231, D-223
#[test]
fn the_joint_entry_waits_for_a_voters_fence_and_for_the_address_at_once() {
    let orders = [
        ["fence", "word", "learner"],
        ["fence", "learner", "word"],
        ["word", "fence", "learner"],
        ["word", "learner", "fence"],
        ["learner", "fence", "word"],
        ["learner", "word", "fence"],
    ];
    let run = |variant: Variant, order: [&str; 3]| {
        let config = RaftConfig {
            host_tells_addresses: true,
            ..config(variant)
        };
        let (mut group, target) = adding(&[4], &config);
        hears(&mut group, 3, Says::Marked(9));
        let fence = group.cores[&s(1)].last_index();
        assert_eq!(fence, target + 1, "a fence behind voter 3");
        let mut goes_in_with = None;
        for (at, what) in order.into_iter().enumerate() {
            match what {
                "fence" => hears(&mut group, 2, Says::Holds(1, fence)),
                "learner" => hears(&mut group, 4, Says::Holds(7, target)),
                _ => {
                    let core = group.cores.get_mut(&s(1)).expect("a leader");
                    core.tell_address(s(4), Some(Bytes::from_static(b"10.0.0.4:7000")));
                    if order[..at].contains(&"learner") {
                        hears(&mut group, 4, Says::Holds(7, fence));
                    }
                }
            }
            if joint(&group) && goes_in_with.is_none() {
                goes_in_with = Some(at);
            }
        }
        goes_in_with
    };
    for order in orders {
        assert_eq!(run(Variant::Correct, order), Some(2), "{order:?}");
        let last = order.iter().rposition(|what| *what != "fence");
        let as_built = run(Variant::JointEntryBesideAnOpenFence, order);
        assert_eq!(as_built, last, "{order:?}: the leader before");
    }
}

/// A change that brings nobody in waits for the fence of a voter that stays as well, and the
/// commit of that fence brings its joint entry in. Meanwhile it is a change under way: another
/// one is refused. With no fence open the entry goes in as the change is accepted.
// D-231
#[test]
fn a_change_that_only_removes_waits_for_an_open_fence() {
    let run = |variant: Variant, fenced: bool| {
        let voters: &[u64] = &[1, 2, 3];
        let members = [(1, voters), (2, voters), (3, voters)];
        let mut group = Group::with_config(&members, &config(variant));
        group.elect(s(1));
        group.settle();
        group.apply_committed(s(1));
        if fenced {
            hears(&mut group, 3, Says::Marked(9));
        }
        let outputs = group.step(s(1), Input::Change(ids(&[1, 3])));
        assert!(!rejected(&outputs), "the change was accepted");
        group
    };
    assert!(joint(&run(Variant::Correct, false)));
    assert!(joint(&run(Variant::JointEntryBesideAnOpenFence, true)));
    let mut group = run(Variant::Correct, true);
    assert!(!joint(&group));
    let core = &group.cores[&s(1)];
    let change = core.change_in_flight().expect("it is under way");
    assert_eq!(change.new_voters, ids(&[1, 3]));
    assert!(core.changing() && change.learners.is_empty());
    let fence = core.last_index();
    assert!(rejected(&group.step(s(1), Input::Change(ids(&[1, 2])))));
    assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 3])))));
    assert_eq!(group.cores[&s(1)].last_index(), fence, "nothing was added");
    hears(&mut group, 2, Says::Holds(1, fence));
    assert!(joint(&group), "the fence is committed");
}

/// The same leader after server 4 has lost two stores. It heard the first one, which was empty.
/// The second took the change's no-op, and is lost too before the leader hears it. By its
/// answers the leader learns that the first is gone, and nothing of what came after. So the
/// joint entry rests on what the leader knows, and the strict question alone names it.
// D-216
#[test]
fn a_new_voter_whose_loss_its_leader_has_not_heard_fails_the_strict_question_alone() {
    let whole = RaftConfig {
        max_batch: 8,
        ..config(Variant::ReseededCountsAtOnce)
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
    the_strict_question_alone_names_4(&group, target);
}

/// A random world: servers 4 and 5 join in one change of leader 1, over deliveries that `seed`
/// draws, and 4 loses its store at a random step. The world is the same for every leader up to
/// the first step in which two leaders differ.
// #386
fn world(seed: u64, leader: Variants) -> Group {
    let state = std::cell::Cell::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let draw = |below: u64| {
        let mut x = state.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        (x >> 20) % below
    };
    let (mut group, _) = adding(&[4, 5], &config(leader));
    let lose = draw(24);
    let (of_4, of_5) = (30 + draw(70), 5 + draw(95));
    for step in 0..60 {
        if step == lose {
            group.lose_store(s(4));
        }
        group.deliver_where(&|from, to, _| {
            let one = |id| from == s(id) || to == s(id);
            draw(100)
                < if one(5) {
                    of_5
                } else if one(4) {
                    of_4
                } else {
                    80
                }
        });
        if step % 3 == 0 {
            group.tick(s(1), 1);
        }
        if step % 5 == 0 && group.cores[&s(1)].role() == Role::Leader {
            group.propose(s(1), "w");
        }
    }
    group
}

/// How many worlds [`check_13_names_exactly_the_worlds_whose_leader_had_a_later_stores_answer`]
/// draws for each leader.
// #386: 20,000 in the run that D-237 names.
const WORLDS: u64 = 2_000;

/// How the worlds of one leader came out.
// #386, D-237
#[derive(Default)]
struct Worlds {
    /// The joint entry names 4 while 4's own log lacks the round's target, an answer of 4's
    /// later store had reached the leader, and check 13 names the entry.
    named: u64,
    /// The same entry with no such answer: check 13 passes it, and the correct leader's run is
    /// the same, record for record, up to and with it.
    like_the_correct: u64,
    /// The joint entry is right, since 4's own log holds the target. Check 13 passes it.
    right: u64,
    /// Those of `right` whose leader had an answer of the later store by then. That store took
    /// the log through the target as well.
    refilled: u64,
    /// No joint entry came, and check 13 has nothing to name.
    without: u64,
    /// Anything else.
    others: Vec<u64>,
}

/// In random worlds a joint entry takes on a server that has lost its store. Check 13 names the
/// entry exactly where an answer of the later store had reached the leader and that store does not
/// hold the target. Where no such answer had come, the correct leader's run is the same, record
/// for record, up to and with that joint entry. So nothing there tells the two leaders apart, and
/// the strict question, which names those worlds too, names the correct leader with them.
///
/// The harness asks for the answer itself, of the messages that it delivered, and not the check. A
/// core here steps with the delivery, so the margin is nothing.
///
/// The correct leader is named in no world. The one from before D-231 is: there the late answer of
/// the lost store ends the round behind an answer of the next one
/// ([`a_new_voter_on_a_lost_stores_answer_behind_the_next_ones_fails_check_13`]).
// #386, D-237
#[test]
fn check_13_names_exactly_the_worlds_whose_leader_had_a_later_stores_answer() {
    let of = Variants::of;
    let leaders = [
        ("the correct leader", Variants::correct()),
        ("before D-231", of(&[Variant::LostStoreEndsTheOpenRound])),
        ("before D-212", of(&[Variant::ReseededCountsAtOnce])),
        ("ignores a new store", of(&[Variant::IgnoreIncarnation])),
        (
            "ignores it, before D-212",
            of(&[Variant::IgnoreIncarnation, Variant::ReseededCountsAtOnce]),
        ),
    ];
    let mut came_out = leaders.map(|_| Worlds::default());
    for seed in 0..WORLDS {
        let correct = world(seed, Variants::correct());
        for ((_, leader), worlds) in leaders.iter().zip(&mut came_out) {
            let group = world(seed, *leader);
            let named = group.check_13().is_err();
            let joint = group.events.iter().position(|event| {
                matches!(
                    event,
                    TraceEvent::RaftConfig {
                        server: 1,
                        joint: true,
                        ..
                    }
                )
            });
            let Some(joint) = joint else {
                worlds.without += 1;
                worlds.others.extend(named.then_some(seed));
                continue;
            };
            // Server 4 lost its store once, so the one that it has at the end is the later one.
            let later = group.incarnation(s(4));
            let heard = group.answers.iter().any(|(before, to, answer)| {
                *before <= joint && (*to, answer.from, answer.incarnation) == (s(1), 4, later)
            });
            let lacks_the_target = group.checked(group.strict()).incoming_voters().is_err();
            let same = || correct.events.get(..=joint) == Some(&group.events[..=joint]);
            match (lacks_the_target, heard, named) {
                (true, true, true) => worlds.named += 1,
                (true, false, false) if same() => worlds.like_the_correct += 1,
                (false, _, false) => {
                    worlds.right += 1;
                    worlds.refilled += u64::from(heard);
                }
                _ => worlds.others.push(seed),
            }
        }
        assert_eq!(correct.check_13(), Ok(()), "world {seed}");
        assert_eq!(correct.by_its_word(), Ok(()), "world {seed}");
    }
    for ((name, _), worlds) in leaders.iter().zip(&came_out) {
        println!(
            "{WORLDS} worlds, {name}: named {}; not named and the same as the correct leader's up \
             to and with the joint entry {}; the joint entry is right {}, {} of them behind an \
             answer of the later store; no joint entry {}; anything else {}",
            worlds.named,
            worlds.like_the_correct,
            worlds.right,
            worlds.refilled,
            worlds.without,
            worlds.others.len(),
        );
        assert_eq!(worlds.others, [0; 0], "{name}");
    }
    let [correct, open_round, _, ignores, both] = &came_out;
    assert_eq!(correct.named, 0);
    assert!(open_round.named > 0);
    assert!(ignores.named > 0 && ignores.like_the_correct > 0);
    assert!(both.named > 0 && both.like_the_correct > 0);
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
            reseeded: false,
        },
        now: 0,
    }
}

/// Two servers join in one change, and server 4 loses its store after it has ended its round.
/// It has no other one yet, and says so. The leader before D-212 keeps the round all the same,
/// and names 4 once 5 has ended its own. The check names the entry. The correct leader takes the
/// round back.
// D-216
#[test]
fn a_new_voter_that_has_said_that_it_has_no_store_fails_check_13() {
    for leader in [Variant::ReseededCountsAtOnce, Variant::Correct] {
        let (mut group, target) = adding(&[4, 5], &config(leader));
        let of = |id: ServerId, from: ServerId, to: ServerId| from == id || to == id;
        group.settle_where(|from, to, _| !of(s(5), from, to));
        assert_eq!(group.rounds(4), [(0, target, true)], "4 has caught up");

        group.lose_store(s(4));
        let answer = without_a_store(&group);
        group.step(s(1), answer);
        assert_eq!(group.resets(4), 1, "the leader has heard that 4 has none");
        group.tick(s(1), 2);
        group.settle_where(|from, to, _| !of(s(4), from, to));

        if leader == Variant::Correct {
            names_4_once_it_is_filled(group);
            continue;
        }
        assert!(group.takes_on(4));
        let why = format!("before the learner's log reached its round target {target}");
        assert!(group.check_13().unwrap_err().ends_with(&why));
    }
}

/// Server 4 joins alone, and an answer from before it had a store comes late: behind the first
/// answer of the store that it has now, and before the one that ends the round. That store is
/// lost by then, and the leader has not heard so. Its joint entry rests on what it knows, and
/// the strict question alone names it.
// D-216
#[test]
fn a_new_voter_whose_answer_from_before_its_store_comes_late_fails_the_strict_question_alone() {
    let whole = RaftConfig {
        max_batch: 8,
        ..config(Variant::ReseededCountsAtOnce)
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
    the_strict_question_alone_names_4(&group, target);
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
    // incarnation, which resets the progress. The leader cannot tell which of the two
    // stores is the later one, so the round starts over behind one more no-op (D-231). It
    // ends on the new store's acknowledgement of that one, and the change completes.
    group.settle();
    assert_eq!(
        group.rounds(3),
        vec![(0, noop + 1, true)],
        "one round, from nothing to the second no-op"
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

    // The new store's next answer resets the progress again. The held success and this answer
    // each came from another store than the one before, so each has the round start over behind
    // one more no-op (D-231). It ends on the new store's acknowledgement of the last one, and
    // the change completes.
    group.settle();
    assert_eq!(
        group.rounds(3),
        vec![(0, noop + 2, true)],
        "one round, from nothing to the third no-op"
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

/// Servers 1 to 3, and 4 and 5 beside them, on cores that wait for the host to say where a
/// server is that joins. Server 1 leads.
// D-223: a configuration carries its voters' addresses.
fn group_that_is_told() -> Group {
    let told = RaftConfig {
        host_tells_addresses: true,
        ..config(Variant::Correct)
    };
    let three: &[u64] = &[1, 2, 3];
    let members = [(1, three), (2, three), (3, three), (4, &[]), (5, &[])];
    let mut group = Group::with_config(&members, &told);
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    group
}

/// The addresses of servers 4 and 5 that are in `of`. Nobody has a record of the others.
fn addresses(of: &[u64]) -> BTreeMap<ServerId, Bytes> {
    let recorded = of.iter().filter(|n| **n > 3);
    recorded
        .map(|&n| (s(n), Bytes::from(format!("10.0.0.{n}:7000"))))
        .collect()
}

/// Has `leader` take on `voters`. The servers that join, `joins`, catch up, and the leader
/// waits: it has no joint entry until it has been told of each. Then its heartbeats and what
/// follows from them go between the servers that `reaches` names.
// D-223: a configuration carries its voters' addresses.
fn change_told(
    group: &mut Group,
    leader: u64,
    voters: &[u64],
    joins: &[u64],
    reaches: impl Fn(u64) -> bool,
) {
    let before = group.membership(s(leader)).clone();
    let outputs = group.step(s(leader), Input::Change(ids(voters)));
    assert!(!rejected(&outputs), "{voters:?}: the change was accepted");
    group.settle();
    group.tick(s(leader), 4);
    group.settle();
    for &n in joins {
        let last = group.rounds(n).last().copied();
        assert!(last.is_some_and(|(_, _, done)| done), "{n} caught up");
    }
    assert_eq!(group.membership(s(leader)), &before, "the entry waits");
    let core = group.cores.get_mut(&s(leader)).expect("the leader");
    assert_eq!(core.addresses_wanted().collect::<Vec<_>>(), ids(joins));
    for &n in joins {
        core.tell_address(s(n), addresses(&[n]).remove(&s(n)));
    }
    // One that the change does not add is not kept.
    core.tell_address(s(9), Some(Bytes::from_static(b"10.0.0.9:7000")));
    assert_eq!(core.addresses_wanted().count(), 0);
    group.tick(s(leader), 4);
    group.settle_where(|from, to, _| reaches(from.0) && reaches(to.0));
}

/// A leader of {1, 2, 3} takes 4 on, later 5, and then has 2 and 3 back. Each joint entry waits
/// for the word on every server that joins, and the word that nobody has a record of 2 and 3
/// is one. The joint entry and `C_new` carry each address, on every server that has them, and
/// `C_new` takes them from the joint entry. A voter that leaves takes its address along, and
/// with no address left the configuration is the one of a group without any.
// D-223: a configuration carries its voters' addresses.
#[test]
fn a_configuration_carries_the_addresses_that_its_leader_was_told() {
    type Servers = &'static [u64];
    let mut group = group_that_is_told();
    assert_eq!(group.cores[&s(1)].addresses_wanted().count(), 0);
    let changes: [(Servers, Servers, Servers, Servers); 3] = [
        (&[1, 2, 4], &[4], &[4], &[4]),
        (&[1, 4, 5], &[5], &[4, 5], &[4, 5]),
        (&[1, 2, 3], &[2, 3], &[4, 5], &[]),
    ];
    for (voters, joins, in_joint, in_new) in changes {
        change_told(&mut group, 1, voters, joins, |_| true);
        group.apply_committed(s(1));
        for &n in voters {
            let log = group.cores[&s(n)].log().iter();
            let configurations: Vec<&Configuration> = log
                .filter_map(|entry| match &entry.payload {
                    Payload::Config(config) => Some(config),
                    _ => None,
                })
                .collect();
            let [.., joint, last] = configurations[..] else {
                panic!("{voters:?}: server {n} has no joint entry and `C_new`");
            };
            let named = format!("{voters:?}: server {n}");
            assert_eq!(joint.new_voters, Some(ids(voters)), "{named}");
            assert_eq!(joint.addresses, addresses(in_joint), "{named}");
            assert_eq!(last.voters, ids(voters), "{named}");
            assert_eq!(last.addresses, addresses(in_new), "{named}");
            assert_eq!(group.membership(s(n)), last, "{named}");
        }
    }
    assert_eq!(group.membership(s(1)), &Configuration::of(&ids(&[1, 2, 3])));
}

/// A server that had caught up and fell behind while its leader waited for the word on it does
/// not come into force at its first answer (thesis §4.2.1).
///
/// Leader 1 takes on 4 and 5 for 2 and 3. Both catch up, and only the word on 4 stays away. In
/// the wait 4 hears nothing, and the range takes eight writes. With the word both have one round
/// more to run, to the eighth write. Server 5 ends its round at its next answer, and that brings
/// no joint entry. The first answer of 4 acknowledges one write of the eight and brings none
/// either. The entry goes out once 4 has them all.
// D-223: a configuration carries its voters' addresses.
#[test]
fn a_learner_that_fell_behind_in_the_wait_for_its_address_catches_up_again() {
    let mut group = group_that_is_told();
    let before = group.membership(s(1)).clone();
    let tell = |group: &mut Group, n: u64| {
        let leader = group.cores.get_mut(&s(1)).expect("the leader");
        leader.tell_address(s(n), addresses(&[n]).remove(&s(n)));
    };
    let outputs = group.step(s(1), Input::Change(ids(&[1, 4, 5])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    group.settle();
    group.tick(s(1), 4);
    group.settle();
    for n in [4, 5] {
        assert_eq!(group.rounds(n), [(0, noop, true)], "{n} caught up");
    }
    tell(&mut group, 5);
    for value in 0..8 {
        group.step(s(1), Input::Propose(Bytes::from(vec![value])));
    }
    let without_4 = |from: ServerId, to: ServerId, _: &Message| from != s(4) && to != s(4);
    group.settle_where(without_4);
    tell(&mut group, 4);

    let last = group.cores[&s(1)].last_index();
    assert_eq!(last, noop + 8);
    group.tick(s(1), 4);
    group.settle_where(without_4);
    // The whole configuration: 1, 2, 3 and 5 could take the change to its end without 4.
    assert_eq!(group.membership(s(1)), &before, "4 has not answered");
    assert_eq!(group.rounds(5), [(0, noop, true), (noop, last, true)]);

    let first = std::cell::Cell::new(true);
    group.settle_where(|from, to, _| from == s(4) || to == s(4) && first.replace(false));
    assert_eq!(group.cores[&s(4)].last_index(), noop + 1, "one write of 8");
    assert_eq!(group.membership(s(1)), &before, "4 is seven writes behind");
    assert_eq!(group.rounds(4), [(0, noop, true)], "its round goes on");

    group.settle();
    group.tick(s(1), 4);
    group.settle();
    assert_eq!(group.rounds(4), [(0, noop, true), (noop, last, true)]);
    assert_eq!(group.membership(s(1)).voters, ids(&[1, 4, 5]));
    assert_eq!(group.membership(s(1)).addresses, addresses(&[4, 5]));
    group.check_13().unwrap();
}

/// A change that waits for the word on a server that joins refuses every other change, also one
/// that only removes a voter, and the range counts as one that changes, which is what a split is
/// refused under (`Raft::changing`). The same change is not refused, and a write commits. The
/// wait ends with the lead: server 2 takes it over and brings another change to its end, though
/// nobody has said a word about the server that was to join.
// D-223: a configuration carries its voters' addresses.
#[test]
fn a_change_that_waits_for_an_address_refuses_every_other_until_the_lead_moves() {
    let mut group = group_that_is_told();
    let before = group.membership(s(1)).clone();
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    let noop = group.cores[&s(1)].last_index();
    group.settle();
    group.tick(s(1), 4);
    group.settle();
    assert_eq!(group.rounds(4), [(0, noop, true)], "4 caught up");

    let others: [&[u64]; 4] = [&[1, 2], &[1, 2, 5], &[1, 2, 3], &[1, 2, 3, 4]];
    for other in others {
        let outputs = group.step(s(1), Input::Change(ids(other)));
        assert!(rejected(&outputs), "{other:?} was let in");
    }
    assert!(group.cores[&s(1)].changing(), "a split would be let in");
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 4])));
    assert!(!rejected(&outputs), "the change under way");
    group.step(s(1), Input::Propose(Bytes::from_static(b"in the wait")));
    group.settle();
    assert_eq!(group.commit(s(1)), noop + 1, "the write commits");
    assert_eq!(group.membership(s(1)), &before, "the entry waits");

    group.step(s(1), Input::Transfer(s(2)));
    group.settle();
    assert_eq!(group.cores[&s(2)].role(), Role::Leader, "the lead moved");
    assert!(group.cores[&s(1)].change_in_flight().is_none());
    group.apply_committed(s(2));
    let outputs = group.step(s(2), Input::Change(ids(&[1, 2])));
    assert!(!rejected(&outputs), "another change is let in");
    group.settle();
    group.tick(s(2), 4);
    group.settle();
    for n in [1, 2] {
        assert_eq!(group.membership(s(n)), &Configuration::of(&ids(&[1, 2])));
    }
    invariants::all(&group.events).unwrap();
}

/// A joint entry that is taken back takes its addresses along, and the ones of the
/// configuration before it are in force again.
///
/// Servers 1, 2 and 4 are the voters, and 4's address is in force. Server 1 appends the joint
/// entry for {1, 4, 5}, which reaches server 5 alone. Servers 2 and 4 hear no more of server 1
/// and elect server 2, whose log takes the entry back on server 1. Server 2 makes the change
/// again. It asks for itself where server 5 is, and its entries carry both addresses.
// D-223: a configuration carries its voters' addresses.
#[test]
fn a_joint_entry_that_is_taken_back_leaves_the_addresses_in_force_before_it() {
    let mut group = group_that_is_told();
    change_told(&mut group, 1, &[1, 2, 4], &[4], |_| true);
    group.apply_committed(s(1));
    let in_force = group.membership(s(1)).clone();
    assert_eq!(in_force.addresses, addresses(&[4]));

    change_told(&mut group, 1, &[1, 4, 5], &[5], |n| n == 1 || n == 5);
    for n in [1, 5] {
        let joint = group.membership(s(n));
        assert_eq!(joint.new_voters, Some(ids(&[1, 4, 5])), "server {n}");
        assert_eq!(joint.addresses, addresses(&[4, 5]), "server {n}");
    }
    group.inbox.clear();
    group.tick(s(4), 10);
    group.inbox.clear();
    for _ in 0..200 {
        if group.cores[&s(2)].role() == Role::Leader {
            break;
        }
        group.tick(s(2), 1);
        group.settle_where(|from, to, _| [2, 4].contains(&from.0) && [2, 4].contains(&to.0));
    }
    assert_eq!(group.cores[&s(2)].role(), Role::Leader);
    assert!(group.membership(s(1)).new_voters.is_some(), "still there");

    group.inbox.clear();
    group.tick(s(2), 4);
    group.settle();
    for n in [1, 2, 4] {
        assert_eq!(group.membership(s(n)), &in_force, "server {n}");
    }
    group.apply_committed(s(2));
    change_told(&mut group, 2, &[1, 4, 5], &[5], |_| true);
    for n in [1, 4, 5] {
        let last = group.membership(s(n));
        assert_eq!((&last.voters, &last.new_voters), (&ids(&[1, 4, 5]), &None));
        assert_eq!(last.addresses, addresses(&[4, 5]), "server {n}");
    }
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
/// have told a fresh acknowledgement from a stale one here; the match index does. The
/// no-op is the one that the leader appends once the learner has been told that its loss
/// is settled, behind the change's own and the fence (D-212).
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
    let after = |entry: &&Entry| entry.index > noop;
    let entries = group.cores[&s(1)].log().iter().filter(after);
    let entries: Vec<Payload> = entries.map(|entry| entry.payload.clone()).collect();
    let change = [
        Payload::Config(Configuration {
            new_voters: Some(ids(&[1, 2, 3, 4])),
            ..Configuration::of(&ids(&[1, 2, 3]))
        }),
        Payload::Config(Configuration::of(&ids(&[1, 2, 3, 4]))),
    ];
    assert_eq!(entries[..2], [Payload::Noop, Payload::Noop]);
    assert_eq!(entries[2..], change, "no other entry");
    assert_eq!(
        group.rounds(4),
        vec![(0, noop + 2, true)],
        "its round ended at the no-op behind its fence"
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
        ..Configuration::default()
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
            settled: false,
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
            settled: false,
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
        ..Configuration::default()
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

/// What the node of server 3 keeps of the replica that it deletes, for the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    /// Nothing: the new replica starts in the term of its leader's stream.
    Nothing,
    /// The old replica's last term.
    Term,
    /// That term, and the vote that the old replica gave in it (D-211).
    TermAndVote,
}

/// A replica that stands in the term in which the one before it stood. The votes that were given
/// to the old one are still on the wire. {1, 2, 4, 5, 6} are the voters, and server 3 is outside,
/// with an old replica of its own.
///
/// 1. Server 4 leads term 1 and then stands still. Server 1 leads term 2 and commits an entry.
/// 2. Server 1 adds server 3, whose old replica catches up and takes the joint entry. Nobody
///    else does, and server 1 falls silent.
/// 3. Server 3 stands in term 3. Servers 1 and 6 vote for it, and their votes stay on the wire.
/// 4. Server 2 leads term 4 and commits. It tells server 3 that it is out: its configuration
///    leaves server 3 out, no change of its names it, and a round sent after the question
///    confirms it. Server 3 deletes its replica, whose last term is 3 and last vote its own.
/// 5. Server 4 wakes and adds server 3 from its own checkpoint. That is as new as the answer was,
///    since no voter changed in between, so the generation alone does not refuse it.
/// 6. A heartbeat of term 2, long on the wire, brings the new replica to that term. It stands in
///    term 3, and the votes of step 3 arrive.
///
/// Returns the group once every one of those votes has arrived.
// D-211
fn votes_for_the_replica_before(kept: Kept) -> Group {
    fn only(among: &[u64]) -> impl Fn(ServerId, ServerId, &Message) -> bool + '_ {
        move |from, to, _| among.contains(&from.0) && among.contains(&to.0)
    }
    // `id` leads, with the votes of those that are awake, and applies its first entry.
    fn lead(group: &mut Group, id: u64, awake: &[u64]) {
        for other in awake.iter().filter(|other| **other != id) {
            group.tick(s(*other), 10);
        }
        group.inbox.clear();
        for _ in 0..400 {
            if group.cores[&s(id)].role() == Role::Leader {
                break;
            }
            group.tick(s(id), 1);
            group.settle_where(only(awake));
        }
        assert_eq!(group.cores[&s(id)].role(), Role::Leader, "{id} leads");
        group.inbox.clear();
        group.apply_committed(s(id));
    }
    // Takes what is on the wire for `to` off it.
    fn held_for(group: &mut Group, to: u64) -> Vec<(ServerId, ServerId, Message)> {
        let wire = std::mem::take(&mut group.inbox).into_iter();
        let (held, rest) = wire.partition(|(_, at, _)| *at == s(to));
        group.inbox = rest;
        held
    }
    // Server 3's timer fires.
    fn stands(group: &mut Group) {
        for _ in 0..200 {
            group.tick(s(3), 1);
            let asks = |(from, _, message): &(ServerId, ServerId, Message)| {
                *from == s(3) && matches!(message, Message::PreVote { .. })
            };
            if group.inbox.iter().any(asks) {
                return;
            }
        }
        panic!("server 3 does not stand");
    }

    let voters = [1, 2, 4, 5, 6];
    let mut group = Group::new(
        &[1, 2, 3, 4, 5, 6].map(|id| (id, &voters[..])),
        Variant::Correct,
    );
    group.now = 1;
    // 1. Server 4's entry is index 1, of term 1. Server 1's is index 2, of term 2.
    lead(&mut group, 4, &voters);
    assert_eq!(group.commit(s(4)), 1);
    lead(&mut group, 1, &[1, 2, 5, 6]);
    assert_eq!(group.commit(s(1)), 2, "committed on 1, 2, 5 and 6");

    // 2.
    let with_three = ids(&[1, 2, 3, 4, 5, 6]);
    assert!(!rejected(
        &group.step(s(1), Input::Change(with_three.clone()))
    ));
    group.settle_where(only(&[1, 3]));
    assert!(group.membership(s(3)).is_voter(s(3)), "the joint entry");
    group.inbox.clear();
    group.tick(s(1), 2);
    let late_heartbeat = held_for(&mut group, 3);
    assert_eq!(late_heartbeat.len(), 1);
    group.tick(s(1), 60);
    assert_ne!(group.cores[&s(1)].role(), Role::Leader);
    for id in [5, 6] {
        group.tick(s(id), 10);
    }
    group.inbox.clear();

    // 3. Its first round of pre-votes is answered and stays on the wire. Its second reaches it.
    let of_pre_votes = |_: ServerId, to: ServerId, message: &Message| match message {
        Message::PreVote { .. } => [1, 5, 6].contains(&to.0),
        Message::PreVoteResponse { .. } => to == s(3),
        _ => false,
    };
    stands(&mut group);
    group.settle_where(|from, to, message| {
        matches!(message, Message::PreVote { .. }) && of_pre_votes(from, to, message)
    });
    let mut late_votes = held_for(&mut group, 3);
    group.inbox.clear();
    stands(&mut group);
    group.settle_where(of_pre_votes);
    let three = &group.cores[&s(3)];
    assert_eq!((three.role(), three.term()), (Role::Candidate, 3));
    group.settle_where(|from, to, message| {
        from == s(3) && [1, 6].contains(&to.0) && matches!(message, Message::RequestVote { .. })
    });
    late_votes.extend(held_for(&mut group, 3));
    assert_eq!(late_votes.len(), 5, "three pre-votes and two votes");
    group.inbox.clear();

    // 4.
    lead(&mut group, 2, &[2, 5, 6]);
    assert_eq!((group.cores[&s(2)].term(), group.commit(s(2))), (4, 3));
    assert!(!group.membership(s(2)).is_voter(s(3)));
    assert!(group.cores[&s(2)].change_in_flight().is_none());
    let question = Input::Read {
        id: 7,
        now: 1,
        by_lease: false,
    };
    group.step(s(2), question);
    group.settle_where(only(&[2, 5, 6]));
    assert_eq!(group.ready, [(s(2), 7, false)], "a round confirms it");
    group.inbox.clear();
    let old = &group.cores[&s(3)];
    assert_eq!((old.term(), old.vote()), (3, Some(s(3))));
    let range = old.config().range;

    // 5. The new replica, from server 4's checkpoint at index 1.
    assert_eq!(group.cores[&s(4)].role(), Role::Leader);
    assert!(!rejected(&group.step(s(4), Input::Change(with_three))));
    let (term, vote) = match kept {
        Kept::Nothing => (1, None),
        Kept::Term => (3, None),
        Kept::TermAndVote => (3, Some(s(3))),
    };
    let plain = Configuration::of(&ids(&voters));
    let again = Raft::restore_compacted(
        s(3),
        plain.clone(),
        config(Variant::Correct),
        3 * 7919 + 1,
        term,
        vote,
        1,
        1,
        Some(plain),
        vec![],
        false,
    );
    group.cores.insert(s(3), again);
    group.incarnations.insert(s(3), 2);
    group.events.push(TraceEvent::RaftSnapshot {
        server: 3,
        range,
        last_index: 1,
        last_term: 1,
        taken: false,
    });
    group.settle_where(only(&[3, 4]));
    assert_eq!(
        group.membership(s(3)).is_voter(s(3)),
        kept == Kept::Nothing,
        "{kept:?}: a replica in term 3 takes nothing from a leader of term 1"
    );
    group.tick(s(4), 60);
    assert_ne!(group.cores[&s(4)].role(), Role::Leader);
    group.inbox.clear();

    // 6.
    let arrives = |group: &mut Group, (from, to, message): (ServerId, ServerId, Message)| {
        let now = group.now;
        group.step(to, Input::Message { from, message, now });
    };
    for held in late_heartbeat {
        arrives(&mut group, held);
    }
    group.inbox.clear();
    for _ in 0..200 {
        group.tick(s(3), 1);
        group.settle_where(only(&[3, 4]));
        if group.cores[&s(3)].role() == Role::PreCandidate {
            break;
        }
    }
    for held in late_votes {
        arrives(&mut group, held);
        group.settle_where(only(&[3, 4]));
    }
    group.settle_where(only(&[1, 3]));
    group
}

/// Without the old replica's last term, the new one wins that term with the votes that were
/// given to the old one. A core knows an answer by its term alone. It leads term 3 without the
/// entry that server 1 committed in term 2, and server 1, which gave its vote before, takes the
/// entry back at the new leader's word.
// D-211
#[test]
fn a_replica_made_again_in_a_lower_term_counts_the_votes_given_to_the_old_one() {
    let group = votes_for_the_replica_before(Kept::Nothing);
    let three = &group.cores[&s(3)];
    assert_eq!((three.role(), three.term()), (Role::Leader, 3));
    let complete = invariants::leader_completeness(&group.events).unwrap_err();
    assert!(complete.starts_with("leader completeness:"), "{complete}");
    let kept = invariants::committed_never_truncated(&group.events).unwrap_err();
    assert!(kept.contains("truncated"), "{kept}");
    invariants::election_safety(&group.events).unwrap();
    invariants::state_machine_safety(&group.events).unwrap();
}

/// With the old replica's last term the new one never stands in it again, so nobody's old vote
/// counts. The term alone does it. The vote is kept because the old replica gave it: with both,
/// the node behaves as if it had kept its replica.
// D-211
#[test]
fn a_replica_made_again_in_the_old_ones_term_counts_none_of_its_votes() {
    for kept in [Kept::Term, Kept::TermAndVote] {
        let group = votes_for_the_replica_before(kept);
        let three = &group.cores[&s(3)];
        assert_eq!(
            (three.role(), three.term()),
            (Role::Follower, 3),
            "{kept:?}"
        );
        let vote = (kept == Kept::TermAndVote).then_some(s(3));
        assert_eq!(three.vote(), vote, "{kept:?}");
        invariants::all(&group.events).unwrap_or_else(|why| panic!("{kept:?}: {why}"));
    }
}

// ---------------------------------------------------------------------------------------
// D-213: a change that stopped half way, and a server that may not stand.

/// The maximum election timeout of [`config`], in ticks.
const TIMEOUT: u64 = 20;

impl Group {
    /// Starts `id` again on its store: the term, the vote and the log it had, and `applied`,
    /// the index its state machine had reached. The commit index is on no disk.
    fn restart(&mut self, id: ServerId, applied: Index) {
        let old = &self.cores[&id];
        let mut core = Raft::restore(
            id,
            initially(id),
            old.config().clone(),
            id.0 * 104_729,
            old.term(),
            old.vote(),
            old.log().to_vec(),
        );
        core.step(Input::Applied(applied));
        self.cores.insert(id, core);
    }

    /// What the server of `id` does with a finished stream of a checkpoint at `at`, its last
    /// index and term, taken where `membership` was in force (RAFT.md §1). The replica starts
    /// again on the checkpoint. It has its own term and vote, and of its own log it keeps what
    /// follows the checkpoint, if its log agrees with the checkpoint there. Returns how many
    /// entries it kept.
    fn install(&mut self, id: ServerId, at: (Index, u64), membership: Configuration) -> usize {
        let old = &self.cores[&id];
        let (index, term) = at;
        let tail: Vec<Entry> = if old.term_at(index) == Some(term) {
            old.log()
                .iter()
                .filter(|entry| entry.index > index)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let kept = tail.len();
        let core = Raft::restore_compacted(
            id,
            initially(id),
            old.config().clone(),
            id.0 * 15_485_863,
            old.term(),
            old.vote(),
            index,
            term,
            Some(membership),
            tail,
            old.quarantined(),
        );
        // The snapshot task's record, so that the checks see the replica's floor.
        self.events.push(TraceEvent::RaftSnapshot {
            server: id.0,
            range: core.config().range,
            last_index: index,
            last_term: term,
            taken: false,
        });
        self.cores.insert(id, core);
        kept
    }

    /// `ticks` ticks of the servers `up`, the mail among them delivered after each and the
    /// mail of the others lost.
    fn live(&mut self, up: &[u64], ticks: u64) {
        for _ in 0..ticks {
            for &id in up {
                self.tick(s(id), 1);
            }
            loop {
                self.inbox
                    .retain(|(from, to, _)| up.contains(&from.0) && up.contains(&to.0));
                if !self.deliver_where(&|_, _, _| true) {
                    break;
                }
            }
        }
    }

    /// Ticks `id` until `done`, and delivers what `allow` lets through after each tick. Fails
    /// where that takes longer than ten election timeouts.
    fn tick_until(
        &mut self,
        id: ServerId,
        done: impl Fn(&Self) -> bool,
        allow: impl Fn(ServerId, ServerId, &Message) -> bool,
    ) {
        for _ in 0..10 * TIMEOUT {
            if done(self) {
                return;
            }
            self.tick(id, 1);
            self.settle_where(&allow);
        }
        panic!("ten election timeouts of server {} were not enough", id.0);
    }

    /// The servers that took the lead after the first `from` events, in order.
    fn led_since(&self, from: usize) -> Vec<u64> {
        self.events[from..]
            .iter()
            .filter_map(|event| match event {
                TraceEvent::RaftLeader { server, .. } => Some(*server),
                _ => None,
            })
            .collect()
    }

    /// How often `id` asked for votes or pre-votes after the first `from` events.
    fn stood_since(&self, id: u64, from: usize) -> usize {
        self.events[from..]
            .iter()
            .filter(|event| {
                matches!(event, TraceEvent::RaftTerm { server, role, .. }
                    if *server == id && (*role == "pre-candidate" || *role == "candidate"))
            })
            .count()
    }

    /// The leader among `up` that is a voter of a plain configuration and has committed all
    /// of its log.
    fn settled_leader(&self, up: &[u64]) -> Option<u64> {
        up.iter().copied().find(|&id| {
            let core = &self.cores[&s(id)];
            core.role() == Role::Leader
                && core.membership().new_voters.is_none()
                && core.membership().is_voter(s(id))
                && core.commit() == core.last_index()
        })
    }
}

/// The configuration that a store of server `id` starts with, in the groups that begin with
/// the voters 1, 2 and 3.
fn initially(id: ServerId) -> Configuration {
    if id.0 <= 3 {
        Configuration::of(&ids(&[1, 2, 3]))
    } else {
        Configuration::default()
    }
}

/// Whether an append carries an entry past `index`.
fn carries_past(message: &Message, index: Index) -> bool {
    matches!(message, Message::AppendEntries { entries, .. }
        if entries.iter().any(|e| e.index > index))
}

/// One voter of three swapped, and the change stopped after its first half. Server 1 leads
/// {1, 2, 3} to {1, 2, 4}. Server 2 is cut off and has none of it. The joint entry reaches 3
/// and 4 and commits, and the last configuration reaches server 3 alone, as the answer to
/// the acknowledgement that committed the joint entry. Then server 1 is gone. Each side of
/// the change has a majority up, {2, 3} and {2, 4}, and the best log is server 3's, which
/// its latest configuration leaves out. Returns the index of the last configuration too.
fn one_voter_swapped(variant: Variant) -> (Group, Index) {
    let mut group = before_the_change(variant);
    let outputs = group.step(s(1), Input::Change(ids(&[1, 2, 4])));
    assert!(!rejected(&outputs), "the change was accepted");
    let away = |from: ServerId, to: ServerId| from == s(2) || to == s(2);
    group.settle_where(|from, to, m| !away(from, to) && !carries_config(m));
    let joint = group.cores[&s(1)].membership_index();
    assert!(group.membership(s(1)).new_voters.is_some(), "joint");
    // The joint entry to 3 and 4, with 3's answer held: 1 alone is no majority of {1, 2, 3}.
    group.settle_where(|from, to, _| !away(from, to) && from != s(3));
    assert_eq!(group.commit(s(1)), joint - 1, "the joint entry waits for 3");
    // 3's answer commits it, and what follows it goes to 3 with that answer.
    group.settle_where(|from, to, _| from == s(3) || to == s(3));
    assert_eq!(group.commit(s(1)), joint);
    assert_eq!(group.cores[&s(3)].membership_index(), joint + 1);
    assert_eq!(group.membership(s(3)).voters, ids(&[1, 2, 4]));
    assert_eq!(group.cores[&s(4)].membership_index(), joint);
    assert_eq!(group.cores[&s(2)].membership_index(), 0);
    group.inbox.clear();
    (group, joint + 1)
}

/// The dead end of #349, one server down. The server that the last configuration leaves out
/// has the best log. It stands, wins with the votes of that configuration's voters alone,
/// commits it, leaves office in the same step and stays silent, and one of the voters leads.
/// In the core as built before D-213 nobody leads for as long as server 1 is away.
// D-213
#[test]
fn a_left_out_server_with_the_best_log_finishes_the_change_and_goes() {
    for variant in [Variant::Correct, Variant::LeftOutNeverStands] {
        let (mut group, last) = one_voter_swapped(variant);
        let from = group.events.len();
        let up = [2, 3, 4];
        group.live(&up, 20 * TIMEOUT);
        let led = group.led_since(from);
        if variant == Variant::LeftOutNeverStands {
            assert!(led.is_empty(), "nobody can lead: {led:?}");
            assert_eq!(group.settled_leader(&up), None);
        } else {
            assert_eq!(led.first(), Some(&3), "only 3 can win: {led:?}");
            let leader = group.settled_leader(&up).expect("a leader that stays");
            assert_ne!(leader, 3, "3 is out");
            assert!(group.commit(s(3)) >= last, "3 committed what leaves it out");
            assert_eq!(group.cores[&s(3)].role(), Role::Follower);
            // It knows now that it is out, and is silent from here.
            let from = group.events.len();
            group.live(&up, 20 * TIMEOUT);
            assert_eq!(group.stood_since(3, from), 0, "3 is silent");
            assert_eq!(group.led_since(from), Vec::<u64>::new(), "{leader} stays");
        }
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    }
}

/// The same with every server up. {1, 2, 3} shrinks to {2}. Server 2 has the joint entry and
/// needs a vote of 1 or 3, whose logs are longer by the configuration that leaves them out.
// D-213
#[test]
fn a_change_that_stops_with_every_server_up_leaves_a_server_that_can_lead() {
    for variant in [Variant::Correct, Variant::LeftOutNeverStands] {
        let mut group = Group::new(
            &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])],
            variant,
        );
        group.elect(s(1));
        group.settle();
        group.apply_committed(s(1));
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[2])))));
        let joint = group.cores[&s(1)].membership_index();
        // 2's answer commits the joint entry; what follows it does not reach 2. 3's answer
        // comes later, and brings 3 what follows.
        group.settle_where(|from, to, m| from != s(3) && !(to == s(2) && carries_past(m, joint)));
        group.settle_where(|from, to, _| from == s(3) || to == s(3));
        assert_eq!(group.commit(s(1)), joint);
        assert_eq!(group.cores[&s(2)].membership_index(), joint);
        assert_eq!(group.cores[&s(3)].membership_index(), joint + 1);
        group.inbox.clear();
        group.restart(s(1), 1);
        assert_eq!(group.cores[&s(1)].membership_index(), joint + 1);
        let from = group.events.len();
        let up = [1, 2, 3];
        group.live(&up, 20 * TIMEOUT);
        let led = group.led_since(from);
        if variant == Variant::LeftOutNeverStands {
            assert!(led.is_empty(), "nobody can lead: {led:?}");
        } else {
            assert_ne!(led.first(), Some(&2), "2's log is the shortest: {led:?}");
            assert_eq!(group.settled_leader(&up), Some(2));
        }
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    }
}

/// The best log can be on a server that an earlier change removed. {1, 2, 3} became
/// {1, 2, 4}, and server 3 is out. In the change to {1, 2, 5} the joint entry commits on 1
/// and 2, and the last configuration goes to server 3 alone, as the answer to an
/// acknowledgement that was late. Then 1 and 4 are gone. {2, 5} is a majority of the last
/// configuration, and server 2 needs {1, 2, 4} too: only server 3 can win, and it was no
/// voter of the configuration before the last one either.
// D-213
#[test]
fn a_server_that_an_earlier_change_removed_can_be_the_one_that_is_needed() {
    for variant in [Variant::Correct, Variant::LeftOutNeverStands] {
        let mut group = before_the_change(variant);
        let late = |from: ServerId, to: ServerId| from == s(3) && to == s(1);
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 4])))));
        group.settle_where(|from, to, _| !late(from, to));
        assert_eq!(group.membership(s(1)).voters, ids(&[1, 2, 4]));
        assert!(!group.cores[&s(1)].changing(), "the first change is over");
        group.apply_committed(s(1));
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 5])))));
        // 5 catches up to the change's no-op, through the entries of the first change.
        let noop = group.cores[&s(1)].last_index();
        group.settle_where(|from, to, m| !late(from, to) && !carries_past(m, noop));
        let joint = group.cores[&s(1)].membership_index();
        assert_eq!(joint, noop + 1, "the joint entry follows the catch-up");
        assert!(group.membership(s(1)).new_voters.is_some(), "joint");
        group.settle_where(|from, to, m| !late(from, to) && !carries_past(m, joint));
        assert_eq!(group.commit(s(1)), joint);
        assert_eq!(group.cores[&s(1)].membership_index(), joint + 1);
        group.settle_where(|from, to, _| from == s(3) || to == s(3));
        assert_eq!(group.cores[&s(3)].membership_index(), joint + 1);
        assert_eq!(group.membership(s(3)).voters, ids(&[1, 2, 5]));
        group.inbox.clear();
        let from = group.events.len();
        let up = [2, 3, 5];
        group.live(&up, 20 * TIMEOUT);
        let led = group.led_since(from);
        if variant == Variant::LeftOutNeverStands {
            assert!(led.is_empty(), "nobody can lead: {led:?}");
        } else {
            assert_eq!(led.first(), Some(&3), "only 3 can win: {led:?}");
            assert!(matches!(group.settled_leader(&up), Some(2 | 5)));
        }
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    }
}

/// Why a left-out server asks a second question. Lost messages and one restart lead there.
///
/// Server 3 is out of {1, 2, 4} and is being added back. It restarts before it has applied
/// its removal, wins a term from outside and appends an entry that nobody takes. Server 1
/// leads the next term. From it server 2 takes the joint entry of the change, and never the
/// entry of the new term that follows it. Nothing that server 1 appends reaches 3 or 4. After
/// two minimum election timeouts without a word from server 3 the leader orders a stream of
/// its checkpoint for it (D-037). Server 3 learns there that its removal is committed, and
/// it keeps its own entry, because its log agrees with the checkpoint (RAFT.md §1). Then
/// server 1 is gone. Server 2 needs a vote of 1 or 3, and server 3's log is the better one.
// D-213
#[test]
fn a_left_out_server_with_a_tail_of_its_own_stands_though_its_removal_is_committed() {
    for variant in [Variant::Correct, Variant::LeftOutForgetsItsTail] {
        // The leader has a checkpoint as soon as there is something to take.
        let small = RaftConfig {
            snapshot_threshold: 1,
            ..config(variant)
        };
        let mut group = committed_once(&small);
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 4])))));
        group.settle();
        let removal = group.cores[&s(1)].membership_index();
        assert_eq!(group.commit(s(1)), removal);
        assert_eq!(group.membership(s(1)).voters, ids(&[1, 2, 4]));
        group.apply_committed(s(1));
        // Back to {1, 2, 3}: everybody takes the change's no-op, and the joint entry stays
        // at 1.
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 3])))));
        group.settle_where(|_, _, m| !carries_config(m) || !carries_past(m, removal));
        let noop = removal + 1;
        assert_eq!(
            group.cores[&s(1)].membership_index(),
            noop + 1,
            "joint at 1"
        );
        assert_eq!(group.commit(s(1)), noop);
        group.apply_committed(s(1));
        assert_eq!(group.cores[&s(3)].last_index(), noop);
        assert_eq!(group.cores[&s(3)].membership_index(), removal);
        assert!(group.commit(s(3)) >= removal, "it knew");
        group.inbox.clear();
        group.restart(s(3), removal - 1);
        // 3 wins term 2 with the votes of 2 and 4, and nobody takes its entry.
        group.tick(s(2), TIMEOUT / 2);
        group.tick(s(4), TIMEOUT / 2);
        group.inbox.clear();
        group.tick_until(
            s(3),
            |group| group.cores[&s(3)].role() == Role::Leader,
            |_, _, m| !matches!(m, Message::AppendEntries { .. }),
        );
        assert_eq!(group.cores[&s(3)].term(), 2);
        assert_eq!(group.cores[&s(3)].last_index(), noop + 1);
        group.inbox.clear();
        // 1 leads term 3. Its log is the best of {1, 2, 4}. Its old heartbeats reach 2, which
        // tells it of term 2. What it appends as the new leader reaches nobody yet.
        group.tick(s(2), TIMEOUT / 2);
        group.tick(s(4), TIMEOUT / 2);
        group.inbox.clear();
        group.tick_until(
            s(1),
            |group| group.cores[&s(1)].role() == Role::Leader && group.cores[&s(1)].term() == 3,
            |from, to, m| {
                let append = matches!(m, Message::AppendEntries { .. });
                let lost = append && (to == s(4) || carries_past(m, noop));
                from != s(3) && to != s(3) && !lost
            },
        );
        group.inbox.clear();
        // From here messages arrive between 1 and 2 only, and not the entry of term 3. The
        // snapshot task of 1 does what it is asked. What it recorded while 1 followed has no
        // files to stream, so the first streams fail and the leader asks for a checkpoint
        // (D-065).
        let mut files = false;
        let mut ordered = None;
        for _ in 0..4 * TIMEOUT {
            for id in 1..=4 {
                group.tick(s(id), 1);
            }
            group.settle_where(|from, to, m| {
                matches!((from.0, to.0), (1, 2) | (2, 1)) && !carries_past(m, noop + 1)
            });
            group.inbox.clear();
            for (by, action) in std::mem::take(&mut group.asked) {
                match action {
                    SnapshotAction::Take | SnapshotAction::Record if by == s(1) => {
                        files |= action == SnapshotAction::Take;
                        let index = group.cores[&s(1)].applied();
                        let term = group.cores[&s(1)].term_at(index).expect("in its log");
                        group.step(s(1), Input::SnapshotTaken { index, term });
                    }
                    SnapshotAction::Install { to, .. } if by == s(1) && !files => {
                        group.step(s(1), Input::SnapshotFailed { to, retake: true });
                    }
                    SnapshotAction::Install { to, index, term } if (by, to) == (s(1), s(3)) => {
                        ordered = Some((index, term));
                    }
                    _ => {}
                }
            }
            if ordered.is_some() {
                break;
            }
        }
        assert_eq!(
            ordered,
            Some((noop, 1)),
            "the leader streams its checkpoint"
        );
        assert_eq!(group.cores[&s(1)].term(), 3, "1 has led all the time");
        assert_eq!(group.commit(s(1)), noop, "and has committed nothing");
        assert_eq!(
            (
                group.cores[&s(2)].membership_index(),
                group.cores[&s(2)].last_index()
            ),
            (noop + 1, noop + 1),
            "2 has the joint entry and nothing after it"
        );
        assert_eq!(group.cores[&s(4)].last_index(), noop);
        // The stream reaches 3.
        let membership = group.cores[&s(1)].applied_membership();
        assert_eq!(membership, Configuration::of(&ids(&[1, 2, 4])));
        assert_eq!(group.install(s(3), (noop, 1), membership.clone()), 1);
        let third = &group.cores[&s(3)];
        assert!(third.commit() >= third.membership_index(), "it is out");
        assert_eq!((third.last_term(), third.last_index()), (2, noop + 1));
        // 1 is gone.
        let from = group.events.len();
        let up = [2, 3, 4];
        group.live(&up, 20 * TIMEOUT);
        let led = group.led_since(from);
        if variant == Variant::LeftOutForgetsItsTail {
            assert!(led.is_empty(), "nobody can lead: {led:?}");
        } else {
            assert_eq!(led.first(), Some(&3), "only 3 can win: {led:?}");
            // 2's joint entry is of the checkpoint's own term, so 2 sends the new leader back
            // to the start of that term, below what it still has. It orders 2 a stream, and 2
            // keeps its log, which agrees with the checkpoint.
            assert_eq!(group.cores[&s(3)].role(), Role::Leader);
            assert!(
                group.asked.contains(&(
                    s(3),
                    SnapshotAction::Install {
                        to: s(2),
                        index: noop,
                        term: 1
                    }
                )),
                "{:?}",
                group.asked
            );
            group.install(s(2), (noop, 1), membership);
            let installed = Input::SnapshotInstalled {
                to: s(2),
                index: noop,
                incarnation: group.incarnation(s(2)),
            };
            group.step(s(3), installed);
            group.live(&up, 20 * TIMEOUT);
            assert!(matches!(group.settled_leader(&up), Some(2 | 4)));
        }
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    }
}

/// A left-out server does not count its own vote. {1, 2, 3} shrinks to {2}: server 1 holds
/// the last configuration and servers 2 and 3 the joint one. With its own vote server 1 would
/// win a term alone, and servers 2 and 3 elect server 2 in the same term.
// D-213
#[test]
fn a_left_out_server_counts_no_vote_of_its_own() {
    for variant in [Variant::Correct, Variant::LeftOutCountsItself] {
        let mut group = Group::new(
            &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])],
            variant,
        );
        group.elect(s(1));
        group.settle();
        group.apply_committed(s(1));
        assert!(!rejected(&group.step(s(1), Input::Change(ids(&[2])))));
        let joint = group.cores[&s(1)].membership_index();
        group.settle_where(|_, _, m| !carries_past(m, joint));
        assert_eq!(group.cores[&s(1)].membership_index(), joint + 1);
        group.inbox.clear();
        group.restart(s(1), 1);
        // Server 1 stands with every message of it lost.
        group.live(&[1], 2 * TIMEOUT);
        let alone = group.cores[&s(1)].role();
        // Servers 2 and 3 elect one of them without it.
        group.live(&[2, 3], 10 * TIMEOUT);
        let verdict = invariants::all(&group.events);
        if variant == Variant::LeftOutCountsItself {
            assert_eq!(alone, Role::Leader, "it elected itself");
            let why = verdict.expect_err("two leaders of one term");
            assert!(why.starts_with("election safety"), "{why}");
        } else {
            assert_eq!(alone, Role::PreCandidate, "nobody answers it");
            assert_eq!(group.settled_leader(&[2, 3]), Some(2));
            verdict.unwrap();
        }
    }
}

/// How many servers these outputs ask for a vote or a pre-vote.
fn asks(outputs: &[Output]) -> usize {
    outputs
        .iter()
        .filter(|output| {
            matches!(
                output,
                Output::Send {
                    message: Message::PreVote { .. } | Message::RequestVote { .. },
                    ..
                }
            )
        })
        .count()
}

/// A server outside its configuration: what it is, its checkpoint's index and term, the log
/// past that, its applied index, whether its store was re-seeded, and whether it is silent.
type Outsider = (&'static str, (Index, u64), Vec<Entry>, Index, bool, bool);

/// Who stays silent (RAFT.md §1): a server with no configuration, a learner that is up to
/// date, a replica made again from a checkpoint that leaves it out, a server that knows its
/// removal is committed, before and after a restart, and a re-seeded server even where its
/// configuration's entry is not committed. And who does not: the same servers where they do
/// not know, a restart among them that forgot. The range layer's ask, which is repeated every
/// heartbeat interval (D-100), is under the same rule. A leader's wish is not: only a voter
/// follows it.
// D-213
#[test]
fn who_stays_silent_outside_its_configuration() {
    let entry = |term, index| Entry {
        term,
        index,
        payload: Payload::Noop,
    };
    let out = |term, index| Entry {
        term,
        index,
        payload: Payload::Config(Configuration::of(&ids(&[1, 2, 3]))),
    };
    let checkpoint = Some(Configuration::of(&ids(&[1, 2, 3])));
    let cases: Vec<Outsider> = vec![
        (
            "no configuration and no log",
            (0, 0),
            vec![],
            0,
            false,
            true,
        ),
        (
            "a replica made from a checkpoint",
            (7, 2),
            vec![],
            7,
            false,
            true,
        ),
        (
            "a learner in the checkpoint's term",
            (7, 2),
            vec![entry(2, 8), entry(2, 9)],
            7,
            false,
            true,
        ),
        (
            "a removal that is applied",
            (0, 0),
            vec![entry(1, 1), out(1, 2)],
            2,
            false,
            true,
        ),
        (
            "a removal in the last term, applied, and more",
            (0, 0),
            vec![entry(1, 1), out(1, 2), entry(1, 3)],
            2,
            false,
            true,
        ),
        (
            "a removal that is not applied",
            (0, 0),
            vec![entry(1, 1), out(1, 2)],
            1,
            false,
            false,
        ),
        (
            "a removal that is applied, and a newer term",
            (0, 0),
            vec![entry(1, 1), out(1, 2), entry(2, 3)],
            2,
            false,
            false,
        ),
        (
            "the same, and the newer term applied",
            (0, 0),
            vec![entry(1, 1), out(1, 2), entry(2, 3)],
            3,
            false,
            true,
        ),
        (
            "a re-seeded server, a removal that is not applied",
            (0, 0),
            vec![entry(1, 1), out(1, 2)],
            1,
            true,
            true,
        ),
    ];
    // The leader is heard, and asks the server to take over.
    let wished = |core: &mut Raft| {
        let term = core.term().max(1);
        let heartbeat = Message::AppendEntries {
            term,
            prev_index: core.last_index(),
            prev_term: core.last_term(),
            entries: vec![],
            commit: 0,
            sent: 0,
            settled: false,
        };
        for message in [heartbeat, Message::TimeoutNow { term }] {
            core.step(Input::Message {
                from: s(1),
                message,
                now: 0,
            });
        }
        assert_eq!(core.role() == Role::Follower, core.leader() == Some(s(1)));
        core.role()
    };
    for (what, (index, term), log, applied, quarantined, silent) in cases {
        let start = || {
            let mut core = Raft::restore_compacted(
                s(4),
                Configuration::default(),
                config(Variant::Correct),
                4,
                log.last().map_or(term, |e| e.term),
                None,
                index,
                term,
                (index > 0).then(|| checkpoint.clone()).flatten(),
                log.clone(),
                quarantined,
            )
            // This test asks who stands and not when, and a server that has just started
            // waits before it follows the range layer's ask (D-215).
            .promised_nothing();
            core.step(Input::Applied(applied));
            core
        };
        let mut waits = start();
        let asked: usize = (0..10 * TIMEOUT)
            .map(|_| asks(&waits.step(Input::Tick)))
            .sum();
        assert_eq!(asked == 0, silent, "{what}: {asked} pre-votes at its timer");
        let mut hurried = start();
        for (when, input) in [
            ("when asked", Input::Campaign),
            ("a tick later", Input::Tick),
            ("a heartbeat later", Input::Tick),
        ] {
            let asked = asks(&hurried.step(input));
            let silent = silent || when == "a tick later";
            assert_eq!(asked == 0, silent, "{what}: {asked} pre-votes {when}");
        }
        assert_eq!(hurried.role() == Role::Follower, silent, "{what}");
        assert_eq!(wished(&mut start()), Role::Follower, "{what}");
    }
    let holds = |log| {
        let voters = Configuration::of(&ids(&[1, 2, 4]));
        Raft::restore(s(4), voters, config(Variant::Correct), 4, 1, None, log)
    };
    let mut voter = holds(vec![entry(1, 1)]);
    assert_eq!(wished(&mut voter), Role::Candidate, "a voter follows it");
    // What a leader says to be committed counts before it is applied.
    let mut told = holds(vec![entry(1, 1), out(1, 2)]);
    told.step(Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term: 1,
            prev_index: 2,
            prev_term: 1,
            entries: vec![],
            commit: 2,
            sent: 0,
            settled: false,
        },
        now: 0,
    });
    assert_eq!((told.commit(), told.applied()), (2, 0));
    let asked: usize = (0..10 * TIMEOUT)
        .map(|_| asks(&told.step(Input::Tick)))
        .sum();
    assert_eq!(asked, 0, "a removal that it heard to be committed");
}

/// A server that may not stand does not answer for a leader that it no longer hears (#368).
/// Server 4 is a learner with the whole log, and no configuration in it names server 4. The
/// leader goes silent. From the first time that server 4's timer runs out, it says yes to
/// every pre-vote. A server that keeps the leader's name says no for a minimum election
/// timeout after each time, which is most of the time. A re-seeded server grants nothing, so
/// nobody waits for its answer, and it keeps the name.
// D-213
#[test]
fn a_server_that_may_not_stand_forgets_a_leader_it_no_longer_hears() {
    for variant in [Variant::Correct, Variant::SilentServerKeepsItsLeader] {
        let mut group = before_the_change(variant);
        assert!(!rejected(
            &group.step(s(1), Input::Change(ids(&[1, 2, 3, 4])))
        ));
        group.settle_where(|_, _, m| !carries_config(m));
        let mut learner = group.cores.remove(&s(4)).expect("server 4");
        assert_eq!(learner.leader(), Some(s(1)));
        assert!(!learner.membership().is_voter(s(4)), "it is a learner");
        let ask = Message::PreVote {
            term: learner.term() + 1,
            last_index: learner.last_index(),
            last_term: learner.last_term(),
        };
        let mut refused = 0;
        for tick in 1..=10 * TIMEOUT {
            let silent = learner.step(Input::Tick);
            assert!(!silent.iter().any(|o| matches!(o, Output::Send { .. })));
            let answer = learner.step(Input::Message {
                from: s(3),
                message: ask.clone(),
                now: 0,
            });
            let granted = answer.iter().any(|o| {
                matches!(
                    o,
                    Output::Send {
                        message: Message::PreVoteResponse { granted: true, .. },
                        ..
                    }
                )
            });
            if tick >= TIMEOUT && !granted {
                refused += 1;
            }
        }
        if variant == Variant::SilentServerKeepsItsLeader {
            assert!(
                refused > 5 * TIMEOUT,
                "refused {refused} of {}",
                9 * TIMEOUT
            );
        } else {
            assert_eq!(refused, 0, "it answers for nobody");
        }
    }
    let mut reseeded = Raft::restore_compacted(
        s(3),
        Configuration::of(&ids(&[1, 2, 3])),
        config(Variant::Correct),
        3,
        0,
        None,
        0,
        0,
        None,
        vec![],
        true,
    );
    reseeded.step(Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term: 1,
            prev_index: 0,
            prev_term: 0,
            entries: vec![],
            commit: 0,
            sent: 0,
            settled: false,
        },
        now: 0,
    });
    for _ in 0..2 * TIMEOUT {
        let silent = reseeded.step(Input::Tick);
        assert!(!silent.iter().any(|o| matches!(o, Output::Send { .. })));
    }
    assert_eq!(reseeded.leader(), Some(s(1)));
}

/// For how long a server names a leader that it no longer hears: until its timer runs out, and
/// for one timeout more each time that it grants a vote request of that leader's own term. The
/// network can bring a copy of such a request late. The candidate has the vote already, gets it
/// again, and that starts the timer. So two maximum timeouts are the bound only where no message
/// is doubled. Each copy comes at the worst moment here, just before the timer runs out. Server
/// 3 is a voter, and server 4 may not stand.
// D-213
#[test]
fn a_late_copy_of_a_vote_request_keeps_the_name_of_a_leader_no_longer_heard() {
    let request = Input::Message {
        from: s(2),
        message: Message::RequestVote {
            term: 2,
            last_index: 0,
            last_term: 0,
            transfer: false,
            asker: None,
        },
        now: 0,
    };
    for id in [3, 4] {
        let named = |arrivals: u64, seed: u64| {
            let mut core = Raft::restore(
                s(id),
                Configuration::of(&ids(&[1, 2, 3])),
                config(Variant::Correct),
                seed,
                1,
                None,
                vec![],
            );
            core.step(Input::Message {
                from: s(1),
                message: Message::AppendEntries {
                    term: 2,
                    prev_index: 0,
                    prev_term: 0,
                    entries: vec![],
                    commit: 0,
                    sent: 0,
                    settled: false,
                },
                now: 0,
            });
            let (mut left, mut ticks) = (arrivals, 0);
            while core.leader() == Some(s(1)) {
                assert!(
                    ticks < (arrivals + 1) * TIMEOUT,
                    "server {id}, seed {seed}: it names a leader that is gone for {ticks} ticks"
                );
                let mut next = core.clone();
                next.step(Input::Tick);
                if left > 0 && next.leader().is_none() {
                    core.step(request.clone());
                    left -= 1;
                }
                core.step(Input::Tick);
                ticks += 1;
            }
            ticks
        };
        let longest: Vec<u64> = (0..=4)
            .map(|arrivals| (0..2_000).map(|seed| named(arrivals, seed)).max())
            .map(|most| most.expect("two thousand seeds"))
            .collect();
        println!("server {id} names it for {longest:?} ticks at the most, by the arrivals");
        for (timeouts, ticks) in (1..).zip(&longest) {
            assert!(*ticks <= timeouts * TIMEOUT, "{timeouts}: {longest:?}");
        }
        assert!(longest.is_sorted_by(|a, b| a < b), "{longest:?}");
        assert!(longest[2] > 2 * TIMEOUT, "one copy: {longest:?}");
    }
}

/// {1, 2, 3} became {1, 2, 4}, and a client wrote before the last configuration was committed.
/// Server 3's answer to the joint entry came late, after that write, and the leader answered it
/// with all that was new in its log: the last configuration and the write. Both have committed
/// since. Server 3 holds both and has heard of neither commit, and its answer to them is on its
/// way. Returns the index of the last configuration, which the write follows.
fn removed_with_a_write() -> (Group, Index) {
    let mut group = before_the_change(Variant::Correct);
    assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 4])))));
    group.settle_where(|_, _, m| !carries_config(m));
    let joint = group.cores[&s(1)].membership_index();
    let late = |from: ServerId, to: ServerId| (from, to) == (s(3), s(1));
    // 2 and 4 commit the joint entry, and the last configuration is on its way to them.
    group.settle_where(|from, to, m| !late(from, to) && !carries_past(m, joint));
    assert_eq!(group.commit(s(1)), joint);
    let last = group.cores[&s(1)].membership_index();
    assert_eq!(last, joint + 1);
    group.propose(s(1), "b");
    group.deliver_where(&|from, to, _| late(from, to));
    group.deliver_where(&|_, to, _| to == s(3));
    assert_eq!(group.commit(s(1)), joint, "nothing has committed since");
    group.settle_where(|from, to, _| !late(from, to));
    assert_eq!(group.commit(s(1)), last + 1, "the write has committed");
    assert_eq!(group.cores[&s(3)].last_index(), last + 1, "3 holds it");
    assert_eq!(
        group.commit(s(3)),
        joint,
        "3 knows of the joint entry alone"
    );
    (group, last)
}

/// What a removed server costs. Each answer to a late acknowledgement brings it all that is new
/// in the leader's log, so it can hold what was written after its removal, and win one term with
/// that after it has committed. The first entry that commits while it is neither in its log nor
/// on its way there ends this for as long as it stays up: it goes on asking and can win no later
/// term.
/// And it is told that it is out where one more of its answers finds something new in the
/// leader's log, since that brings it the commit index. Where nothing is new, it is told nothing.
/// A start before it has applied its removal forgets what it was told, and then it can win again.
// D-213
#[test]
fn a_removed_server_can_win_until_it_lacks_a_committed_entry_or_knows_that_it_is_out() {
    let sound = |group: &Group| {
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    };
    // The leader is gone, and 2 and 4 have heard nobody for one minimum timeout: 3 wins,
    // though its removal and the write after it have committed.
    let (mut group, last) = removed_with_a_write();
    group.tick(s(2), TIMEOUT / 2);
    group.tick(s(4), TIMEOUT / 2);
    group.inbox.clear();
    let from = group.events.len();
    group.tick_until(
        s(3),
        |group| !group.led_since(from).is_empty(),
        |from, to, _| from != s(1) && to != s(1),
    );
    assert_eq!(group.led_since(from), [3]);
    // It has committed its first entry in the same step, and with that it knows.
    assert_eq!(group.commit(s(3)), last + 2);
    assert_eq!(group.cores[&s(3)].role(), Role::Follower, "one term");
    let from = group.events.len();
    group.live(&[2, 3, 4], 10 * TIMEOUT);
    assert_eq!(group.stood_since(3, from), 0, "3 is silent");
    assert!(matches!(group.settled_leader(&[2, 3, 4]), Some(2 | 4)));
    sound(&group);

    // One more write that 3 does not get, since its answer is lost.
    let (mut group, last) = removed_with_a_write();
    group.inbox.clear();
    group.propose(s(1), "c");
    group.settle();
    assert_eq!(group.commit(s(1)), last + 2);
    let from = group.events.len();
    group.live(&[2, 3, 4], 10 * TIMEOUT);
    assert!(group.stood_since(3, from) > 0, "3 goes on asking");
    let led = group.led_since(from);
    assert!(!led.is_empty() && !led.contains(&3), "3 lacks it: {led:?}");
    sound(&group);

    // 3's answer arrives, with one more write in the leader's log or with none.
    for new in [true, false] {
        let (mut group, last) = removed_with_a_write();
        if new {
            group.propose(s(1), "c");
        }
        group.settle();
        assert_eq!(group.commit(s(3)) >= last, new, "whether 3 is told");
        let from = group.events.len();
        group.live(&[1, 2, 3, 4], 10 * TIMEOUT);
        assert_eq!(group.stood_since(3, from) == 0, new, "whether 3 is silent");
        assert_eq!(group.led_since(from), Vec::<u64>::new(), "1 stays");
        sound(&group);
    }

    // The first entry that 3 lacks has committed, while 3's answers are on their way. They bring
    // it that entry and the commit with it, so it is silent. But it starts again before it has
    // applied its removal. It has forgotten the commit then, its log is as good as the voters'
    // own, and it wins one term more.
    let mut group = before_the_change(Variant::Correct);
    assert!(!rejected(&group.step(s(1), Input::Change(ids(&[1, 2, 4])))));
    group.settle_where(|_, _, m| !carries_config(m));
    let joint = group.cores[&s(1)].membership_index();
    let late = |from: ServerId, to: ServerId| (from, to) == (s(3), s(1));
    group.settle_where(|from, to, _| !late(from, to));
    let last = group.cores[&s(1)].membership_index();
    assert_eq!(group.commit(s(1)), last, "the removal has committed");
    group.propose(s(1), "c");
    group.settle_where(|from, to, _| !late(from, to));
    assert_eq!(group.commit(s(1)), last + 1, "and so has c");
    assert_eq!(group.cores[&s(3)].last_index(), joint, "3 lacks both");
    assert!(
        group.inbox.iter().all(|(_, to, _)| *to != s(3)),
        "and neither is on its way"
    );
    group.settle();
    assert_eq!(group.cores[&s(3)].last_index(), last + 1, "3 has c now");
    assert!(group.commit(s(3)) >= last, "and is told");
    let mut told = group.cores[&s(3)].clone();
    let asked: usize = (0..5 * TIMEOUT)
        .map(|_| asks(&told.step(Input::Tick)))
        .sum();
    assert_eq!(asked, 0, "so it is silent");
    group.restart(s(3), joint);
    group.tick(s(2), TIMEOUT / 2);
    group.tick(s(4), TIMEOUT / 2);
    group.inbox.clear();
    let from = group.events.len();
    group.tick_until(
        s(3),
        |group| !group.led_since(from).is_empty(),
        |from, to, _| from != s(1) && to != s(1),
    );
    assert_eq!(group.led_since(from), [3], "it wins once more");
    group.live(&[2, 3, 4], 10 * TIMEOUT);
    assert!(matches!(group.settled_leader(&[2, 3, 4]), Some(2 | 4)));
    sound(&group);
}

// ---------------------------------------------------------------------------------------
// D-219: a leader that a newer term makes a follower.

/// Server 1 has led {1, 2, 3} for longer than its election timeout and hands the lead to
/// server 2. The request that server 2 sends it is lost, server 3 has voted, and server 1
/// hears of the new term from server 3's answer to its heartbeat.
fn deposed_by_an_answer(variant: Variant) -> Group {
    let mut group = before_the_change(variant);
    group.live(&[1, 2, 3], 3 * TIMEOUT);
    assert_eq!(group.cores[&s(1)].role(), Role::Leader);
    group.step(s(1), Input::Transfer(s(2)));
    group.settle_where(|from, to, m| {
        matches!(m, Message::TimeoutNow { .. }) || (from == s(2) && to == s(3))
    });
    assert_eq!(group.cores[&s(3)].vote(), Some(s(2)), "3 voted for 2");
    assert_eq!(
        group.cores[&s(2)].role(),
        Role::Candidate,
        "3's vote is under way"
    );
    let term = group.cores[&s(3)].term();
    group.tick_until(
        s(1),
        |group| group.cores[&s(1)].role() != Role::Leader,
        |from, to, _| (from, to) == (s(1), s(3)) || (from, to) == (s(3), s(1)),
    );
    assert_eq!(group.cores[&s(1)].term(), term);
    group
}

/// A leader that an answer deposes waits an election timeout before it stands (#353). The
/// server that the third one has voted for takes the lead in that time and keeps it. With the
/// timer it had in office the old leader stands at its next tick, and the third server, which
/// has no leader yet, elects it again.
// D-219
#[test]
fn a_leader_that_an_answer_deposes_waits_an_election_timeout() {
    for variant in [Variant::Correct, Variant::DeposedLeaderStandsAtOnce] {
        let mut group = deposed_by_an_answer(variant);
        let from = group.events.len();
        // The new leader's mail is slow: three heartbeats' time of the old leader and the
        // third server alone.
        for _ in 0..3 * 2 {
            group.tick(s(1), 1);
            group.settle_where(|from, to, _| from != s(2) && to != s(2));
        }
        let early = group.stood_since(1, from);
        // From here every message arrives.
        group.live(&[1, 2, 3], 10 * TIMEOUT);
        let leader = group.settled_leader(&[1, 2, 3]);
        if variant == Variant::DeposedLeaderStandsAtOnce {
            assert!(early > 0, "it stood at once");
            assert_eq!(leader, Some(1), "and took the lead back");
        } else {
            assert_eq!(early, 0, "it waits");
            assert_eq!(leader, Some(2), "the lead stays where it was handed");
            assert_eq!(group.stood_since(1, from), 0);
        }
        invariants::all(&group.events).unwrap();
    }
}

/// Server 1 has led for longer than its election timeout. It takes {1, 2, 3} to {2, 3, 4}, and
/// the last configuration, which leaves it out, reaches server 2 alone. It hands the lead to
/// server 2. That one asks the voters of that configuration, so not server 1. Servers 3 and 4
/// have voted, and server 1 hears of the new term from server 3's answer to its heartbeat.
fn deposed_by_an_answer_and_left_out(variant: Variant) -> Group {
    let mut group = before_the_change(variant);
    group.live(&[1, 2, 3], 3 * TIMEOUT);
    assert!(!rejected(&group.step(s(1), Input::Change(ids(&[2, 3, 4])))));
    group.settle_where(|_, _, m| !carries_config(m));
    let joint = group.cores[&s(1)].membership_index();
    group.settle_where(|_, _, m| !carries_past(m, joint));
    assert_eq!(group.commit(s(1)), joint);
    assert_eq!(group.membership(s(1)), &Configuration::of(&ids(&[2, 3, 4])));
    assert_eq!(group.cores[&s(1)].role(), Role::Leader, "until it commits");
    group.inbox.retain(|(_, to, _)| *to == s(2));
    group.settle();
    group.step(s(1), Input::Transfer(s(2)));
    group.settle_where(|from, to, m| {
        matches!(m, Message::TimeoutNow { .. }) || (from == s(2) && to != s(1))
    });
    assert!(
        !group
            .inbox
            .iter()
            .any(|(_, to, m)| *to == s(1) && matches!(m, Message::RequestVote { .. })),
        "nobody asks server 1"
    );
    for id in [3, 4] {
        assert_eq!(group.cores[&s(id)].vote(), Some(s(2)), "{id} voted for 2");
    }
    assert_eq!(
        group.cores[&s(2)].role(),
        Role::Candidate,
        "the votes are under way"
    );
    let term = group.cores[&s(3)].term();
    group.tick_until(
        s(1),
        |group| group.cores[&s(1)].role() != Role::Leader,
        |from, to, _| (from, to) == (s(1), s(3)) || (from, to) == (s(3), s(1)),
    );
    assert_eq!(group.cores[&s(1)].term(), term);
    assert_eq!(group.commit(s(1)), joint, "it does not know that it is out");
    group
}

/// A leader that its own configuration leaves out waits as well. It may stand after the wait,
/// since that configuration is not committed (D-213). At its next tick it would win with the
/// votes of servers 3 and 4, which have no leader yet, and leave its office as soon as it has
/// committed. Then the group elects once more, for a lead that server 2 had almost taken.
// D-213, D-219
#[test]
fn a_left_out_leader_that_an_answer_deposes_waits_an_election_timeout() {
    for variant in [Variant::Correct, Variant::DeposedLeaderStandsAtOnce] {
        let mut group = deposed_by_an_answer_and_left_out(variant);
        let from = group.events.len();
        // The mail of server 2 is slow, for three heartbeats' time of the others.
        for _ in 0..3 * 2 {
            group.tick(s(1), 1);
            group.settle_where(|from, to, _| from != s(2) && to != s(2));
        }
        let early = group.stood_since(1, from);
        // From here every message arrives.
        group.live(&[1, 2, 3, 4], 10 * TIMEOUT);
        let led = group.led_since(from);
        let leader = group.settled_leader(&[2, 3, 4]);
        if variant == Variant::DeposedLeaderStandsAtOnce {
            assert!(early > 0, "it stood at once");
            assert_eq!(led.first(), Some(&1), "and took the lead back: {led:?}");
            assert!(led.len() > 1 && leader.is_some(), "it is out: {led:?}");
        } else {
            assert_eq!(early, 0, "it waits");
            assert_eq!(led, [2], "one election, and the lead stays");
            assert_eq!(leader, Some(2));
        }
        invariants::all(&group.events).unwrap();
        invariants::commit_majority(&group.events, 3).unwrap();
    }
}

/// What it waits is the timeout that it had drawn when it last stood. A new draw would move
/// every later choice of a run. And every message in a newer term but a vote request starts the
/// timer: an answer to an append, one to a vote request of long ago, and the new leader's
/// append. Only the append tells it whom to name.
// D-219
#[test]
fn a_deposed_leader_waits_the_timeout_that_it_had_drawn() {
    let stands = |core: &mut Raft| (1..=TIMEOUT).find(|_| asks(&core.step(Input::Tick)) > 0);
    let mut drawn = BTreeSet::new();
    for seed in 1..=20 {
        let mut group = Group::new(
            &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3])],
            Variant::Correct,
        );
        let old = Raft::restore(
            s(1),
            initially(s(1)),
            config(Variant::Correct),
            seed,
            0,
            None,
            vec![],
        );
        group.cores.insert(s(1), old);
        for id in [2, 3] {
            group.tick(s(id), TIMEOUT / 2);
        }
        group.inbox.clear();
        group.tick_until(
            s(1),
            |group| group.cores[&s(1)].role() == Role::Candidate,
            |_, _, m| matches!(m, Message::PreVote { .. } | Message::PreVoteResponse { .. }),
        );
        // It has drawn its last timeout. With no answer it would stand again after that.
        let timeout = stands(&mut group.cores[&s(1)].clone()).expect("within the maximum");
        drawn.insert(timeout);
        group.settle();
        group.live(&[1, 2, 3], 3 * TIMEOUT);
        assert_eq!(group.cores[&s(1)].role(), Role::Leader);
        let term = group.cores[&s(1)].term() + 1;
        for (named, message) in [
            (
                None,
                Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index: 1,
                    match_index: 0,
                    hint: 0,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: false,
                    reseeded: false,
                },
            ),
            (
                None,
                Message::RequestVoteResponse {
                    term,
                    granted: false,
                    asker: None,
                },
            ),
            (
                Some(s(3)),
                Message::AppendEntries {
                    term,
                    prev_index: 1,
                    prev_term: 1,
                    entries: vec![],
                    commit: 0,
                    sent: 0,
                    settled: false,
                },
            ),
        ] {
            let mut deposed = group.cores[&s(1)].clone();
            let what = format!("seed {seed}, {message:?}");
            deposed.step(Input::Message {
                from: s(3),
                message,
                now: 0,
            });
            assert_eq!(deposed.role(), Role::Follower, "{what}");
            assert_eq!(deposed.leader(), named, "{what}");
            assert_eq!(stands(&mut deposed), Some(timeout), "{what}");
        }
    }
    assert!(drawn.len() > 1, "the seeds draw different timeouts");
}

/// And one that refuses its successor the vote does not wait. Its own log is the better one,
/// and the range may need it at once. Its timer ran out in office, so it stands at its next
/// tick.
// D-219
#[test]
fn a_leader_whose_log_beats_its_successors_stands_at_its_next_tick() {
    let mut group = before_the_change(Variant::Correct);
    group.live(&[1, 2, 3], 3 * TIMEOUT);
    let term = group.cores[&s(1)].term();
    group.propose(s(1), "b");
    group.inbox.clear();
    let from = group.events.len();
    group.step(
        s(1),
        Input::Message {
            from: s(2),
            message: Message::RequestVote {
                term: term + 1,
                last_index: 2,
                last_term: term,
                transfer: true,
                asker: None,
            },
            now: 0,
        },
    );
    assert_eq!(group.cores[&s(1)].role(), Role::Follower);
    assert_eq!(group.cores[&s(1)].vote(), None, "its log is longer");
    assert_eq!(group.stood_since(1, from), 0);
    group.tick(s(1), 1);
    assert_eq!(group.stood_since(1, from), 1, "at its next tick");
}

/// Nobody else waits. A leader that check quorum removes stands at its next tick, since no
/// newer term means that nobody else has stood. A candidate that an answer in a newer term
/// puts back keeps the timer that it started when it stood.
// D-219
#[test]
fn only_a_leader_that_a_newer_term_deposes_waits() {
    let mut group = before_the_change(Variant::Correct);
    let mut stays = group.cores.remove(&s(2)).expect("server 2");

    let (from, term) = (group.events.len(), group.cores[&s(1)].term());
    group.tick_until(
        s(1),
        |group| group.cores[&s(1)].role() != Role::Leader,
        |_, _, _| false,
    );
    assert_eq!(group.cores[&s(1)].term(), term, "it heard from nobody");
    assert_eq!(group.stood_since(1, from), 0);
    group.tick(s(1), 1);
    assert_eq!(group.stood_since(1, from), 1, "at its next tick");

    stays.step(Input::Message {
        from: s(1),
        message: Message::TimeoutNow { term },
        now: 0,
    });
    for _ in 0..5 {
        stays.step(Input::Tick);
    }
    assert_eq!(stays.role(), Role::Candidate);
    let mut back = stays.clone();
    back.step(Input::Message {
        from: s(3),
        message: Message::RequestVoteResponse {
            term: term + 2,
            granted: false,
            asker: None,
        },
        now: 0,
    });
    assert_eq!(back.role(), Role::Follower);
    let stands = |core: &mut Raft| (1..=TIMEOUT).find(|_| asks(&core.step(Input::Tick)) > 0);
    let next = stands(&mut stays);
    assert!(next.is_some(), "within one election timeout");
    assert_eq!(stands(&mut back), next);
}

/// Ticks `id` until it leads. Every other server has waited for as long as a vote needs. Of the
/// messages only those that `allow` names arrive.
fn elect_where(
    group: &mut Group,
    id: ServerId,
    allow: impl Fn(ServerId, ServerId, &Message) -> bool,
) {
    let least = group.cores[&id].config().election_ticks.0;
    let others: Vec<ServerId> = group.cores.keys().copied().filter(|&o| o != id).collect();
    for other in others {
        group.tick(other, least);
    }
    group.inbox.clear();
    for _ in 0..200 {
        group.tick(id, 1);
        group.settle_where(&allow);
        if group.cores[&id].role() == Role::Leader {
            return;
        }
    }
    panic!("{id} was not elected");
}

/// **An entry that another one has replaced in its proposer's log can still commit**, as long as the
/// commit has not come to its place. So a server that forgets what it proposed there forgets a write
/// that can take effect ([SHARD.md](../../../docs/SHARD.md) §3).
///
/// Server 1 leads {1, 2, 3} while the range moves from it to server 4, and proposes W, which reaches
/// server 4 alone. Server 2 is elected, and server 1 alone hears its first entry: that takes W's
/// place there. Then server 4 is elected in {2, 3, 4}, with W in its log, and W commits.
// D-249
#[test]
fn an_entry_that_is_gone_from_its_proposers_log_can_commit_after_a_move() {
    let mut group = before_the_change(Variant::Correct);
    let outputs = group.step(s(1), Input::Change(ids(&[2, 3, 4])));
    assert!(!rejected(&outputs), "the move of the replica from 1 to 4");
    group.settle_where(|_, _, message| !carries_config(message));
    let joint = group.cores[&s(1)].membership_index();
    assert!(group.membership(s(1)).new_voters.is_some());
    // The joint entry reaches servers 2 and 4, and what follows it server 4 alone.
    let brings = |message: &Message, index: Index| {
        matches!(message, Message::AppendEntries { entries, .. }
            if entries.iter().any(|entry| entry.index >= index))
    };
    let flows = |_: ServerId, to: ServerId, message: &Message| {
        !(to == s(3) && brings(message, joint)) && !(to == s(2) && brings(message, joint + 1))
    };
    group.settle_where(flows);
    assert!(group.commit(s(1)) >= joint, "the joint entry is committed");
    assert_eq!(group.membership(s(1)).voters, ids(&[2, 3, 4]));
    group.propose(s(1), "W");
    let (w, term) = (group.cores[&s(1)].last_index(), group.cores[&s(1)].term());
    group.settle_where(flows);
    let at_w = |group: &Group, ids: [u64; 2]| ids.map(|id| group.cores[&s(id)].term_at(w));
    assert_eq!(at_w(&group, [1, 4]), [Some(term); 2]);
    assert_eq!(at_w(&group, [2, 3]), [None; 2]);

    elect_where(&mut group, s(2), |_, _, message| {
        !matches!(message, Message::AppendEntries { .. })
    });
    let second = group.cores[&s(2)].term();
    assert!(second > term);
    let pair = [s(1), s(2)];
    group.settle_where(|from, to, _| pair.contains(&from) && pair.contains(&to));
    let (found, commit) = (group.cores[&s(1)].term_at(w), group.commit(s(1)));
    assert_ne!(found, Some(term), "W is gone from server 1's log");
    assert!(commit < w, "and the commit has not come to its place");
    group.inbox.clear();

    let pair = [s(3), s(4)];
    elect_where(&mut group, s(4), |from, to, _| {
        pair.contains(&from) && pair.contains(&to)
    });
    group.settle_where(|from, to, _| pair.contains(&from) && pair.contains(&to));
    assert_eq!(at_w(&group, [3, 4]), [Some(term); 2]);
    assert!(group.commit(s(4)) >= w, "W is committed");
}

/// Servers 1 to 3 of a group whose log was never compacted, with three writes in it that
/// everybody has. Server 1 leads and has applied them.
// D-276
fn written_and_never_compacted() -> Group {
    let mut group = Group::new(
        &[(1, &[1, 2, 3]), (2, &[1, 2, 3]), (3, &[1, 2, 3]), (4, &[])],
        Variant::Correct,
    );
    group.elect(s(1));
    group.settle();
    for command in ["a", "b", "c"] {
        group.propose(s(1), command);
    }
    group.settle();
    group.tick(s(1), 4);
    group.settle();
    group.apply_committed(s(1));
    group
}

/// Has `id` stand still before the last entry that the leader has committed.
fn stall(group: &mut Group, id: u64) -> Index {
    let index = group.commit(s(1));
    group.step(s(id), Input::Applied(index - 1));
    group.step(s(id), Input::Stalled { index });
    index
}

/// A follower stalls, the leader's log reaches down to index 1, and nobody writes. The leader feeds
/// it a snapshot after a few round trips. It is not asked for the same entries without an end. Its
/// log, its term and its vote stay.
// D-276
#[test]
fn a_stalled_replica_is_fed_a_snapshot_by_a_leader_that_has_every_entry() {
    let mut group = written_and_never_compacted();
    let core = &group.cores[&s(3)];
    let before = (core.log().to_vec(), core.term(), core.vote());
    stall(&mut group, 3);
    group.asked.clear();
    group.tick(s(1), 4);
    let mut trips = 0;
    while group.deliver_where(&|_, _, _| true) {
        trips += 1;
        assert!(trips < 20, "the same entries go round without an end");
    }
    assert!(
        group.asked.contains(&(s(1), SnapshotAction::Take)),
        "the leader never takes a snapshot for it: {:?}",
        group.asked
    );
    let (index, term) = (group.cores[&s(1)].applied(), group.cores[&s(1)].term());
    group.step(s(1), Input::SnapshotTaken { index, term });
    group.tick(s(1), 4);
    group.settle();
    let install = SnapshotAction::Install {
        to: s(3),
        index,
        term,
    };
    assert!(group.asked.contains(&(s(1), install)), "{:?}", group.asked);
    let core = &group.cores[&s(3)];
    assert_eq!((core.log().to_vec(), core.term(), core.vote()), before);
}

/// A stalled replica grants no vote and no pre-vote that the same replica grants while it applies,
/// and it does not stand, however long it hears nobody. A word about an entry that it has applied
/// says nothing.
// D-276
#[test]
fn a_stalled_replica_grants_no_vote_and_does_not_stand() {
    for stalls in [false, true] {
        let mut group = written_and_never_compacted();
        let index = group.commit(s(1));
        if stalls {
            stall(&mut group, 3);
        } else {
            group.step(s(3), Input::Applied(index));
            group.step(s(3), Input::Stalled { index });
        }
        assert_eq!(group.cores[&s(3)].stalled(), stalls);
        let min = group.cores[&s(3)].config().election_ticks.0;
        group.tick(s(3), min);
        group.events.clear();
        let (last_index, last_term) = (index + 1, group.cores[&s(1)].term() + 1);
        for (term, pre) in [(last_term, true), (last_term, false)] {
            let message = if pre {
                Message::PreVote {
                    term,
                    last_index,
                    last_term,
                }
            } else {
                Message::RequestVote {
                    term,
                    last_index,
                    last_term,
                    transfer: false,
                    asker: None,
                }
            };
            let now = group.now;
            group.step(
                s(3),
                Input::Message {
                    from: s(2),
                    message,
                    now,
                },
            );
        }
        let votes: Vec<bool> = group
            .events
            .iter()
            .filter_map(|event| match event {
                TraceEvent::RaftVote {
                    server: 3, granted, ..
                } => Some(*granted),
                _ => None,
            })
            .collect();
        assert_eq!(votes, [!stalls, !stalls]);
        group.tick(s(3), 200);
        let stands = group.cores[&s(3)].role() != Role::Follower;
        assert_eq!(stands, !stalls, "it stands");
    }
}

/// A leader that stalls has another voter take over. Where nobody can hear it, it steps down after
/// the shortest election timeout, and not before.
// D-276
#[test]
fn a_leader_that_stalls_gives_its_lead_up() {
    let mut group = written_and_never_compacted();
    let index = group.commit(s(1));
    group.propose(s(1), "d");
    group.settle();
    group.tick(s(1), 4);
    group.settle();
    group.step(s(1), Input::Stalled { index: index + 1 });
    group.settle();
    let leads = |group: &Group| [1, 2, 3].map(|n| group.cores[&s(n)].role() == Role::Leader);
    assert_eq!(
        leads(&group),
        [false, true, false],
        "server 2 took over at once"
    );

    let mut group = written_and_never_compacted();
    let min = group.cores[&s(1)].config().election_ticks.0;
    let index = group.commit(s(1)) + 1;
    group.step(s(1), Input::Stalled { index });
    group.tick(s(1), min - 1);
    assert_eq!(group.cores[&s(1)].role(), Role::Leader);
    group.tick(s(1), 1);
    assert_eq!(group.cores[&s(1)].role(), Role::Follower);
}

/// Server 1 of three takes on 2 and 4 in a range whose last merge has the generation 7, and 4
/// catches up with the log. Gives back the change's name.
// D-276
fn waits_for_the_merge(group: &mut Group, voters: &[u64]) -> (Term, Index) {
    group.step(s(1), Input::Change(ids(voters)));
    group
        .cores
        .get_mut(&s(1))
        .expect("the leader")
        .joins_past(7);
    let change = group.cores[&s(1)].change_id().expect("a change");
    group.settle();
    group.tick(s(1), 4);
    group.settle();
    assert_eq!(group.rounds(4).last().map(|round| round.2), Some(true));
    change
}

fn tell(group: &mut Group, change: (Term, Index), server: u64, merge: u64) {
    let core = group.cores.get_mut(&s(1)).expect("the leader");
    core.tell_merged(change, s(server), merge);
    group.tick(s(1), 4);
    group.settle();
}

fn waits_for(group: &Group) -> Vec<ServerId> {
    let core = &group.cores[&s(1)];
    let before = Configuration::of(&ids(&[1, 2, 3]));
    assert_eq!(core.membership(), &before, "there is no joint entry");
    core.merges_wanted().collect()
}

/// In a range that has merged the joint entry waits for the word that the new server has applied the
/// last merge. The word of an older merge is not enough, nor is a word of another server. Without
/// it the change goes on waiting, and is not given up, since the server answers.
// D-276
#[test]
fn the_joint_entry_waits_until_the_new_server_has_applied_the_last_merge() {
    let mut group = written_and_never_compacted();
    let change = waits_for_the_merge(&mut group, &[1, 2, 4]);
    for (server, merge) in [(4, 6), (3, 7), (9, 7)] {
        tell(&mut group, change, server, merge);
        assert_eq!(waits_for(&group), [s(4)]);
    }
    for _ in 0..100 {
        group.tick(s(1), 4);
        group.settle();
    }
    assert_eq!(waits_for(&group), [s(4)]);
    let rounds = group.rounds(4).len();
    tell(&mut group, change, 4, 7);
    assert_eq!(
        group.rounds(4).len(),
        rounds + 1,
        "one round more after the wait"
    );
    assert!(group.takes_on(4));

    // A range that never merged waits for nothing.
    let mut group = written_and_never_compacted();
    group.step(s(1), Input::Change(ids(&[1, 2, 4])));
    group
        .cores
        .get_mut(&s(1))
        .expect("the leader")
        .joins_past(0);
    group.settle();
    assert!(group.takes_on(4));
}

/// A word for a change that is over says nothing to the next one: neither after a later office of
/// the same leader began, nor where the server has lost its store since.
// D-276
#[test]
fn a_word_about_a_merge_counts_for_its_own_change_and_store() {
    let mut group = written_and_never_compacted();
    let old = waits_for_the_merge(&mut group, &[1, 2, 4]);
    group.elect(s(2));
    group.elect(s(1));
    group.settle();
    group.apply_committed(s(1));
    let new = waits_for_the_merge(&mut group, &[1, 2, 4]);
    assert_ne!(old, new);
    tell(&mut group, old, 4, 7);
    assert_eq!(waits_for(&group), [s(4)]);
    // Told, and then on another store before the joint entry.
    let core = group.cores.get_mut(&s(1)).expect("the leader");
    core.tell_merged(new, s(4), 7);
    assert_eq!(core.merges_wanted().count(), 0);
    group.reseed(s(4));
    group.tick(s(1), 4);
    group.settle();
    assert_eq!(
        waits_for(&group),
        [s(4)],
        "the new store has to say it for itself"
    );
}

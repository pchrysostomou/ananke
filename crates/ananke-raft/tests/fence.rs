//! A re-seeded follower counts behind a fence (RAFT.md §1, D-212), on one core and answers
//! written by hand: which answers carry the re-seeded mark, what a leader does at the first
//! of them, what counts before the fence is committed and after it, how long a change of the
//! voters waits, and how the word that the loss is settled ends the mark. The schedules that
//! need several servers are in `sim/cores.rs`.
// D-212: a re-seeded follower counts behind a fence.

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

fn s(n: u64) -> ServerId {
    ServerId(n)
}

fn voters(ids: &[u64]) -> Configuration {
    Configuration::of(&ids.iter().copied().map(ServerId).collect::<Vec<_>>())
}

fn command(term: Term, index: Index) -> Entry {
    Entry {
        term,
        index,
        payload: Payload::Command(Bytes::from_static(b"x")),
    }
}

/// Runs `core`'s timer until it leads, with every other member of its configuration giving it
/// its pre-vote and its vote and saying nothing else.
fn elect(core: &mut Raft) {
    let mut outputs = Vec::new();
    for _ in 0..1_000 {
        if core.role() == Role::Leader {
            return;
        }
        let Some(output) = outputs.pop() else {
            outputs = core.step(Input::Tick);
            continue;
        };
        let (from, message) = match output {
            Output::Send {
                to,
                message: Message::PreVote { term, .. },
            } => (
                to,
                Message::PreVoteResponse {
                    term,
                    granted: true,
                },
            ),
            Output::Send {
                to,
                message: Message::RequestVote { term, .. },
            } => (
                to,
                Message::RequestVoteResponse {
                    term,
                    granted: true,
                    asker: None,
                },
            ),
            _ => continue,
        };
        outputs.extend(core.step(Input::Message {
            from,
            message,
            now: 1,
        }));
    }
    panic!("server {} was not elected", core.id().0);
}

/// Server 1 in office in its first term, with its no-op at index 1 acknowledged by nobody.
fn leader(members: Configuration, variants: Variants) -> Raft {
    let config = RaftConfig {
        variants,
        ..RaftConfig::default()
    };
    let mut core = Raft::restore_compacted(
        s(1),
        members,
        config,
        7,
        0,
        None,
        0,
        0,
        None,
        Vec::new(),
        false,
    );
    elect(&mut core);
    assert_eq!(core.last_index(), 1, "the no-op of its term");
    core
}

/// What a follower answers: a success that leaves it holding everything through `at`, or a
/// rejection of the append behind `at`.
#[derive(Clone, Copy)]
struct Answer {
    success: bool,
    at: Index,
    /// The store's incarnation (D-042).
    store: u64,
    /// Whether the store holds nothing of this log (D-049).
    refused: bool,
    reseeded: bool,
}

/// A follower that never lost anything holds everything through `at`.
fn holds(at: Index) -> Answer {
    Answer {
        success: true,
        at,
        store: 1,
        refused: false,
        reseeded: false,
    }
}

/// So does one on a store that a re-seed built, which nobody has told that its loss is
/// settled.
fn rebuilt(at: Index) -> Answer {
    Answer {
        store: 7,
        reseeded: true,
        ..holds(at)
    }
}

/// The same store once it has the word that its loss is settled.
fn told(at: Index) -> Answer {
    Answer {
        reseeded: false,
        ..rebuilt(at)
    }
}

/// The same store with nothing in it yet rejects the append behind `at`.
fn empty(at: Index) -> Answer {
    Answer {
        success: false,
        refused: true,
        ..rebuilt(at)
    }
}

fn answer(core: &mut Raft, from: u64, answer: Answer) -> Vec<Output> {
    let term = core.term();
    core.step(Input::Message {
        from: s(from),
        message: Message::AppendEntriesResponse {
            term,
            success: answer.success,
            prev_index: answer.at,
            match_index: if answer.success { answer.at } else { 0 },
            hint: u64::from(!answer.success),
            echo: u64::from(answer.store == 1),
            local: 1,
            incarnation: answer.store,
            refused: answer.refused,
            reseeded: answer.reseeded,
        },
        now: 1,
    })
}

fn propose(core: &mut Raft) -> Vec<Output> {
    core.step(Input::Propose(Bytes::from_static(b"x")))
}

/// Leader 1 of {1, 2, 3} has committed its first entry with server 2 and takes on a change to
/// `new`. The change's no-op, the target of its learners' first round, is entry 2.
fn asked_to_change(new: &[u64], variants: Variants) -> Raft {
    let mut core = leader(voters(&[1, 2, 3]), variants);
    answer(&mut core, 2, holds(1));
    core.step(Input::Applied(1));
    core.step(Input::Change(new.iter().copied().map(ServerId).collect()));
    assert_eq!(core.last_index(), 2, "the change was taken on");
    core
}

/// Whether the leader has appended the change's joint entry.
fn joint(core: &Raft) -> bool {
    core.membership().new_voters.is_some()
}

/// The fences a step raised: whose loss, and the index.
fn fences(outputs: &[Output]) -> Vec<(u64, Index)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Trace(TraceEvent::RaftFenced {
                follower, index, ..
            }) => Some((*follower, *index)),
            _ => None,
        })
        .collect()
}

/// The catch-up rounds a step ended: whose, from where to where, and whether the learner has
/// caught up.
fn rounds(outputs: &[Output]) -> Vec<(u64, Index, Index, bool)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Trace(TraceEvent::RaftLearnerRound {
                learner,
                from_index,
                to_index,
                caught_up,
                ..
            }) => Some((*learner, *from_index, *to_index, *caught_up)),
            _ => None,
        })
        .collect()
}

/// The appends a step sent to `to`: the last index each brings the follower to, and whether
/// it says that the follower's loss is settled.
fn appends(outputs: &[Output], to: u64) -> Vec<(Index, bool)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Send {
                to: peer,
                message:
                    Message::AppendEntries {
                        prev_index,
                        entries,
                        settled,
                        ..
                    },
            } if *peer == s(to) => Some((prev_index + entries.len() as Index, *settled)),
            _ => None,
        })
        .collect()
}

/// What the leader sends at its next heartbeat.
fn heartbeat(core: &mut Raft) -> Vec<Output> {
    let every = core.config().heartbeat_ticks;
    (0..every).flat_map(|_| core.step(Input::Tick)).collect()
}

/// The re-seeded marks of a step's answers.
fn marks(outputs: &[Output]) -> Vec<bool> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Send {
                message: Message::AppendEntriesResponse { reseeded, .. },
                ..
            } => Some(*reseeded),
            _ => None,
        })
        .collect()
}

/// Each of the four answers that a core gives an append carries the mark on a re-seeded store,
/// until a leader has told that store that its loss is settled. No answer of a store that lost
/// nothing carries it. The server before D-212 sets it nowhere.
#[test]
fn every_answer_of_a_reseeded_store_carries_the_mark_until_it_is_told() {
    let asked = |quarantined: bool, told: bool, variants: Variants| -> Vec<bool> {
        // Term 4, a snapshot of entries 1 to 5, and entry 6.
        let mut core = Raft::restore_compacted(
            s(3),
            voters(&[1, 2, 3]),
            RaftConfig {
                variants,
                ..RaftConfig::default()
            },
            7,
            4,
            None,
            5,
            3,
            None,
            vec![command(4, 6)],
            quarantined,
        );
        if told {
            core.settle();
        }
        assert_eq!(core.settled(), quarantined && told);
        let append = |term, prev_index, prev_term, entries| Message::AppendEntries {
            term,
            prev_index,
            prev_term,
            entries,
            commit: 0,
            sent: 9,
            settled: false,
        };
        let messages = [
            ("of an older term", append(3, 6, 4, Vec::new()), false),
            (
                "below the snapshot",
                append(4, 2, 3, vec![command(3, 3)]),
                true,
            ),
            ("that does not fit", append(4, 9, 4, Vec::new()), false),
            ("that fits", append(4, 6, 4, vec![command(4, 7)]), true),
        ];
        messages
            .into_iter()
            .map(|(what, message, taken)| {
                let outputs = core.step(Input::Message {
                    from: s(1),
                    message,
                    now: 1,
                });
                let answers: Vec<(bool, bool)> = outputs
                    .iter()
                    .filter_map(|output| match output {
                        Output::Send {
                            message:
                                Message::AppendEntriesResponse {
                                    success, reseeded, ..
                                },
                            ..
                        } => Some((*success, *reseeded)),
                        _ => None,
                    })
                    .collect();
                let [(success, reseeded)] = answers[..] else {
                    panic!("one answer to an append {what}: {outputs:?}");
                };
                assert_eq!(success, taken, "an append {what}");
                reseeded
            })
            .collect()
    };
    let correct = Variants::default();
    assert_eq!(asked(true, false, correct), [true; 4], "a re-seeded store");
    assert_eq!(asked(true, true, correct), [false; 4], "once it is told");
    assert_eq!(asked(false, false, correct), [false; 4], "nothing was lost");
    assert_eq!(
        asked(false, true, correct),
        [false; 4],
        "and none to settle"
    );
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    assert_eq!(asked(true, false, before), [false; 4], "before D-212");
}

/// The first marked answer puts a no-op behind the loss before the leader counts anything of
/// it. Here the answer says that the follower holds everything, and nothing is committed by
/// it. The other follower is asked for the fence at once. When it holds it the fence is
/// committed, and from then on the re-seeded follower is in a majority like any other, marked
/// or not. The leader before D-212 commits at the first answer.
#[test]
fn the_first_marked_answer_raises_a_fence_before_anything_of_it_counts() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    propose(&mut core);
    let outputs = answer(&mut core, 3, rebuilt(2));
    assert_eq!(fences(&outputs), [(3, 3)]);
    let Some(Output::Persist(Persist { append, .. })) = outputs.first() else {
        panic!("the fence is durable before anything of the step leaves: {outputs:?}");
    };
    assert_eq!(
        append[..],
        [Entry {
            term: core.term(),
            index: 3,
            payload: Payload::Noop
        }]
    );
    assert_eq!(appends(&outputs, 2), [(3, false)], "asked at once");
    assert_eq!(core.commit(), 1, "entry 2 is on servers 1 and 3 alone");
    answer(&mut core, 2, holds(3));
    assert_eq!(core.commit(), 3);
    propose(&mut core);
    let outputs = answer(&mut core, 3, rebuilt(4));
    assert_eq!(core.commit(), 4, "servers 1 and 3 are a majority again");
    assert!(fences(&outputs).is_empty());

    let mut before = leader(
        voters(&[1, 2, 3]),
        Variants::of(&[Variant::ReseededCountsAtOnce]),
    );
    answer(&mut before, 2, holds(1));
    propose(&mut before);
    let outputs = answer(&mut before, 3, rebuilt(2));
    assert!(fences(&outputs).is_empty());
    assert_eq!(before.commit(), 2);
}

/// A leader takes nothing from an answer to an append of an earlier term (D-215), and so not the
/// mark in it either. Nothing of that answer counts, so nothing of it needs a fence. The next
/// answer has the mark again, and that one raises the fence. The leader before D-215 raises it at
/// the first one.
#[test]
fn a_mark_in_an_answer_to_an_earlier_term_is_heard_with_the_next_answer() {
    for (variants, heard) in [
        (Variants::default(), false),
        (Variants::of(&[Variant::AnswerToAnEarlierTermCounts]), true),
    ] {
        let mut core = leader(voters(&[1, 2, 3]), variants);
        answer(&mut core, 2, holds(1));
        propose(&mut core);
        let term = core.term();
        let outputs = core.step(Input::Message {
            from: s(3),
            message: Message::AppendEntriesResponse {
                term,
                success: false,
                prev_index: 1,
                match_index: 0,
                hint: 0,
                echo: 0,
                local: 1,
                incarnation: 7,
                refused: false,
                reseeded: true,
            },
            now: 1,
        });
        if heard {
            assert_eq!(fences(&outputs), [(3, 3)]);
            continue;
        }
        assert!(outputs.is_empty(), "{outputs:?}");
        let outputs = answer(&mut core, 3, rebuilt(2));
        assert_eq!(fences(&outputs), [(3, 3)]);
        assert_eq!(core.commit(), 1, "entry 2 is on servers 1 and 3 alone");
    }
}

/// One fence serves a leader for a follower, however often that follower loses a store under
/// it: before the fence is committed and after. No store but the first can have voted, and the
/// fence came after the first was lost.
#[test]
fn one_fence_serves_however_often_the_follower_loses_a_store() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    assert_eq!(fences(&answer(&mut core, 3, empty(1))), [(3, 2)]);
    let again = Answer {
        store: 8,
        ..empty(2)
    };
    assert!(fences(&answer(&mut core, 3, again)).is_empty());
    answer(&mut core, 2, holds(2));
    assert_eq!(core.commit(), 2);
    let once_more = Answer {
        store: 9,
        ..empty(2)
    };
    assert!(fences(&answer(&mut core, 3, once_more)).is_empty());
    propose(&mut core);
    let caught_up = Answer {
        store: 9,
        ..rebuilt(3)
    };
    answer(&mut core, 3, caught_up);
    assert_eq!(core.commit(), 3, "the third store counts behind the fence");
}

/// A new term starts with no fence, and an answer without the mark needs none (point 6 of
/// the rule).
#[test]
fn a_new_term_starts_without_a_fence() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    assert_eq!(fences(&answer(&mut core, 3, empty(1))), [(3, 2)]);
    let deposed = |core: &mut Raft| {
        let term = core.term() + 1;
        core.step(Input::Message {
            from: s(2),
            message: Message::RequestVoteResponse {
                term,
                granted: false,
                asker: None,
            },
            now: 1,
        });
        assert_eq!(core.role(), Role::Follower);
        elect(core);
    };
    deposed(&mut core);
    let last = core.last_index();
    let outputs = answer(&mut core, 3, empty(last));
    assert_eq!(fences(&outputs), [(3, last + 1)], "marked again");
    deposed(&mut core);
    let last = core.last_index();
    assert!(fences(&answer(&mut core, 3, told(last))).is_empty());
    assert_eq!(core.commit(), last, "a told follower counts at once");
}

/// Check quorum asks the same question as the commit does (D-049, D-212). Of five voters the
/// leader hears server 2 and a re-seeded server 5, and two are away. Before the fence is
/// committed it leaves office, and names server 5 as the answer it did not count: a leader
/// that stayed on it could commit nothing and would hold up a leader that can. Once servers 2
/// and 4 have committed the fence it stays, and commits. The leader before D-212 stays from
/// the start.
#[test]
fn an_open_fence_keeps_no_leader_in_office() {
    let hold = |variants: Variants, committed: bool| -> (Role, Vec<Vec<u64>>, bool) {
        let mut core = leader(voters(&[1, 2, 3, 4, 5]), variants);
        for from in [2, 4] {
            answer(&mut core, from, holds(1));
        }
        answer(&mut core, 5, empty(1));
        if committed {
            let last = core.last_index();
            for from in [2, 4] {
                answer(&mut core, from, holds(last));
            }
            assert_eq!(core.commit(), last);
        }
        let before = core.commit();
        propose(&mut core);
        let mut lost = Vec::new();
        for _ in 0..3 * core.config().election_ticks.0 {
            for output in core.step(Input::Tick) {
                if let Output::Trace(TraceEvent::RaftQuorumLost { uncounted, .. }) = output {
                    lost.push(uncounted);
                }
            }
            if core.role() == Role::Leader {
                let last = core.last_index();
                answer(&mut core, 2, holds(last));
                answer(&mut core, 5, rebuilt(last));
            }
        }
        (core.role(), lost, core.commit() > before)
    };
    let correct = Variants::default();
    let (role, lost, committed) = hold(correct, false);
    assert_ne!(role, Role::Leader);
    assert_eq!(lost, [vec![5]]);
    assert!(!committed);
    assert_eq!(hold(correct, true), (Role::Leader, Vec::new(), true));
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    assert_eq!(hold(before, false), (Role::Leader, Vec::new(), true));
}

/// What the re-seeded follower took while the fence was open counts in the very step that
/// commits the fence: no further answer is needed for the entries above it.
#[test]
fn the_step_that_commits_a_fence_counts_what_the_follower_holds_above_it() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    answer(&mut core, 3, empty(1));
    propose(&mut core);
    propose(&mut core);
    answer(&mut core, 3, rebuilt(4));
    assert_eq!(core.commit(), 1, "the fence at 2 is open");
    answer(&mut core, 2, holds(2));
    assert_eq!(core.commit(), 4);
}

/// A commit that passes one fence may bring the commit index past the next one, and each fence
/// that is passed counts one more follower in the same step. Of five voters 4 and 5 are
/// re-seeded, and server 3 is away until it answers for the first fence.
#[test]
fn a_commit_that_passes_one_fence_goes_on_to_the_next() {
    let mut core = leader(voters(&[1, 2, 3, 4, 5]), Variants::default());
    answer(&mut core, 2, holds(1));
    answer(&mut core, 3, holds(1));
    assert_eq!(fences(&answer(&mut core, 4, empty(1))), [(4, 2)]);
    assert_eq!(fences(&answer(&mut core, 5, empty(2))), [(5, 3)]);
    propose(&mut core);
    answer(&mut core, 2, holds(4));
    answer(&mut core, 4, rebuilt(3));
    answer(&mut core, 5, rebuilt(4));
    assert_eq!(core.commit(), 1);
    // Entry 2 with server 3, entry 3 with server 4, entry 4 with server 5.
    answer(&mut core, 3, holds(2));
    assert_eq!(core.commit(), 4);
}

/// Two followers that both lost a store do not settle each other. Of five voters servers 2, 4
/// and 5 answer, and 4 and 5 are re-seeded: the leader and server 2 are two, and neither fence
/// is committed until server 3 is back.
#[test]
fn two_open_fences_do_not_help_each_other() {
    let mut core = leader(voters(&[1, 2, 3, 4, 5]), Variants::default());
    answer(&mut core, 2, holds(1));
    answer(&mut core, 3, holds(1));
    assert_eq!(fences(&answer(&mut core, 4, empty(1))), [(4, 2)]);
    assert_eq!(fences(&answer(&mut core, 5, empty(2))), [(5, 3)]);
    for from in [4, 5] {
        answer(&mut core, from, rebuilt(3));
    }
    answer(&mut core, 2, holds(3));
    assert_eq!(core.commit(), 1);
    answer(&mut core, 3, holds(3));
    assert_eq!(core.commit(), 3);
}

/// A learner's loss needs a fence as a voter's does: it may be promoted under this leader.
/// Where the leader is a majority alone, the fence is committed on the step that raises it,
/// and the word goes out with the next append of that step.
#[test]
fn a_leader_alone_commits_a_learners_fence_on_the_same_step() {
    let mut members = voters(&[1]);
    members.learners.push(s(2));
    let mut core = leader(members, Variants::default());
    assert_eq!(core.commit(), 1, "a majority alone");
    let outputs = answer(&mut core, 2, empty(1));
    assert_eq!(fences(&outputs), [(2, 2)]);
    assert_eq!(core.commit(), 2);
    assert_eq!(appends(&outputs, 2), [(2, true)]);
}

/// A learner on a re-seeded store ends no round before its leader has committed the fence and
/// the store has the word. Server 4 comes on such a store, and it holds the log before the
/// fence is committed. A joint entry would bring the new voters in force, and the fence would
/// need a majority of them too. With the commit alone a later leader would still find the
/// mark, and need a fence of its own. So the first answer without the mark starts the catch-up
/// over behind a new no-op, and the answer that acknowledges that one brings the joint entry.
/// The leader before D-212 appends it at the first success.
#[test]
fn a_learner_ends_no_round_before_it_has_the_word() {
    let new = [1, 2, 4];
    let mut core = asked_to_change(&new, Variants::default());
    assert_eq!(fences(&answer(&mut core, 4, empty(1))), [(4, 3)]);
    assert!(rounds(&answer(&mut core, 4, rebuilt(3))).is_empty());
    answer(&mut core, 3, holds(3));
    assert_eq!(core.commit(), 3, "servers 1 and 3 have committed the fence");
    assert!(rounds(&answer(&mut core, 4, rebuilt(3))).is_empty());
    assert_eq!(core.last_index(), 3, "server 4 has not been told");
    let outputs = answer(&mut core, 4, told(3));
    assert!(rounds(&outputs).is_empty() && !joint(&core));
    assert_eq!(appends(&outputs, 4), [(4, true)], "the new no-op");
    assert_eq!(rounds(&answer(&mut core, 4, told(4))), [(4, 0, 4, true)]);
    assert!(joint(&core) && core.last_index() == 5);

    let mut before = asked_to_change(&new, Variants::of(&[Variant::ReseededCountsAtOnce]));
    answer(&mut before, 4, empty(1));
    answer(&mut before, 4, rebuilt(2));
    assert!(joint(&before) && before.last_index() == 3);
}

/// An answer without the mark may be late. The store that gave it had the word, and has been
/// lost since, and the leader has the mark of the next one already. That answer ends no round,
/// however far it reaches and however often it comes: it only starts the catch-up over, behind
/// a no-op that no lost store has seen. No second fence is needed for it. The next store's answer
/// then comes from another store than the late one, so it starts the catch-up over once more, and
/// the round ends at the no-op of that (D-231).
#[test]
fn a_late_answer_of_a_learners_lost_store_ends_no_round() {
    let mut core = asked_to_change(&[1, 2, 4], Variants::default());
    let next = |answer: Answer| Answer { store: 8, ..answer };
    answer(&mut core, 4, empty(1));
    answer(&mut core, 3, holds(3));
    answer(&mut core, 4, told(3));
    assert_eq!(
        core.last_index(),
        4,
        "the no-op that server 4 is to acknowledge"
    );
    assert!(fences(&answer(&mut core, 4, next(empty(4)))).is_empty());
    for _ in 0..2 {
        assert!(rounds(&answer(&mut core, 4, told(4))).is_empty());
        assert!(!joint(&core), "the store that holds entry 4 is gone");
        assert_eq!(core.last_index(), 5);
    }
    assert!(rounds(&answer(&mut core, 4, next(told(5)))).is_empty());
    assert!(!joint(&core) && core.last_index() == 6);
    let outputs = answer(&mut core, 4, next(told(6)));
    assert_eq!(rounds(&outputs), [(4, 0, 6, true)]);
    assert!(joint(&core) && core.last_index() == 7);
}

/// The mark may come after the round. Server 4 is a voter that a change took out and that this
/// one brings back in the same term. Its loss was settled, and the leader has forgotten that
/// fence. An answer that server 4 gave before it was told comes late, after server 4 has caught
/// up, and raises another. It takes back what the catch-up came to: the joint entry waits for
/// the new fence, and for server 4 to acknowledge a new no-op. An older leader may have told a
/// store, so an answer without the mark starts nothing while the fence is open.
#[test]
fn a_mark_takes_back_what_the_catch_up_came_to() {
    let mut core = asked_to_change(&[1, 4, 5], Variants::default());
    assert_eq!(rounds(&answer(&mut core, 4, told(2))), [(4, 0, 2, true)]);
    assert_eq!(fences(&answer(&mut core, 4, rebuilt(1))), [(4, 3)]);
    assert_eq!(rounds(&answer(&mut core, 5, holds(3))), [(5, 0, 2, true)]);
    answer(&mut core, 4, told(3));
    assert_eq!(core.last_index(), 3, "server 4 does not count");
    answer(&mut core, 2, holds(3));
    assert_eq!(core.commit(), 3, "the fence is committed");
    answer(&mut core, 5, holds(3));
    assert!(!joint(&core), "server 4 has not answered since");
    answer(&mut core, 4, told(3));
    assert!(!joint(&core) && core.last_index() == 4);
    assert_eq!(rounds(&answer(&mut core, 4, told(4))), [(4, 0, 4, true)]);
    assert!(joint(&core) && core.last_index() == 5);
}

/// Where a change brings in two servers, the first may have caught up and lose its store while
/// the second still copies the log. The leader held it for caught up on the store that is gone,
/// so its catch-up starts over: whether the next store gives the mark, or an older leader has
/// told it already and it gives none. The leader before D-212 goes on with a voter that holds
/// nothing.
#[test]
fn a_learner_that_loses_the_store_it_had_caught_up_on_starts_over() {
    let new = [1, 4, 5];
    let refuses = Answer {
        success: false,
        ..told(2)
    };
    for (lost, fenced) in [(empty(2), true), (refuses, false)] {
        let mut core = asked_to_change(&new, Variants::default());
        assert_eq!(rounds(&answer(&mut core, 4, holds(2))), [(4, 0, 2, true)]);
        assert_eq!(
            fences(&answer(&mut core, 4, lost)).len(),
            usize::from(fenced)
        );
        let last = core.last_index();
        answer(&mut core, 2, holds(last));
        assert_eq!(core.commit(), last);
        assert_eq!(
            rounds(&answer(&mut core, 5, holds(last))),
            [(5, 0, 2, true)]
        );
        assert!(!joint(&core), "server 4 holds nothing");
        answer(&mut core, 4, told(last));
        assert!(!joint(&core) && core.last_index() == last + 1);
        let outputs = answer(&mut core, 4, told(last + 1));
        assert_eq!(rounds(&outputs), [(4, 0, last + 1, true)]);
        assert!(joint(&core) && core.last_index() == last + 2);
    }

    let mut before = asked_to_change(&new, Variants::of(&[Variant::ReseededCountsAtOnce]));
    answer(&mut before, 4, holds(2));
    answer(&mut before, 4, empty(2));
    answer(&mut before, 5, holds(2));
    assert!(joint(&before));
}

/// The round after a loss is a first round again: it runs from 0, and it is timed from its own
/// start. Server 4 has copied the log in one slow round when it loses its store. The wait for the
/// word says nothing of how fast it copies the log now, so a wait longer than a minimum election
/// timeout does not make a fast round a slow one.
#[test]
fn a_catch_up_that_starts_over_is_a_first_round_again() {
    let mut core = asked_to_change(&[1, 2, 4], Variants::default());
    let slow = core.config().election_ticks.0;
    let wait = |core: &mut Raft, others: &[(u64, Answer)]| {
        for _ in 0..slow {
            core.step(Input::Tick);
            for &(from, with) in others {
                answer(core, from, with);
            }
        }
        assert_eq!(core.role(), Role::Leader);
    };
    wait(&mut core, &[(3, holds(2))]);
    assert_eq!(rounds(&answer(&mut core, 4, holds(2))), [(4, 0, 2, false)]);
    assert_eq!(fences(&answer(&mut core, 4, empty(2))), [(4, 3)]);
    wait(&mut core, &[(3, holds(3)), (4, rebuilt(3))]);
    assert_eq!(core.commit(), 3, "the fence is committed");
    answer(&mut core, 4, told(3));
    core.step(Input::Tick);
    let outputs = answer(&mut core, 4, told(4));
    assert_eq!(rounds(&outputs), [(4, 0, 4, true)]);
    let ticks = outputs.iter().find_map(|output| match output {
        Output::Trace(TraceEvent::RaftLearnerRound { ticks, .. }) => Some(*ticks),
        _ => None,
    });
    assert_eq!(ticks, Some(1));
}

/// The leader says the word once the fence is committed, in every append from then on, and to
/// that follower alone. The leader that says it before the commit is
/// [`Variant::ReseededToldAtOnce`].
#[test]
fn the_word_is_said_from_the_fences_commit_on_and_to_that_follower_alone() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    let outputs = answer(&mut core, 3, empty(1));
    assert_eq!(appends(&outputs, 3), [(2, false)], "the fence is open");
    answer(&mut core, 3, rebuilt(2));
    let settled = |outputs: &[Output], to: u64| -> Vec<bool> {
        appends(outputs, to).iter().map(|append| append.1).collect()
    };
    assert_eq!(settled(&heartbeat(&mut core), 3), [false]);
    answer(&mut core, 2, holds(2));
    assert_eq!(core.commit(), 2);
    let outputs = heartbeat(&mut core);
    assert_eq!(settled(&outputs, 3), [true]);
    assert_eq!(settled(&outputs, 2), [false]);
    assert_eq!(settled(&propose(&mut core), 3), [true], "with entries too");

    let mut early = leader(
        voters(&[1, 2, 3]),
        Variants::of(&[Variant::ReseededToldAtOnce]),
    );
    answer(&mut early, 2, holds(1));
    let outputs = answer(&mut early, 3, empty(1));
    assert_eq!(fences(&outputs), [(3, 2)]);
    assert_eq!(appends(&outputs, 3), [(2, true)], "said and not committed");
    assert_eq!(early.commit(), 1);
}

/// A follower that is fed a snapshot gets no entries while the stream runs, and hears the word
/// all the same: the heartbeats beside the stream say it from the fence's commit on.
#[test]
fn the_word_is_said_beside_a_snapshot_stream() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    core.step(Input::Applied(1));
    assert_eq!(fences(&answer(&mut core, 3, empty(0))), [(3, 2)]);
    let term = core.term();
    core.step(Input::SnapshotTaken { index: 1, term });
    let outputs = heartbeat(&mut core);
    let streams = |output: &Output| {
        matches!(
            output,
            Output::Snapshot(SnapshotAction::Install { to, .. }) if *to == s(3)
        )
    };
    assert!(outputs.iter().any(streams), "{outputs:?}");
    assert_eq!(appends(&outputs, 3), [(2, false)], "the fence is open");
    answer(&mut core, 2, holds(2));
    assert_eq!(core.commit(), 2);
    assert_eq!(appends(&heartbeat(&mut core), 3), [(2, true)]);
}

/// What the lost store acknowledged may arrive after the leader has heard of the loss. That
/// store was gone by then, so nothing it held lies at or above the fence. Its answer commits
/// nothing while the fence is open, and reaches nothing new afterwards.
#[test]
fn a_late_answer_of_the_lost_store_commits_nothing() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    answer(&mut core, 2, holds(1));
    propose(&mut core);
    assert_eq!(fences(&answer(&mut core, 3, empty(2))), [(3, 3)]);
    answer(&mut core, 3, holds(2));
    assert_eq!(core.commit(), 1, "the fence is open");
    answer(&mut core, 2, holds(3));
    propose(&mut core);
    answer(&mut core, 3, holds(2));
    assert_eq!(core.commit(), 3, "the lost store never held entry 4");
}

/// An install that ends before the rebuilt store has answered any append raises the follower's
/// match to the snapshot's last index, which is committed already. The first append above it
/// brings a marked answer, and that one raises the fence.
#[test]
fn an_install_before_the_first_marked_answer_commits_nothing() {
    let mut core = leader(voters(&[1, 2, 3]), Variants::default());
    propose(&mut core);
    answer(&mut core, 2, holds(2));
    assert_eq!(core.commit(), 2);
    core.step(Input::SnapshotInstalled {
        to: s(3),
        index: 2,
        incarnation: 7,
    });
    propose(&mut core);
    assert_eq!(core.commit(), 2);
    let outputs = answer(&mut core, 3, rebuilt(3));
    assert_eq!(fences(&outputs), [(3, 4)]);
    assert_eq!(core.commit(), 2);
    answer(&mut core, 2, holds(4));
    assert_eq!(core.commit(), 4);
}

/// An empty append of `term` that says the word.
fn word(term: Term) -> Input {
    Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term,
            prev_index: 0,
            prev_term: 0,
            entries: Vec::new(),
            commit: 0,
            sent: 1,
            settled: true,
        },
        now: 1,
    }
}

/// A replica of term 4 on an empty store.
fn follower(quarantined: bool) -> Raft {
    Raft::restore_compacted(
        s(3),
        voters(&[1, 2, 3]),
        RaftConfig::default(),
        7,
        4,
        None,
        0,
        0,
        None,
        Vec::new(),
        quarantined,
    )
}

/// A replica takes the word from the leader of its own term, in one batch with that term, and
/// the batch comes before the answer. It is stored once. A word of an older term is not taken,
/// as nothing of such an append is: its sender hears the term and no more. This test alone
/// holds that. The older word is true as well, since a fence that was committed is in the log
/// of every later leader, so no schedule of the cores breaks by it. A store that lost nothing
/// has nothing to settle.
#[test]
fn the_word_is_stored_with_its_term_before_the_answer_leaves() {
    let mut told = follower(true);
    let outputs = told.step(word(6));
    let Some(Output::Persist(persist)) = outputs.first() else {
        panic!("the batch comes first: {outputs:?}");
    };
    assert!(persist.settled && persist.term == 6, "{persist:?}");
    assert_eq!(marks(&outputs), [false]);
    assert!(told.settled());
    assert!(outputs.iter().any(|output| matches!(
        output,
        Output::Trace(TraceEvent::RaftReseedSettled {
            server: 3,
            term: 6,
            ..
        })
    )));
    let again = told.step(word(6));
    assert!(!again.iter().any(|o| matches!(o, Output::Persist(_))));

    let mut older = follower(true);
    let outputs = older.step(word(3));
    assert!(!older.settled());
    assert_eq!(marks(&outputs), [true]);

    let mut whole = follower(false);
    let outputs = whole.step(word(6));
    assert!(!whole.settled());
    assert!(
        !outputs
            .iter()
            .any(|output| matches!(output, Output::Persist(persist) if persist.settled))
    );
}

/// The word ends the mark and nothing else of the quarantine (D-035): the replica gives no
/// vote and no pre-vote, does not campaign, and promises nothing.
#[test]
fn a_told_replica_is_quarantined_still() {
    let mut core = follower(true);
    core.step(word(6));
    assert!(core.settled() && core.quarantined());
    let append = Message::AppendEntries {
        term: 6,
        prev_index: 0,
        prev_term: 0,
        entries: vec![command(6, 1)],
        commit: 1,
        sent: 9,
        settled: true,
    };
    let outputs = core.step(Input::Message {
        from: s(1),
        message: append,
        now: 1,
    });
    assert!(outputs.iter().any(|output| matches!(
        output,
        Output::Send {
            message: Message::AppendEntriesResponse {
                success: true,
                echo: 0,
                ..
            },
            ..
        }
    )));
    for _ in 0..10 * core.config().election_ticks.1 {
        assert!(core.step(Input::Tick).is_empty(), "it does not campaign");
    }
    let asks = [
        Message::PreVote {
            term: 7,
            last_index: 9,
            last_term: 6,
        },
        Message::RequestVote {
            term: 7,
            last_index: 9,
            last_term: 6,
            transfer: false,
            asker: None,
        },
    ];
    for message in asks {
        let outputs = core.step(Input::Message {
            from: s(2),
            message,
            now: 1,
        });
        let granted = outputs.iter().any(|output| {
            matches!(
                output,
                Output::Send {
                    message: Message::PreVoteResponse { granted: true, .. }
                        | Message::RequestVoteResponse { granted: true, .. },
                    ..
                }
            )
        });
        assert!(!granted, "{outputs:?}");
    }
}

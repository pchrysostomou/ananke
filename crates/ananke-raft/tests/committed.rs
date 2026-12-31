//! The word that an entry is committed, from beside the log ([`Input::Committed`]): what a log
//! takes from it, and what it does not.
// D-262

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

/// A follower in term 4 with a snapshot of the entries 1 to 5, the last of term 3, and after it
/// the entries 6 of term 3 and 7 to 9 of term 4. It has heard of no commit past the snapshot.
fn follower() -> Raft {
    let entry = |term: Term, index: Index| Entry {
        term,
        index,
        payload: Payload::Command(Bytes::from_static(b"x")),
    };
    let core = Raft::restore_compacted(
        ServerId(3),
        Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
        RaftConfig::default(),
        7,
        4,
        None,
        5,
        3,
        None,
        vec![entry(3, 6), entry(4, 7), entry(4, 8), entry(4, 9)],
        false,
    );
    assert_eq!((core.role(), core.commit()), (Role::Follower, 5));
    core
}

/// What the word that the entry `index` of `term` is committed makes the core do: the commit
/// indexes that it traces, and how far it has entries applied.
fn told(core: &mut Raft, index: Index, term: Term) -> (Vec<Index>, Vec<Index>) {
    let outputs = core.step(Input::Committed { index, term });
    let mut raised = (Vec::new(), Vec::new());
    for output in outputs {
        match output {
            Output::Trace(TraceEvent::RaftCommit { index, .. }) => raised.0.push(index),
            Output::Apply { through } => raised.1.push(through),
            other => panic!("the word makes the core do something else: {other:?}"),
        }
    }
    raised
}

/// The commit index goes up to the entry that the word names, over the entries of earlier terms
/// before it, and the entries up to it are applied. It goes no further, although the log does.
#[test]
fn the_word_raises_the_commit_to_the_entry_it_names() {
    let mut core = follower();
    assert_eq!(told(&mut core, 6, 3), (vec![6], vec![6]));
    assert_eq!(core.commit(), 6);
    assert_eq!(told(&mut core, 8, 4), (vec![8], vec![8]));
    assert_eq!((core.commit(), core.last_index()), (8, 9));
}

/// An entry of another term at that index is not the entry that committed. The log up to it need
/// not be the committed one, so nothing is raised, whichever of the two terms is the later one.
#[test]
fn an_entry_of_another_term_raises_nothing() {
    let mut core = follower();
    for (index, term) in [(6, 4), (7, 3), (9, 5)] {
        assert_eq!(told(&mut core, index, term), (vec![], vec![]), "{index}");
        assert_eq!(core.commit(), 5, "{index} of term {term}");
    }
}

/// A log that ends before the entry does not hold it, and what it holds need not be committed.
#[test]
fn an_index_past_the_log_raises_nothing() {
    let mut core = follower();
    assert_eq!(told(&mut core, 10, 4), (vec![], vec![]));
    assert_eq!((core.commit(), core.last_index()), (5, 9));
}

/// The word can come late, or again. A commit index that has passed the entry stays where it is,
/// and nothing is applied a second time.
#[test]
fn a_commit_never_goes_back() {
    let mut core = follower();
    assert_eq!(told(&mut core, 8, 4), (vec![8], vec![8]));
    for (index, term) in [(8, 4), (7, 4), (6, 3), (5, 3), (0, 0)] {
        assert_eq!(told(&mut core, index, term), (vec![], vec![]), "{index}");
        assert_eq!(core.commit(), 8, "{index}");
    }
}

/// A leader's commit index goes to an entry of its own term and to no older one, by its own count
/// (RAFT.md §1). So a leader that holds the entry takes nothing from the word. The same core took
/// it as a follower a moment before.
#[test]
fn a_leader_takes_nothing_from_the_word() {
    let mut core = follower();
    assert_eq!(told(&mut core, 6, 3), (vec![6], vec![6]));
    for _ in 0..1_000 {
        for output in core.step(Input::Tick) {
            let Output::Send { to, message } = output else {
                continue;
            };
            let message = match message {
                Message::PreVote { term, .. } => Message::PreVoteResponse {
                    term,
                    granted: true,
                },
                Message::RequestVote { term, .. } => Message::RequestVoteResponse {
                    term,
                    granted: true,
                    asker: None,
                },
                _ => continue,
            };
            for asked in core.step(Input::Message {
                from: to,
                message,
                now: 1,
            }) {
                // The answers to the pre-vote bring the requests for the vote itself.
                if let Output::Send {
                    to,
                    message: Message::RequestVote { term, .. },
                } = asked
                {
                    let granted = Message::RequestVoteResponse {
                        term,
                        granted: true,
                        asker: None,
                    };
                    core.step(Input::Message {
                        from: to,
                        message: granted,
                        now: 1,
                    });
                }
            }
        }
        if core.role() == Role::Leader {
            break;
        }
    }
    assert_eq!((core.role(), core.commit()), (Role::Leader, 6));
    assert_eq!(told(&mut core, 8, 4), (vec![], vec![]));
    assert_eq!(core.commit(), 6);
}

//! What a node promises of a range that it holds nothing of yet (SHARD.md §5, Q22; D-251).
//!
//! A node can get a message of a range before it has a replica of it. It then keeps a
//! *placeholder* of the range, which has no log, no descriptor and no span. A placeholder is asked
//! for its vote like any voter, and here is what it answers: the rules of Raft for a server whose
//! log is empty (Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm*,
//! Figure 2). A [`Promise`] is the term and the vote that go with that, and [`Past`] says when a
//! node may give one at all.
//!
//! These are functions of what they are given. Who keeps a promise on the disk, and who hands it
//! to the replica that takes the placeholder's place, is the server's. `model` runs these
//! functions in every order that its bounds allow.
// D-251: a placeholder votes where its engine has never held the range.

use ananke_raft::{ServerId, Term};

#[cfg(test)]
mod model;

/// What a node knows of itself and a range that it has no replica of, as far as it decides
/// whether the range's placeholder there may vote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Past {
    /// A re-seed built the engine that the node runs on, and nothing shows that the range was made
    /// after that loss (D-326). The engine that it lost may have held a replica of the range, or a
    /// promise, and the vote in it is forgotten (D-035).
    pub rebuilt: bool,
    /// The node has a mark of the range: it held a replica, was out of the range and deleted it.
    /// What that replica had acknowledged is gone, so its vote would no longer stand for it
    /// (D-211).
    pub left: bool,
    /// A replica of the range is on the node, or is being made there now. A vote is the replica's
    /// from the moment that whoever makes it has read the promise. The node counts a range so too
    /// where its engine had something of it at the start that is neither a replica nor a promise.
    pub held: bool,
}

impl Past {
    /// Whether a placeholder may vote: only where the engine has never held the range.
    #[must_use]
    pub fn may_vote(self) -> bool {
        !(self.rebuilt || self.left || self.held)
    }
}

/// The term that a placeholder's node has reached in a range, and the vote it gave in that term.
/// It is on the disk before the answer that rests on it leaves.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Promise {
    /// The highest term in which the node was asked for its vote. 0 where it never was.
    pub term: Term,
    /// Whom the node voted for in that term.
    pub vote: Option<ServerId>,
}

impl Promise {
    /// What the node has promised once `candidate` has asked for its vote in `term`, and whether
    /// `candidate` gets that vote. No log is compared: the node's is empty, and every log is at
    /// least as new as that. A request from an earlier term changes nothing and gets no vote.
    #[must_use]
    pub fn vote(self, term: Term, candidate: ServerId) -> (Self, bool) {
        let standing = if term > self.term {
            Self { term, vote: None }
        } else {
            self
        };
        if term < self.term || standing.vote.is_some_and(|vote| vote != candidate) {
            return (standing, false);
        }
        let vote = Some(candidate);
        (Self { term, vote }, true)
    }

    /// Whether a pre-vote for `term` is granted, which promises nothing. As at any server, the
    /// term has to be a later one, and the node must not have heard from a leader of the range
    /// within a minimum election timeout (RAFT.md §1).
    #[must_use]
    pub fn pre_vote(self, term: Term, hears_a_leader: bool) -> bool {
        term > self.term && !hears_a_leader
    }

    /// The term and the vote that a replica of the range starts with on this node, where whatever
    /// makes it brings `term`: a split brings 1 and an install its stream's. The later term
    /// stands, and the vote goes with the promise's own term.
    #[must_use]
    pub fn replica(self, term: Term) -> (Term, Option<ServerId>) {
        if self.term >= term {
            (self.term, self.vote)
        } else {
            (term, None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: ServerId = ServerId(1);
    const B: ServerId = ServerId(2);

    #[test]
    fn a_promise_is_given_once_in_a_term_and_again_to_the_same_candidate() {
        let (first, granted) = Promise::default().vote(2, A);
        assert_eq!(
            (first, granted),
            (
                Promise {
                    term: 2,
                    vote: Some(A)
                },
                true
            )
        );
        assert_eq!(first.vote(2, B), (first, false), "a second candidate");
        assert_eq!(first.vote(2, A), (first, true), "the same one again");
        assert_eq!(first.vote(1, A), (first, false), "an earlier term");
        let later = Promise {
            term: 3,
            vote: Some(B),
        };
        assert_eq!(first.vote(3, B), (later, true), "a later term");
    }

    #[test]
    fn a_pre_vote_wants_a_later_term_and_no_leader() {
        let promise = Promise {
            term: 2,
            vote: Some(A),
        };
        assert!(promise.pre_vote(3, false));
        assert!(!promise.pre_vote(3, true), "it hears a leader");
        assert!(!promise.pre_vote(2, false), "it has that term already");
    }

    #[test]
    fn a_replica_starts_in_the_later_term_with_the_vote_of_that_term() {
        let promise = Promise {
            term: 3,
            vote: Some(A),
        };
        assert_eq!(promise.replica(1), (3, Some(A)));
        assert_eq!(promise.replica(3), (3, Some(A)));
        assert_eq!(promise.replica(4), (4, None));
        assert_eq!(Promise::default().replica(1), (1, None));
    }

    #[test]
    fn only_an_engine_that_never_held_the_range_votes() {
        let never = Past::default();
        assert!(never.may_vote());
        for past in [
            Past {
                rebuilt: true,
                ..never
            },
            Past {
                left: true,
                ..never
            },
            Past {
                held: true,
                ..never
            },
        ] {
            assert!(!past.may_vote(), "{past:?}");
        }
    }
}

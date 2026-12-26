//! What a placeholder answers a candidate (SHARD.md §5, Q22; D-NNN).
//!
//! [`crate::promise`] says who may vote and for whom. This is where the node keeps to it.
//!
//! **A vote is on the disk before it leaves, and no maker of a replica writes beside it.** The
//! term and the vote are written where a replica of the range has them. Three write there: a
//! placeholder's vote, the split's apply that makes the replica, and an install that makes it.
//! Each does so under the range's hold in [`crate::install::SwitchOrSplit`]. A vote takes the hold
//! in the step that decides it and lets go once it is synced, and a maker lets go once the range is
//! in the host's table. So a maker that begins after a vote waits for it, and reads it. A candidate
//! that asks while a maker has the hold gets no answer, and neither does one that asks while a
//! vote is being written. The `raft` task never waits for the hold.
// D-NNN: a placeholder votes where its engine has never held the range.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{Clock, Environment, Instant, TraceEvent};
use ananke_raft::core::RaftConfig;
use ananke_raft::store::{KeyPrefix, RaftStore, promise_into};
use ananke_raft::types::ServerId;
use ananke_raft::{Message, Output, Term};
use ananke_storage::WriteBatch;

use super::{ServerHost, lock};
use crate::collection::Marks;
use crate::node::Answer;
use crate::promise::{Past, Promise};
use crate::range::RangeId;
use crate::range_variant::RangeVariant;

/// What a node's placeholders vote by, beside what the host has.
pub(super) struct Votes<E: Environment> {
    /// The store that the node's one engine was opened through: it is there on a node that holds
    /// no replica yet.
    anchor: Arc<RaftStore<E>>,
    /// What the node keeps of the ranges that it has left.
    marks: Marks,
    /// A minimum election timeout.
    timeout: Duration,
    /// No pre-vote is granted before this: one timeout after the node's start, as at any server
    /// (D-215).
    quiet: Instant,
    /// When each placeholder last heard a leader of its range.
    heard: Mutex<BTreeMap<RangeId, Instant>>,
}

impl<E: Environment> Votes<E> {
    pub(super) fn new(env: &E, anchor: Arc<RaftStore<E>>, marks: Marks, raft: &RaftConfig) -> Self {
        let timeout = Duration::from_nanos(raft.tick_nanos.saturating_mul(raft.election_ticks.0));
        Self {
            anchor,
            marks,
            timeout,
            quiet: env.clock().now() + timeout,
            heard: Mutex::default(),
        }
    }

    /// Whether the node has heard a leader of `range` within a minimum election timeout, or has
    /// not run for that long.
    fn hears_a_leader(&self, range: RangeId, now: Instant) -> bool {
        let heard = lock(&self.heard).get(&range).copied();
        now < self.quiet || heard.is_some_and(|at| now < at + self.timeout)
    }
}

/// The record that the disk has `promise` for the placeholder of `range`.
fn promised(range: RangeId, promise: Promise) -> TraceEvent {
    TraceEvent::RangePromised {
        range: range.get(),
        term: promise.term,
        vote: promise.vote.map(|vote| vote.0),
    }
}

impl<E: Environment> ServerHost<E> {
    /// What the node says as it makes the placeholder of `range`: what it has promised so far,
    /// which a start has read back from the disk. A placeholder that may not vote, or that keeps
    /// nothing of its votes, says nothing (check 20).
    pub(super) fn placeholder_made(&self, range: RangeId) -> Option<Output> {
        let votes = self.votes.as_ref()?;
        let past = Past {
            rebuilt: self.on_a_reseed,
            left: votes.marks.of(range).is_some(),
            held: false,
        };
        let keeps = !self
            .range_variants
            .contains(RangeVariant::UninitialisedReplicaVotes);
        (past.may_vote() && keeps)
            .then(|| Output::Trace(promised(range, self.switching.promise(range))))
    }

    /// The term in which a placeholder refuses a leader's append of `term`: that one, or the later
    /// one that the node has promised, as any server refuses it. An append that is not from an
    /// earlier term is a leader heard. The promise takes nothing from it.
    pub(super) fn leader_is_heard(&self, range: RangeId, term: Term) -> Term {
        let Some(votes) = &self.votes else {
            return term;
        };
        let promised = self.switching.promise(range).term;
        if term >= promised {
            lock(&votes.heard).insert(range, self.env.clock().now());
        }
        term.max(promised)
    }

    /// What the placeholder of `range` answers a candidate. It is silent where the node may not
    /// vote ([`Past`]), and as any server is, but for its trace, where a request for a vote comes
    /// while it hears a leader. Another message gets no answer.
    pub(super) fn candidate_asks(
        &self,
        range: RangeId,
        from: ServerId,
        message: &Message,
    ) -> Answer {
        let (term, pre, transfer) = match message {
            Message::PreVote { term, .. } => (*term, true, false),
            Message::RequestVote { term, transfer, .. } => (*term, false, *transfer),
            _ => return Answer::default(),
        };
        let Some(votes) = &self.votes else {
            return Answer::default();
        };
        // The hold first and the table under it: a maker can have ended since the host looked.
        let hold = self.switching.try_enter(range);
        let past = Past {
            rebuilt: self.on_a_reseed,
            left: votes.marks.of(range).is_some(),
            held: hold.is_none()
                || lock(&self.descriptors).contains_key(&range)
                || lock(&self.stores).contains_key(&range),
        };
        let t = self.env.clock().now();
        let zz = |what: String| ananke_raft::zz::say(format!("{t:?} node {} placeholder of {} asked by {}: {message:?}: {what}", self.id.0, range.get(), from.0));
        if !past.may_vote() {
            zz(format!("silent, may not vote: {past:?}, hold taken {}", hold.is_none()));
            return Answer::default();
        }
        let server = self.id.0;
        let vote = move |granted| TraceEvent::RaftVote {
            server,
            range: range.get(),
            term,
            candidate: from.0,
            granted,
            pre,
        };
        let promise = self.switching.promise(range);
        let hears = votes.hears_a_leader(range, self.env.clock().now());
        if pre {
            let granted = promise.pre_vote(term, hears);
            zz(format!("pre-vote granted {granted}, hears {hears}, promise {promise:?}"));
            let term = if granted { term } else { promise.term };
            let message = Message::PreVoteResponse { term, granted };
            let answer = Output::Send { to: from, message };
            return Answer::early(vec![Output::Trace(vote(granted)), answer]);
        }
        zz(format!("vote: hears {hears}, promise {promise:?}, answers {:?}", promise.vote(term, from)));
        if hears && !transfer {
            return Answer::early(vec![Output::Trace(vote(false))]);
        }
        let (next, granted) = promise.vote(term, from);
        let answer = Output::Send {
            to: from,
            message: Message::RequestVoteResponse {
                term: next.term,
                granted,
            },
        };
        let forgets = self
            .range_variants
            .contains(RangeVariant::PlaceholderVoteNotDurable);
        if !granted || next == promise {
            return Answer::early(vec![Output::Trace(vote(granted)), answer]);
        }
        if forgets {
            // It says and does all that the correct node does, but for the write.
            self.switching.promised(range, next);
            let said = Output::Trace(promised(range, next));
            return Answer::early(vec![said, Output::Trace(vote(true)), answer]);
        }
        let mut batch = WriteBatch::new();
        let prefix = KeyPrefix::group(range.get());
        promise_into(&prefix, next.term, next.vote, &mut batch);
        let env = self.env.clone();
        let decided = env.decision();
        let engine = votes.anchor.engine().clone();
        let switching = self.switching.clone();
        Answer {
            early: Vec::new(),
            persist: Some(Box::pin(async move {
                engine.write(batch, true).await?;
                // Traced once it is durable, and before a maker of the replica can go on.
                env.trace(promised(range, next));
                env.trace_decided(decided, vote(true));
                switching.promised(range, next);
                drop(hold);
                Ok(())
            })),
            later: vec![answer],
        }
    }
}

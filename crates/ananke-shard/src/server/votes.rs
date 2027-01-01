//! What a placeholder answers a candidate (SHARD.md §5, Q22; D-251).
//!
//! [`crate::promise`] says who may vote and for whom. This is where the node keeps to it.
//!
//! **A vote is on the disk before it leaves, and no maker of a replica writes beside it.** The
//! term and the vote are written where a replica of the range has them. Three write there: a
//! placeholder's vote, the split's apply that makes the replica, and an install that makes it.
//! Each does so under the range's hold in [`crate::install::SwitchOrSplit`]. A vote takes the hold
//! in the step that decides it and lets go once it is synced, and a maker lets go once the range is
//! in the host's table. So a maker that begins after a vote waits for it, and reads it. The `raft`
//! task never waits for the hold.
//!
//! **Beside a leader it answers as any server does.** For one minimum election timeout after an
//! append of a leader of the range, and after the node's start, it grants no pre-vote and gives a
//! candidate no answer, unless a leader handed its office to that candidate.
//!
//! **A request for a vote that comes meanwhile waits.** A candidate asks once in a term, and a
//! request that is lost costs an election that two voters could decide at once a whole timeout. So
//! the node keeps the one that comes while the range is held, or while its new core is on its way
//! to the `raft` task. The core takes it first of all, and it starts with the promise, so it gives
//! no second vote in a term that the placeholder voted in. One that came while a vote was being
//! written is asked anew once that is done. It is dropped where a maker ends with no replica. A
//! pre-vote comes again, and is not kept.
// D-251: a placeholder votes where its engine has never held the range.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{Clock, Environment, Instant, TraceEvent};
use ananke_raft::core::RaftConfig;
use ananke_raft::store::{KeyPrefix, RaftStore, promise_into};
use ananke_raft::{Message, Output, Term};
use ananke_storage::WriteBatch;

use super::{Local, ServerHost, lock};
use crate::collection::Marks;
use crate::descriptor::RangeDescriptor;
use crate::made_after::{Gone, speaks};
use crate::node::Answer;
use crate::promise::{Past, Promise};
use crate::range::RangeId;
use crate::range_variant::RangeVariant;
use crate::round::Unheld;
use crate::system::META_RANGE;

/// What a node's placeholders vote by, beside what the host has.
pub(super) struct Votes<E: Environment> {
    /// The store that the node's one engine was opened through: it is there on a node that holds
    /// no replica yet.
    anchor: Arc<RaftStore<E>>,
    /// What the node keeps of the ranges that it has left.
    marks: Marks,
    /// The ranges of which the engine held something at the node's start that is neither a replica
    /// nor a promise.
    unread: BTreeSet<RangeId>,
    /// A minimum election timeout.
    timeout: Duration,
    /// Whether a store that was built after a loss can vote again here.
    // D-326
    again: bool,
    /// No pre-vote is granted before this: one timeout after the node's start, as at any server
    /// (D-215).
    quiet: Instant,
    /// When each placeholder last heard a leader of its range.
    heard: Mutex<BTreeMap<RangeId, Instant>>,
}

impl<E: Environment> Votes<E> {
    pub(super) fn new(
        env: &E,
        anchor: Arc<RaftStore<E>>,
        marks: Marks,
        unread: BTreeSet<RangeId>,
        raft: &RaftConfig,
    ) -> Self {
        let timeout = Duration::from_nanos(raft.tick_nanos.saturating_mul(raft.election_ticks.0));
        Self {
            anchor,
            marks,
            unread,
            timeout,
            again: raft.votes_again(),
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
    /// What decides whether the placeholder of `range` may vote. `held` says that a replica of it
    /// is on the node or being made there.
    fn past(&self, votes: &Votes<E>, range: RangeId, held: bool) -> Past {
        Past {
            rebuilt: self.on_a_reseed,
            left: votes.marks.of(range).is_some(),
            held: held || votes.unread.contains(&range),
        }
    }

    /// What the node says as it makes the placeholder of `range`: what it has promised so far,
    /// which a start has read back from the disk. A placeholder that may not vote, or that keeps
    /// nothing of its votes, says nothing (check 20).
    pub(super) fn placeholder_made(&self, range: RangeId) -> Option<Output> {
        let past = self.past(self.votes.as_ref()?, range, false);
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

    /// Keeps `asked`, if it asks for a vote, for the replica of its range that is being made here.
    /// `VoteRequestNotKept` drops it, and so does a node whose placeholders vote for nobody.
    pub(super) fn waits_for_the_replica(&self, asked: &Unheld) {
        let dropped = self
            .range_variants
            .contains(RangeVariant::VoteRequestNotKept);
        let asks = matches!(asked.message, Message::RequestVote { .. });
        if asks && self.votes.is_some() && !dropped {
            self.switching.keep(asked.clone());
        }
    }

    /// Whether `range`, which has no replica here, was made after the loss of this node's engine
    /// ([`crate::made_after`]). Where the node does not know the range it looks for it in the meta range, and answers by
    /// what it found once it is asked again.
    ///
    /// A replica here that still has the key shows it too, under its hold: a split or an install changes what the table
    /// says of it a moment after its store.
    // D-326
    fn is_young(&self, votes: &Votes<E>, range: RangeId) -> bool {
        let (variants, made_after) = (self.range_variants, &self.switching.made_after);
        if !votes.again || variants.contains(RangeVariant::YoungRangeMarked) {
            return false;
        }
        let Some(known) = made_after.known(range) else {
            self.looks_for(range, votes.timeout);
            return false;
        };
        if made_after.proves(&known, variants) {
            return true;
        }
        let has = |of: &RangeDescriptor| Gone {
            start: of.start.clone(),
            end: of.end.clone(),
            generation: of.generation,
        };
        let shows = |of: &RangeDescriptor| has(of).proves(&known, variants);
        let by = {
            let table = lock(&self.descriptors);
            let by = table.iter().find(|&(_, of)| shows(of));
            by.map(|(by, _)| *by)
        };
        let hold = by.and_then(|by| self.switching.try_enter(by));
        let (Some(by), Some(_hold)) = (by, hold) else {
            return false;
        };
        let still = lock(&self.descriptors).get(&by).is_some_and(shows);
        let store = lock(&self.stores).get(&by).cloned();
        still && store.is_some_and(|store| speaks(&store, variants))
    }

    /// Looks for `range` in this node's replica of the meta range, beside what else it does. That is one range, which is
    /// never split, so the replica has the record of each range that was told of. It can be behind: then the range is
    /// found at a later question. An error of the read ends the server, as that of an apply does (D-294).
    // D-326
    fn looks_for(&self, range: RangeId, pause: Duration) {
        let now = self.env.clock().now();
        let Some(store) = lock(&self.stores).get(&META_RANGE).cloned() else {
            return;
        };
        if self.switching.made_after.wants(range, now, pause) {
            let (switching, local) = (self.switching.clone(), self.local.clone());
            self.env.spawn("made-after", async move {
                let now = store.engine().snapshot();
                match crate::meta::records(store.engine(), &now).await {
                    Ok(records) => switching.made_after.found(records.values()),
                    Err(error) => local.push(Local::Failed(error)),
                }
            });
        }
    }

    /// What the placeholder of a range answers a candidate. It is silent where the node may not
    /// vote ([`Past`]), and as any server is, but for its trace, where a request for a vote comes
    /// while it hears a leader. Another message gets no answer.
    ///
    /// On an engine that a re-seed built it says what it has promised before its first answer, and not as it is made.
    pub(super) fn candidate_asks(&self, asked: &Unheld) -> Answer {
        let mut said = Vec::new();
        let mut answer = self.answers(asked, &mut said);
        said.append(&mut answer.early);
        answer.early = said;
        answer
    }

    fn answers(&self, asked: &Unheld, said: &mut Vec<Output>) -> Answer {
        let (range, from) = (asked.range, asked.from);
        let (term, pre, transfer, asker) = match &asked.message {
            Message::PreVote { term, .. } => (*term, true, false, None),
            Message::RequestVote {
                term,
                transfer,
                asker,
                ..
            } => (*term, false, *transfer, *asker),
            _ => return Answer::default(),
        };
        let Some(votes) = &self.votes else {
            return Answer::default();
        };
        // The hold first and the table under it: a maker can have ended since the host looked.
        let hold = self.switching.try_enter(range);
        let held = hold.is_none()
            || lock(&self.descriptors).contains_key(&range)
            || lock(&self.stores).contains_key(&range);
        if held {
            self.waits_for_the_replica(asked);
        }
        let mut past = self.past(votes, range, held);
        // D-326
        if past.rebuilt && !past.left && !past.held && self.is_young(votes, range) {
            past.rebuilt = false;
            if self.switching.made_after.says(range) {
                let promise = self.switching.promise(range);
                said.push(Output::Trace(promised(range, promise)));
            }
        }
        if !past.may_vote() {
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
            let term = if granted { term } else { promise.term };
            let message = Message::PreVoteResponse { term, granted };
            let answer = Output::Send { to: from, message };
            return Answer::early(vec![Output::Trace(vote(granted)), answer]);
        }
        if hears && !transfer {
            return Answer::early(vec![Output::Trace(vote(false))]);
        }
        let (next, granted) = promise.vote(term, from);
        let answer = Output::Send {
            to: from,
            message: Message::RequestVoteResponse {
                term: next.term,
                granted,
                // D-312: this node has no store here, and the number is the asker's.
                asker,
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
                // Traced once it is durable, and before a maker of the replica can go on. Both are
                // of the step that took the request, however long the write took.
                env.trace_decided(decided, promised(range, next));
                env.trace_decided(decided, vote(true));
                switching.promised(range, next);
                if let Some(hold) = hold {
                    hold.voted();
                }
                Ok(())
            })),
            later: vec![answer],
        }
    }
}

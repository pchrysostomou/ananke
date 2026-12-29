//! The reader of [`super::Judge`] as it was until D-283, kept to judge it by. It holds the answers that
//! wait in one list for the whole cluster, and walks over all of them with each answer that comes. On the
//! run of 118 ranges in `sim/balance/cluster.rs` that was 49 of a seed's 71 seconds. The two are asked
//! for the same words on the same records in the tests beside this.

use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MessageId, NodeId, TraceEvent};
use ananke_raft::invariants::{Answer, Checker, Traced};

use super::{Sent, margin};

/// An answer at a leader's node, which may not have stepped on it yet.
struct Waiting {
    to: NodeId,
    answer: Answer,
    /// When it was delivered.
    at: Instant,
    /// From when on the leader must have taken it in.
    due: Instant,
}

/// The reader with one list for the whole cluster.
pub struct Plain {
    checker: Checker,
    /// The changes under way, each by its leader's node and its range, with the voters that it
    /// asks for. No answer from outside one matters: with each change a leader's record of a
    /// learner begins anew. One that its leader gave up asks for no voters any more, and stays
    /// here until its leader takes another: an answer that is on its way comes in that one.
    changing: BTreeMap<(u64, u64), Vec<u64>>,
    sent: BTreeMap<MessageId, Sent>,
    waiting: Vec<Waiting>,
    /// The nodes that stand still, each since when.
    paused: BTreeMap<NodeId, Instant>,
}

impl Plain {
    /// `checker`, which is one [`Checker::for_membership`], with nothing folded yet.
    #[must_use]
    pub fn new(checker: Checker) -> Self {
        Self {
            checker: checker.with_deliveries(),
            changing: BTreeMap::new(),
            sent: BTreeMap::new(),
            waiting: Vec::new(),
            paused: BTreeMap::new(),
        }
    }

    fn push(&mut self, record: &TraceRecord) {
        if let TraceEvent::RaftConfig {
            server,
            range,
            joint: true,
            ..
        } = record.event
        {
            self.give((server, range), record.decided);
        }
        let node = record.node.map(|node| u64::from(node.get()));
        self.checker.push(Traced::new(node, &record.event));
        match &record.event {
            TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                let Some(leader) = node.map(|node| (node, *range)) else {
                    return;
                };
                // The same request again leaves the change as it is (D-029).
                let last = self.changing.insert(leader, voters.clone());
                if last.as_ref() != Some(voters) {
                    self.waiting
                        .retain(|one| (u64::from(one.to.get()), one.answer.group) != leader);
                }
            }
            // The joint entry is what the check asks about, and a leader that traces a term
            // leads no more.
            TraceEvent::RaftConfig { server, range, .. }
            | TraceEvent::RaftTerm { server, range, .. } => {
                self.changing.remove(&(*server, *range));
                if self.changing.is_empty() {
                    self.sent.clear();
                    self.waiting.clear();
                }
            }
            // D-245: the leader's next change is another one, though it may ask for the same voters.
            TraceEvent::RaftChangeGivenUp { range, .. } => {
                if let Some(voters) = node.and_then(|node| self.changing.get_mut(&(node, *range))) {
                    voters.clear();
                }
            }
            TraceEvent::MessageSent { id, payload, .. } if !self.changing.is_empty() => {
                let sent = Sent::read(payload);
                if !sent.answers.is_empty() {
                    self.sent.insert(*id, sent);
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let (Some(to), Some(sent)) = (record.node, self.sent.get(id))
                    && sent.named.is_none_or(|named| named == u64::from(to.get()))
                {
                    for answer in sent.answers.clone() {
                        self.arrived(to, answer, record.at);
                    }
                }
            }
            TraceEvent::RaftInboxDropped {
                server,
                range,
                kind: "append-entries-response",
            } => self
                .waiting
                .retain(|one| (u64::from(one.to.get()), one.answer.group) != (*server, *range)),
            TraceEvent::NodePaused { node } => {
                self.paused.insert(*node, record.at);
            }
            TraceEvent::NodeResumed { node } => {
                if let Some(since) = self.paused.remove(node) {
                    let still = |one: &&mut Waiting| one.to == *node && one.due > since;
                    for one in self.waiting.iter_mut().filter(still) {
                        one.due += record.at - one.at.max(since);
                    }
                }
            }
            TraceEvent::NodeCrashed { node } => {
                self.paused.remove(node);
                self.waiting.retain(|one| one.to != *node);
            }
            _ => {}
        }
    }

    /// An answer reaches the node `to`. One that says that its server has no store can come late,
    /// so it says nothing once a store of that server has answered behind it.
    fn arrived(&mut self, to: NodeId, answer: Answer, at: Instant) {
        if answer.incarnation != 0 {
            let none = Answer {
                incarnation: 0,
                ..answer
            };
            self.waiting
                .retain(|one| (one.to, one.answer) != (to, none));
        }
        let due = at + margin();
        self.waiting.push(Waiting {
            to,
            answer,
            at,
            due,
        });
    }

    /// Gives the checker the answers that `leader`, a node and its range, has taken in by `now`,
    /// when it decides on its joint entry. Those of the others go on waiting: an answer that
    /// says that there is no store is no word for good until then ([`Self::arrived`]).
    fn give(&mut self, leader: (u64, u64), now: Instant) {
        let paused = &self.paused;
        let had = |one: &mut Waiting| {
            (u64::from(one.to.get()), one.answer.group) == leader
                && one.due <= now
                && !paused.contains_key(&one.to)
        };
        for one in self.waiting.extract_if(.., had) {
            self.checker.delivered(u64::from(one.to.get()), one.answer);
        }
    }
}

/// `checker` over the whole run `records`, as [`super::judged`] was.
pub fn judged(checker: Checker, records: &[TraceRecord]) -> Checker {
    let mut judge = Plain::new(checker);
    for record in records {
        judge.push(record);
    }
    judge.checker
}

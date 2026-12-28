//! The answers that a run delivered to its leaders, for check 13 of SHARD.md §8 (D-237).
//!
//! A leader names a new voter on the word of the store that answered it. If that store is gone,
//! the leader learns so from an answer of the next one. Check 13 does not take the leader's word
//! for what it has heard: it is given the answers that reached the leader's node, by the
//! simulator's own record of each delivery ([`Checker::delivered`]).
//!
//! **The margin.** A delivered message waits in the node's queues before a core steps on it. So
//! a correct leader can append a joint entry while an answer that would have stopped it is
//! already there. An answer counts only once it was delivered [`margin`] before the leader
//! decided on the joint entry. The time in which the leader's process stood still is not counted.
//!
//! **What is no answer.** A message that the leader's inbox refused never reached its core. The
//! record of that names a range and no sender, so every answer about the range that still waits
//! then is forgotten. A frame can name the server that it is for (D-230), and a node drops one
//! that names another. Whose answer it is, the frame says too, whatever address it came from. A
//! frame that `Sent::read` does not know holds no answer here, and so a node that writes
//! answers in another frame has to be read there first. The final answer of a
//! snapshot stream is left out too. It names the store as well, but it goes to the node's
//! `snapshot` task, which can be at work on another stream for as long as the disk takes.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MessageId, NodeId, Payload, TraceEvent};
use ananke_raft::invariants::{Answer, Checker, Traced};
use ananke_raft::message::Frame;
use ananke_raft::node::SINGLE_GROUP;

use crate::lean::kind_of;
use crate::raft::election_max;

/// How long before a joint entry an answer has to have been delivered to its leader's node for
/// check 13 to take it as heard: one maximum election timeout.
#[must_use]
pub fn margin() -> Duration {
    election_max()
}

/// The answers of one message.
struct Sent {
    /// The server that the frame names as the one it is for, if it names one.
    named: Option<u64>,
    /// Each by the server that the frame gives as its sender, as a node reads it.
    answers: Vec<Answer>,
}

impl Sent {
    /// `payload` as the server reads it that it reaches. The frame of a one-group server is
    /// tried first ([`crate::raft::messages_of`]).
    fn read(payload: &Payload) -> Self {
        let payload = match payload {
            Payload::Whole(bytes) => bytes,
            // D-264: the summary holds all that an answer says to this check.
            Payload::Lean(summary) => {
                let answers = summary.said().filter_map(|said| {
                    let heard = kind_of(&said) == "append-entries-response" && !said.stale;
                    heard.then_some(Answer {
                        group: said.range,
                        from: said.from,
                        term: said.term,
                        incarnation: said.store?,
                    })
                });
                return Self {
                    named: summary.named(),
                    answers: answers.collect(),
                };
            }
        };
        let of = |range, frame: &Frame| Answer::of(range, frame.from.0, &frame.message);
        if let Ok(frame) = Frame::decode(payload.clone()) {
            return Self {
                named: None,
                answers: of(SINGLE_GROUP, &frame).into_iter().collect(),
            };
        }
        let decoded = ananke_shard::decode(payload).unwrap_or_default();
        let messages = decoded.messages.iter();
        Self {
            named: decoded.to.map(|server| server.0),
            answers: messages
                .filter_map(|one| of(one.range.get(), &one.frame))
                .collect(),
        }
    }
}

/// An answer at a leader's node, which may not have stepped on it yet.
struct Waiting {
    to: NodeId,
    answer: Answer,
    /// When it was delivered.
    at: Instant,
    /// From when on the leader must have taken it in.
    due: Instant,
}

/// A checker that asks check 13, and what it needs to know of the messages of a run. It is fed
/// the run's records in their order, in one piece or in several.
pub struct Judge {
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

impl Judge {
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

    /// The checker over what it was fed so far.
    #[must_use]
    pub fn checker(&self) -> &Checker {
        &self.checker
    }

    /// Folds the run's next records.
    pub fn extend(&mut self, records: &[TraceRecord]) {
        for record in records {
            self.push(record);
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

/// `checker` over the whole run `records`, check 13 by the answers that the run delivered.
#[must_use]
pub fn judged(checker: Checker, records: &[TraceRecord]) -> Checker {
    let mut judge = Judge::new(checker);
    judge.extend(records);
    judge.checker
}

#[cfg(test)]
mod tests {
    //! One run for each line of the reader: leader 1 of term 2 takes server 4 on after a round to
    //! index 7. The store of 4 that took the target is gone, and an answer of 4's next store
    //! comes. The joint entry is decided at 1,000 ms.

    use ananke_raft::message::Message;
    use ananke_raft::types::ServerId;
    use bytes::Bytes;

    use super::*;
    use crate::lean::summed_up;
    use crate::raft::server_addr;

    const GROUP: u64 = SINGLE_GROUP;
    const DECIDED: u64 = 1_000;

    fn ms(at: u64) -> Instant {
        Instant::from_nanos(at * 1_000_000)
    }

    fn at(when: u64, node: u32, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: ms(when),
            decided: ms(when),
            node: Some(NodeId::new(node)),
            event,
        }
    }

    /// The answer of server 4's store at `incarnation`, in term 2.
    fn payload(incarnation: u64) -> Bytes {
        refusal(incarnation, 1)
    }

    /// The same with another `hint`. One of 0 says that the append was of an earlier term.
    fn refusal(incarnation: u64, hint: u64) -> Bytes {
        let message = Message::AppendEntriesResponse {
            term: 2,
            success: false,
            prev_index: 7,
            match_index: 0,
            hint,
            echo: 1,
            local: 1,
            incarnation,
            refused: false,
            reseeded: false,
        };
        let from = ServerId(4);
        Frame { from, message }.encode()
    }

    /// `payload` on its way from server 4 to server `to`, delivered there at `when`.
    fn delivered(when: u64, id: u64, to: u64, payload: Bytes) -> [TraceRecord; 2] {
        let (id, from, len) = (MessageId::new(id), server_addr(4), payload.len());
        let to_node = u32::try_from(to).expect("few servers");
        let to = server_addr(to);
        let sent = TraceEvent::MessageSent {
            id,
            from,
            to,
            payload: payload.into(),
        };
        let there = TraceEvent::MessageDelivered {
            id,
            from,
            to,
            len,
            dup: false,
        };
        [at(when - 1, 4, sent), at(when, to_node, there)]
    }

    /// Server 4 has a new store.
    fn created(incarnation: u64) -> TraceEvent {
        TraceEvent::RangeCreated {
            range: GROUP,
            cause: ananke_env::RangeCause::Snapshot,
            parent: None,
            start: Bytes::new(),
            end: Bytes::new(),
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: 3,
            floor_term: 1,
            incarnation,
        }
    }

    /// Whether check 13 names the joint entry of the run with `middle` in it. The entry is traced
    /// `sync` ms after it was decided.
    fn named(middle: Vec<TraceRecord>, sync: u64) -> bool {
        let range = GROUP;
        let mut records = vec![
            at(
                1,
                1,
                TraceEvent::RaftLeader {
                    server: 1,
                    range,
                    term: 2,
                    last_index: 6,
                },
            ),
            at(2, 4, created(6)),
            at(
                3,
                1,
                TraceEvent::RaftChangeAccepted {
                    range,
                    voters: vec![1, 2, 4],
                    applied: 0,
                    term: 2,
                },
            ),
            at(
                4,
                4,
                TraceEvent::RaftAppend {
                    server: 4,
                    range,
                    index: 7,
                    entry_term: 2,
                    hash: 7,
                },
            ),
            at(5, 4, created(7)),
        ];
        records.extend(middle);
        records.push(at(
            DECIDED,
            1,
            TraceEvent::RaftLearnerRound {
                range,
                learner: 4,
                from_index: 0,
                to_index: 7,
                ticks: 1,
                caught_up: true,
            },
        ));
        records.push(TraceRecord {
            at: ms(DECIDED + sync),
            ..at(
                DECIDED,
                1,
                TraceEvent::RaftConfig {
                    server: 1,
                    range,
                    index: 8,
                    old: vec![1, 2, 3],
                    new: vec![1, 2, 4],
                    joint: true,
                    learners: vec![],
                },
            )
        });
        let checker = Checker::for_membership(3, 10);
        let whole = judged(checker, &records).incoming_voters();
        // Fed record by record it says the same.
        let mut judge = Judge::new(Checker::for_membership(3, 10));
        for record in &records {
            judge.extend(std::slice::from_ref(record));
        }
        assert_eq!(judge.checker().incoming_voters(), whole);
        // And so it does over a lean trace, where it reads each answer in a summary (D-264).
        let of = |records: &[TraceRecord]| {
            let checker = judged(Checker::for_membership(3, 10), records);
            (checker.incoming_voters(), checker.incoming_judged())
        };
        assert_eq!(of(&summed_up(&records)), of(&records), "on a lean trace");
        assert!(
            whole
                .as_ref()
                .err()
                .is_none_or(|why| why.ends_with("7 was gone")),
            "{whole:?}"
        );
        whole.is_err()
    }

    /// An answer counts once it was there for the margin before the leader decided, and no
    /// earlier. How long the entry's sync took says nothing.
    #[test]
    fn an_answer_counts_from_the_margin_on() {
        let margin = u64::try_from(margin().as_millis()).expect("short");
        let last = DECIDED - margin;
        assert!(named(delivered(last, 1, 1, payload(7)).into(), 0));
        assert!(!named(delivered(last + 1, 1, 1, payload(7)).into(), 50));
        assert!(!named(vec![], 0), "no answer came");
        assert!(
            !named(delivered(last, 1, 2, payload(7)).into(), 0),
            "it went to server 2"
        );
        assert!(
            !named(delivered(last, 1, 1, payload(6)).into(), 0),
            "the lost store's own"
        );
    }

    /// The time in which the leader's process stood still is not counted, whether the answer was
    /// there before or came in it.
    #[test]
    fn the_time_in_which_the_leader_stood_still_is_not_counted() {
        let node = NodeId::new(1);
        let margin = u64::try_from(margin().as_millis()).expect("short");
        let still = |came: u64, from: u64, until: u64| {
            let mut middle = delivered(came, 1, 1, payload(7)).to_vec();
            middle.push(at(from, 1, TraceEvent::NodePaused { node }));
            middle.push(at(until, 1, TraceEvent::NodeResumed { node }));
            middle.sort_by_key(|record| record.at);
            named(middle, 0)
        };
        let last = DECIDED - margin;
        assert!(
            still(last - 100, 500, 600),
            "the pause was over when it came or it had the time"
        );
        assert!(
            !still(last - 50, last - 20, last + 80),
            "it waited through 100 ms of pause"
        );
        assert!(
            !still(last - 10, last - 20, last + 1),
            "it came in the pause"
        );
        assert!(
            still(last - 10, last - 20, last),
            "and had the margin after it"
        );
    }

    /// An answer that the leader's inbox refused was never taken in. Nor is a frame that nobody
    /// here can read an answer.
    #[test]
    fn a_refused_answer_and_an_unknown_frame_are_no_answers() {
        let refused = |range| TraceEvent::RaftInboxDropped {
            server: 1,
            range,
            kind: "append-entries-response",
        };
        let mut middle = delivered(500, 1, 1, payload(7)).to_vec();
        middle.push(at(500, 1, refused(GROUP + 1)));
        assert!(named(middle.clone(), 0), "another range's");
        middle.push(at(500, 1, refused(GROUP)));
        assert!(!named(middle, 0));
        let mut later = payload(7).to_vec();
        later[0] = 0xee;
        assert!(!named(delivered(500, 1, 1, later.into()).into(), 0));
    }

    /// An answer to an append of an earlier term names a store too, and its leader takes nothing
    /// from it.
    // D-215
    #[test]
    fn an_answer_to_an_append_of_an_earlier_term_says_nothing() {
        assert!(named(delivered(500, 1, 1, refusal(7, 1)).into(), 0));
        assert!(!named(delivered(500, 1, 1, refusal(7, 0)).into(), 0));
    }

    /// A node drops a frame that names another server, so its answers count for nobody there.
    // D-230
    #[test]
    fn a_frame_for_another_server_brings_no_answer() {
        let naming = |server: u64| {
            let answer = payload(7);
            let mut frame = vec![ananke_shard::frame::VERSION_FOR_ONE];
            frame.extend(server.to_le_bytes());
            frame.extend(1_u32.to_le_bytes());
            frame.extend(GROUP.to_le_bytes());
            frame.extend(u32::try_from(answer.len()).expect("short").to_le_bytes());
            frame.extend(&answer);
            Bytes::from(frame)
        };
        assert!(named(delivered(500, 1, 1, naming(1)).into(), 0));
        assert!(!named(delivered(500, 1, 1, naming(2)).into(), 0));
    }

    /// A node's frame holds messages of several ranges, and an answer counts wherever it stands in
    /// it.
    // D-237
    #[test]
    fn an_answer_counts_wherever_it_stands_in_its_frame() {
        let frame = |ranges: &[u64]| {
            let answer = payload(7);
            let mut frame = vec![ananke_shard::frame::VERSION_FOR_ONE];
            frame.extend(1_u64.to_le_bytes());
            frame.extend(u32::try_from(ranges.len()).expect("few").to_le_bytes());
            for range in ranges {
                frame.extend(range.to_le_bytes());
                frame.extend(u32::try_from(answer.len()).expect("short").to_le_bytes());
                frame.extend(&answer);
            }
            Bytes::from(frame)
        };
        for (ranges, counts) in [
            (vec![GROUP], true),
            (vec![GROUP - 1], false),
            (vec![GROUP - 1, GROUP], true),
        ] {
            let run = delivered(500, 1, 1, frame(&ranges)).into();
            assert_eq!(named(run, 0), counts, "{ranges:?}");
        }
    }

    /// An answer is of the server that its frame gives, from whatever address it was sent.
    #[test]
    fn an_answer_is_its_frames_senders_and_not_its_addresss() {
        let mut relayed = delivered(500, 1, 1, payload(7)).to_vec();
        let TraceEvent::MessageSent { from, .. } = &mut relayed[0].event else {
            unreachable!("it is sent first")
        };
        *from = "10.9.9.9:1".parse().expect("an address");
        assert!(named(relayed, 0));
    }

    /// An answer that came before the leader accepted the change says nothing of it, though
    /// another change was under way.
    #[test]
    fn an_answer_from_before_the_change_says_nothing() {
        let story = |came: u64| {
            let change = TraceEvent::RaftChangeAccepted {
                range: GROUP,
                voters: vec![1, 4],
                applied: 0,
                term: 2,
            };
            let taken = TraceEvent::RaftAppend {
                server: 4,
                range: GROUP,
                index: 7,
                entry_term: 2,
                hash: 7,
            };
            let mut middle = delivered(came, 1, 1, payload(0)).to_vec();
            middle.extend([
                at(510, 1, change),
                at(511, 4, created(8)),
                at(512, 4, taken),
                at(513, 4, created(9)),
            ]);
            middle.sort_by_key(|record| record.at);
            named(middle, 0)
        };
        assert!(story(520));
        assert!(!story(500));
    }

    /// The same change again, once the leader has given it up, is another change: an answer that
    /// came in the first one says nothing of it. One that was on its way then does, for the leader
    /// takes it in like any other.
    // D-245
    #[test]
    fn an_answer_from_before_a_change_was_given_up_says_nothing_of_the_next() {
        // The answer goes at `sent` and comes at `came`. A node that leads a range in a term
        // accepts the change to these voters at 400 ms and gives it up at 505 ms, and at 510 ms
        // leader 1 accepts the change that it began with.
        let story = |sent: u64, came: u64, gives_up: Option<(u32, u64, u64)>| {
            let accepted = |range, term| TraceEvent::RaftChangeAccepted {
                range,
                voters: vec![1, 2, 4],
                applied: 0,
                term,
            };
            let given_up = |range, term| TraceEvent::RaftChangeGivenUp {
                range,
                voters: vec![1, 2, 4],
                silent: 4,
                term,
            };
            let taken = TraceEvent::RaftAppend {
                server: 4,
                range: GROUP,
                index: 7,
                entry_term: 2,
                hash: 7,
            };
            let mut middle = delivered(came, 1, 1, payload(0)).to_vec();
            (middle[0].at, middle[0].decided) = (ms(sent), ms(sent));
            if let Some((node, range, term)) = gives_up {
                middle.push(at(400, node, accepted(range, term)));
                middle.push(at(505, node, given_up(range, term)));
            }
            middle.extend([
                at(510, 1, accepted(GROUP, 2)),
                at(511, 4, created(8)),
                at(512, 4, taken),
                at(513, 4, created(9)),
            ]);
            middle.sort_by_key(|record| record.at);
            named(middle, 0)
        };
        let gives_up = Some((1, GROUP, 2));
        assert!(!story(499, 500, gives_up), "it came in the first change");
        assert!(story(519, 520, gives_up), "it is of the second one");
        assert!(story(504, 520, gives_up), "it was on its way as one ended");
        assert!(story(507, 520, gives_up), "it went between the two");
        assert!(story(499, 500, None), "it is one change, asked for twice");
        // What the leader of an earlier term gives up, or this node in another range, does not
        // end this change.
        assert!(story(499, 500, Some((2, GROUP, 1))));
        assert!(story(499, 500, Some((1, GROUP + 1, 2))));
    }

    /// The joint entry of another range takes no answer of this one out of the wait. That there is
    /// no store is still taken back by the answer of a store, however soon the leader decides
    /// behind it.
    #[test]
    fn another_ranges_joint_entry_hands_out_no_answer_of_this_one() {
        let mut middle = delivered(500, 1, 1, payload(0)).to_vec();
        let other = TraceEvent::RaftConfig {
            server: 1,
            range: GROUP + 1,
            index: 8,
            old: vec![1, 2, 3],
            new: vec![1, 2, 3],
            joint: true,
            learners: vec![],
        };
        middle.push(at(980, 1, other));
        assert!(named(middle.clone(), 0));
        middle.extend(delivered(990, 2, 1, payload(6)));
        assert!(!named(middle, 0));
    }

    /// An answer that 4 has no store takes the lost one's word away, unless a store of 4 has
    /// answered behind it.
    #[test]
    fn an_answer_without_a_store_says_nothing_once_a_store_answered_behind_it() {
        let none = delivered(500, 1, 1, payload(0)).to_vec();
        assert!(named(none.clone(), 0));
        let mut both = none;
        both.extend(delivered(990, 2, 1, payload(6)));
        assert!(!named(both, 0));
    }
}

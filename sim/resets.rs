//! Why a leader forgot what it knew of a follower (`RaftProgressReset`).
//!
//! An answer carries the number of the store behind it, and a leader that hears another number
//! than the last one forgets the follower's progress (D-042). Where no store is refused, a
//! replica keeps its number for life. Then one thing alone changes what a leader hears: the
//! node had a placeholder of the range first, which has no store and answers 0, and made its
//! replica later, which answers with the number that its making drew (Q26). That is one reset
//! by each leader of the range (D-111).
//!
//! The network keeps no order, though. An answer that the placeholder gave just before can
//! arrive behind the replica's first one. The leader then goes back to 0, and at the replica's
//! next answer to the number that it had. Both resets are the placeholder's too (D-254).
//!
//! [`Resets::of`] tells all of these from the others. It reads the answers themselves, so a
//! replica that answers 0, or a number that its making did not draw, explains nothing. It is
//! for runs in which no replica leaves its node: one that comes back has a new number.
//!
//! On paper it can blame a correct leader in one order. The answer that an install is done goes
//! through the leader's `snapshot` task, which can be busy, and an answer to an append does not.
//! So the first can come to the core behind the second, with a late answer of the placeholder
//! between them. In a thousand seeds no reset waited for the answer of an install.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{MessageId, TraceEvent};
use ananke_raft::message::{Message, SnapshotStatus};

use crate::raft::server_of;

/// How often the leaders of a run forgot what they knew of a follower.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Resets {
    /// The resets that a placeholder explains.
    pub explained: usize,
    /// How many of these went back to 0 while the replica stood already: a late answer of the
    /// placeholder.
    pub late: usize,
    /// The resets that no placeholder explains.
    pub unexplained: usize,
}

/// The number of the store that an answer carries.
#[derive(Clone, Copy)]
struct Number {
    number: u64,
    /// It was the number of what the follower's node had of the range when it answered: 0 for no
    /// replica, and else the one that the replica's making drew.
    right: bool,
}

/// What one leader hears of one follower of a range during its office.
#[derive(Default)]
struct Heard {
    /// The numbers of the answers, in the order in which they arrived.
    numbers: Vec<Number>,
    /// Which of them the last reset was for.
    read: usize,
    /// The number before the last reset, if that one went to 0.
    before: Option<u64>,
}

impl Heard {
    /// The number that the leader had when it reset to `number`, if every answer since its last
    /// reset carried the right one. None if it heard no change to `number` at all.
    fn turn(&mut self, number: u64) -> Option<u64> {
        let right = self
            .numbers
            .get(self.read..)?
            .iter()
            .all(|heard| heard.right);
        let turns = |at: &usize| {
            self.numbers[*at].number == number && self.numbers[*at - 1].number != number
        };
        let at = (self.read + 1..self.numbers.len()).find(turns)?;
        self.read = at;
        right.then(|| self.numbers[at - 1].number)
    }
}

/// A leader, a range and one of its followers: whose answers to whom.
type Between = (u64, u64, u64);

/// What a run has shown of its nodes so far.
#[derive(Default)]
struct Nodes {
    /// (range, node): how many placeholders of the range the node has made.
    placeholders: BTreeMap<(u64, u64), usize>,
    /// (range, node): the number of the replica there. None where a crash kept its making out of
    /// the trace and the node's next start named it. Its first answer gives the number then.
    replicas: BTreeMap<(u64, u64), Option<u64>>,
}

impl Nodes {
    fn see(&mut self, node: u64, event: &TraceEvent) {
        match event {
            TraceEvent::RangeReplicaCreated { range } => {
                *self.placeholders.entry((*range, node)).or_default() += 1;
            }
            TraceEvent::RangeCreated {
                range, incarnation, ..
            } => {
                self.replicas.insert((*range, node), Some(*incarnation));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.replicas.remove(&(*range, node));
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                self.replicas
                    .retain(|(range, of), _| *of != node || ranges.contains(range));
                for range in ranges {
                    self.replicas.entry((*range, node)).or_default();
                }
            }
            _ => {}
        }
    }

    /// `number` as `node` answers it for `range` now.
    fn answers(&mut self, range: u64, node: u64, number: u64) -> Number {
        let right = match self.replicas.get_mut(&(range, node)) {
            None => number == 0,
            Some(drawn) => number != 0 && *drawn.get_or_insert(number) == number,
        };
        Number { number, right }
    }
}

impl Resets {
    /// The resets in `records`.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut resets = Self::default();
        let reset =
            |record: &TraceRecord| matches!(record.event, TraceEvent::RaftProgressReset { .. });
        if !records.iter().any(reset) {
            // Reading every answer is what this costs.
            return resets;
        }
        let mut nodes = Nodes::default();
        // The answers of each message, with the number in each.
        let mut sent: BTreeMap<MessageId, Vec<(Between, Number)>> = BTreeMap::new();
        let mut heard: BTreeMap<Between, Heard> = BTreeMap::new();
        // (leader, range, follower, placeholder): the leader has had its reset for that one.
        let mut used: BTreeSet<(u64, u64, u64, usize)> = BTreeSet::new();
        for record in records {
            if let Some(node) = record.node {
                nodes.see(u64::from(node.get()), &record.event);
            }
            match &record.event {
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if payload.summary().is_some() => {
                    // D-264: a summary has the number of each message that names one.
                    let summary = payload.summary().expect("a lean trace");
                    let Some(leader) = summary.named().or_else(|| server_of(*to)) else {
                        continue;
                    };
                    for said in summary.said() {
                        let Some(number) = said.store else { continue };
                        let number = nodes.answers(said.range, said.from, number);
                        let answers = sent.entry(*id).or_default();
                        answers.push(((leader, said.range, said.from), number));
                    }
                }
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if !ananke_shard::is_ranged(payload.bytes()) => {
                    let Ok(decoded) = ananke_shard::decode(payload.bytes()) else {
                        continue;
                    };
                    let to = decoded.to.map(|server| server.0).or_else(|| server_of(*to));
                    let Some(leader) = to else {
                        continue;
                    };
                    for tagged in &decoded.messages {
                        let (Message::AppendEntriesResponse { incarnation, .. }
                        | Message::InstallSnapshotResponse {
                            incarnation,
                            status: SnapshotStatus::Installed,
                            ..
                        }) = &tagged.frame.message
                        else {
                            continue;
                        };
                        let (range, follower) = (tagged.range.get(), tagged.frame.from.0);
                        let number = nodes.answers(range, follower, *incarnation);
                        let answers = sent.entry(*id).or_default();
                        answers.push(((leader, range, follower), number));
                    }
                }
                TraceEvent::MessageDelivered { id, .. } => {
                    for (of, number) in sent.get(id).into_iter().flatten() {
                        heard.entry(*of).or_default().numbers.push(*number);
                    }
                }
                TraceEvent::RaftLeader { server, range, .. } => {
                    // A new leader has heard nobody yet.
                    heard.retain(|(leader, of, _), _| (leader, of) != (server, range));
                }
                TraceEvent::RaftProgressReset {
                    server,
                    range,
                    follower,
                    incarnation,
                } => {
                    let (of, at) = ((*server, *range, *follower), (*range, *follower));
                    let placeholder = nodes.placeholders.get(&at).copied();
                    let first = placeholder
                        .is_some_and(|made| used.insert((*server, *range, *follower, made)));
                    let heard = heard.entry(of).or_default();
                    let had = heard.before.take();
                    let explained = match heard.turn(*incarnation) {
                        None => false,
                        Some(before) if *incarnation == 0 => {
                            heard.before = Some(before);
                            true
                        }
                        Some(before) => (first && before == 0) || had == Some(*incarnation),
                    };
                    if !explained {
                        resets.unexplained += 1;
                        continue;
                    }
                    resets.explained += 1;
                    if *incarnation == 0 && nodes.replicas.contains_key(&at) {
                        resets.late += 1;
                    }
                }
                _ => {}
            }
        }
        resets
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::{Instant, NodeId, RangeCause};
    use ananke_raft::ServerId;
    use ananke_raft::message::Frame;
    use ananke_shard::RangeId;
    use ananke_shard::frame::Builder;
    use bytes::Bytes;

    use super::*;
    use crate::lean::summed_up;
    use crate::raft::server_addr;

    /// The range, its leader and the follower of these runs.
    const RANGE: u64 = 46;
    const LEADER: u64 = 1;
    const FOLLOWER: u64 = 2;
    /// The number that the follower's replica drew, and one that nothing drew.
    const DRAWN: u64 = 77;
    const OTHER: u64 = 78;

    /// A run written by hand.
    #[derive(Default)]
    struct Run {
        records: Vec<TraceRecord>,
        /// How many answers it has.
        answers: u64,
    }

    impl Run {
        /// The leader has its office, and the follower's node has a placeholder.
        fn begun() -> Self {
            let mut run = Self::default();
            run.leads(5);
            run.then(FOLLOWER, TraceEvent::RangeReplicaCreated { range: RANGE });
            run
        }

        fn then(&mut self, node: u64, event: TraceEvent) {
            let at = Instant::from_nanos(u64::try_from(self.records.len()).expect("few"));
            let node = u32::try_from(node).ok().map(NodeId::new);
            self.records.push(TraceRecord {
                at,
                decided: at,
                node,
                event,
            });
        }

        fn leads(&mut self, term: u64) {
            let (server, range) = (LEADER, RANGE);
            self.then(
                LEADER,
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    last_index: 9,
                },
            );
        }

        /// The follower's node makes its replica, which draws `number`.
        fn makes(&mut self, number: u64) {
            let made = TraceEvent::RangeCreated {
                range: RANGE,
                cause: RangeCause::Split,
                parent: Some(2),
                start: Bytes::from_static(b"k"),
                end: Bytes::from_static(b"z"),
                generation: 3,
                voters: vec![1, 2, 3],
                floor_index: 0,
                floor_term: 0,
                incarnation: number,
            };
            self.then(FOLLOWER, made);
        }

        /// The follower answers with `number`. The answer has yet to arrive.
        fn answers(&mut self, number: u64) -> MessageId {
            let message = Message::AppendEntriesResponse {
                term: 5,
                success: false,
                prev_index: 9,
                match_index: 0,
                hint: 1,
                echo: 0,
                local: 0,
                incarnation: number,
                refused: number == 0,
                reseeded: false,
            };
            let from = ServerId(FOLLOWER);
            let mut batch = Builder::new(1024);
            batch.push(RangeId(RANGE), &Frame { from, message }.encode());
            self.answers += 1;
            let id = MessageId::new(self.answers);
            let sent = TraceEvent::MessageSent {
                id,
                from: server_addr(FOLLOWER),
                to: server_addr(LEADER),
                payload: batch.finish().into(),
            };
            self.then(FOLLOWER, sent);
            id
        }

        /// The answer arrives.
        fn hears(&mut self, id: MessageId) {
            let heard = TraceEvent::MessageDelivered {
                id,
                from: server_addr(FOLLOWER),
                to: server_addr(LEADER),
                len: 64,
                dup: false,
            };
            self.then(LEADER, heard);
        }

        /// The leader forgets the follower's progress, for it heard `number`.
        fn resets(&mut self, number: u64) {
            let reset = TraceEvent::RaftProgressReset {
                server: LEADER,
                range: RANGE,
                follower: FOLLOWER,
                incarnation: number,
            };
            self.then(LEADER, reset);
        }

        /// The follower answers with `number`, the leader hears it and resets.
        fn turns_to(&mut self, number: u64) {
            let id = self.answers(number);
            self.hears(id);
            self.resets(number);
        }

        /// What the rule says of the run, which it says of a lean trace of it too (D-264).
        fn found(&self) -> (usize, usize, usize) {
            let found = Resets::of(&self.records);
            let lean = Resets::of(&summed_up(&self.records));
            assert_eq!(lean, found, "on a lean trace");
            let Resets {
                explained,
                late,
                unexplained,
            } = found;
            (explained, late, unexplained)
        }
    }

    /// The follower's node starts again and names the replicas that it holds.
    fn restated(ranges: Vec<u64>) -> TraceEvent {
        TraceEvent::RangesRestated {
            ranges,
            run: 8,
            departed: Vec::new(),
        }
    }

    /// The run of seed 901: the placeholder answers twice, and the second answer arrives behind
    /// the replica's first.
    fn a_late_answer() -> Run {
        let mut run = Run::begun();
        let (first, late) = (run.answers(0), run.answers(0));
        run.hears(first);
        run.makes(DRAWN);
        run.turns_to(DRAWN);
        run.hears(late);
        run.resets(0);
        run
    }

    #[test]
    fn a_placeholder_explains_the_first_reset_and_its_late_answers() {
        let mut run = a_late_answer();
        assert_eq!(run.found(), (2, 1, 0), "the placeholder's late answer");
        run.turns_to(DRAWN);
        assert_eq!(run.found(), (3, 1, 0), "back to the replica's number");
        // The same store answers another number: nothing explains that.
        run.turns_to(OTHER);
        assert_eq!(run.found(), (3, 1, 1));
    }

    #[test]
    fn a_leader_that_heard_the_replica_first_goes_back_to_it() {
        let mut run = Run::begun();
        let late = run.answers(0);
        run.makes(DRAWN);
        let first = run.answers(DRAWN);
        // The first answer only tells the number.
        run.hears(first);
        run.hears(late);
        run.resets(0);
        run.turns_to(DRAWN);
        assert_eq!(run.found(), (2, 1, 0));
    }

    #[test]
    fn a_number_that_is_not_the_replicas_explains_nothing() {
        // After a late answer the leader goes back to the number that it had, and to no other.
        let mut run = a_late_answer();
        run.turns_to(OTHER);
        assert_eq!(run.found(), (2, 1, 1));
        // And the first reset is for the number that the replica's making drew.
        let mut run = Run::begun();
        let first = run.answers(0);
        run.hears(first);
        run.makes(DRAWN);
        run.turns_to(OTHER);
        assert_eq!(run.found(), (0, 0, 1));
    }

    #[test]
    fn a_replica_that_is_made_twice_explains_nothing() {
        // The node had a placeholder, but this leader never heard its 0.
        let mut run = Run::begun();
        run.makes(DRAWN);
        let first = run.answers(DRAWN);
        run.hears(first);
        run.makes(OTHER);
        run.turns_to(OTHER);
        assert_eq!(run.found(), (0, 0, 1));
    }

    #[test]
    fn a_replica_that_answers_0_explains_nothing() {
        let mut run = Run::begun();
        let first = run.answers(0);
        run.hears(first);
        run.makes(DRAWN);
        run.turns_to(DRAWN);
        run.turns_to(0);
        assert_eq!(
            run.found(),
            (1, 0, 1),
            "the replica stood when it answered 0"
        );
        run.turns_to(DRAWN);
        assert_eq!(
            run.found(),
            (1, 0, 2),
            "and so the way back is not explained"
        );
    }

    #[test]
    fn a_reset_without_a_change_of_number_is_not_explained() {
        let mut run = Run::begun();
        let first = run.answers(0);
        run.hears(first);
        run.makes(DRAWN);
        run.turns_to(DRAWN);
        run.turns_to(DRAWN);
        assert_eq!(
            run.found(),
            (1, 0, 1),
            "the leader heard the same number again"
        );
        let mut run = a_late_answer();
        run.resets(0);
        assert_eq!(run.found(), (2, 1, 1), "nothing arrived at all");
    }

    /// The node loses its store, makes a placeholder again and takes a snapshot. The new replica
    /// has a new number, which is the re-seed's doing (D-077) and no placeholder's.
    #[test]
    fn a_store_that_was_built_anew_is_not_explained() {
        let mut run = Run::begun();
        let first = run.answers(0);
        run.hears(first);
        run.makes(DRAWN);
        run.turns_to(DRAWN);
        run.then(FOLLOWER, restated(Vec::new()));
        run.then(FOLLOWER, TraceEvent::RangeReplicaCreated { range: RANGE });
        run.turns_to(0);
        assert_eq!(run.found(), (2, 0, 0), "the new placeholder's first word");
        run.makes(OTHER);
        run.turns_to(OTHER);
        assert_eq!(run.found(), (2, 0, 1));
    }

    #[test]
    fn a_new_office_hears_its_followers_anew() {
        let mut run = a_late_answer();
        run.leads(6);
        // The new leader knows no number yet, so the first answer is no change.
        run.turns_to(DRAWN);
        assert_eq!(run.found(), (2, 1, 1));
    }

    #[test]
    fn a_replica_whose_making_a_crash_cut_from_the_trace_has_the_number_that_it_answers_first() {
        let mut run = Run::begun();
        let first = run.answers(0);
        run.hears(first);
        run.then(FOLLOWER, restated(vec![RANGE]));
        run.turns_to(DRAWN);
        assert_eq!(run.found(), (1, 0, 0));
        run.turns_to(OTHER);
        assert_eq!(run.found(), (1, 0, 1));
        // A start that names the replica no more: the node has none, and 0 is right again.
        let mut run = a_late_answer();
        run.turns_to(DRAWN);
        run.then(FOLLOWER, restated(Vec::new()));
        run.turns_to(0);
        assert_eq!(run.found(), (4, 1, 0));
    }
}

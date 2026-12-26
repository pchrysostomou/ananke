//! **How long a leader waits for a new server that says nothing** (RAFT.md §1; SHARD.md §7). A
//! leader gives a change of voters up once a server that it adds has been silent for ten maximum
//! election timeouts. This reads off the records of any run whether each leader did. A change that
//! was accepted has an end before [`longest`] has gone by without a word of such a server. The end
//! is its joint entry, the end of the leader's office, or that the leader gives it up.
//!
//! A word is an answer to an append or to a chunk of a snapshot, at the time at which it was
//! delivered to the leader's node. A leader that has no room for one gives up sooner than this
//! asks. The time in which the leader's process stood still is not counted.
//!
//! What this does not see: a leader that gives up too soon. A process that stood still steps the
//! ticks that it owes at once, so the least time is read where nothing stands still
//! (`sim/tests/silent.rs`), and here the shortest is only counted ([`Waited::shortest`]).
// D-NNN

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MessageId, NodeId, TraceEvent};
use ananke_raft::message::{Frame, Message};
use ananke_raft::node::SINGLE_GROUP;
use bytes::Bytes;

use crate::collection::silence;

/// The longest that a change may wait without a word of a server that it adds: the time that the
/// leader counts, and a quarter of it for a slow clock, a slow disk and the queues of its node.
#[must_use]
pub fn longest() -> Duration {
    silence() + silence() / 4
}

/// What the changes of a run came to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Waited {
    /// The changes that a leader accepted and that add a server.
    pub accepted: usize,
    /// The changes of a leader whose voters in force no record says. They are not judged.
    pub unread: usize,
    /// How many of them the leader gave up.
    pub given_up: usize,
    /// The longest that a server that a change adds was silent while the change waited.
    pub longest: Duration,
    /// The shortest silence after which a change was given up.
    pub shortest: Option<Duration>,
}

/// When a leader last heard each server that its change adds, or else accepted the change.
type Heard = BTreeMap<u64, Instant>;

#[derive(Default)]
struct Reader {
    found: Waited,
    /// The voters in force, by server and range.
    voters: BTreeMap<(u64, u64), Vec<u64>>,
    /// The changes without an end, by leader and range.
    open: BTreeMap<(u64, u64), Heard>,
    /// The words that are under way, by range and sender.
    sent: BTreeMap<MessageId, BTreeSet<(u64, u64)>>,
    paused: BTreeMap<NodeId, Instant>,
}

/// The ranges that `payload` holds a word about, each with the server whose word it is.
fn words(payload: &Bytes) -> BTreeSet<(u64, u64)> {
    let word = |range: u64, frame: &Frame| {
        let answers = matches!(
            frame.message,
            Message::AppendEntriesResponse { .. } | Message::InstallSnapshotResponse { .. }
        );
        answers.then_some((range, frame.from.0))
    };
    if let Ok(frame) = Frame::decode(payload.clone()) {
        return word(SINGLE_GROUP, &frame).into_iter().collect();
    }
    let decoded = ananke_shard::decode(payload).unwrap_or_default();
    let messages = decoded.messages.iter();
    messages
        .filter_map(|one| word(one.range.get(), &one.frame))
        .collect()
}

impl Reader {
    /// `server` was silent until `now`, while the change of `leader` waited.
    fn silent(
        &mut self,
        leader: (u64, u64),
        server: u64,
        since: Instant,
        now: Instant,
    ) -> Result<Duration, String> {
        let silent = now.checked_duration_since(since).unwrap_or_default();
        self.found.longest = self.found.longest.max(silent);
        if silent <= longest() {
            return Ok(silent);
        }
        Err(format!(
            "server {} still held a change of range {} {silent:?} after the last word of server \
             {server}, which the change adds: a leader gives it up after {:?} (RAFT.md §1)",
            leader.0,
            leader.1,
            silence()
        ))
    }

    /// The change of `leader` has its end, and says for how long a server had been silent then.
    fn end(&mut self, leader: (u64, u64), now: Instant) -> Result<Option<Duration>, String> {
        let mut most = None;
        for (server, since) in self.open.remove(&leader).unwrap_or_default() {
            most = most.max(Some(self.silent(leader, server, since, now)?));
        }
        if self.open.is_empty() {
            self.sent.clear();
        }
        Ok(most)
    }

    fn push(&mut self, record: &TraceRecord) -> Result<(), String> {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                let Some(leader) = node.map(|node| (node, *range)) else {
                    return Ok(());
                };
                let Some(force) = self.voters.get(&leader) else {
                    self.found.unread += 1;
                    return Ok(());
                };
                let new = voters.iter().filter(|voter| !force.contains(voter));
                let heard: Heard = new.map(|voter| (*voter, record.decided)).collect();
                // The same request again leaves the change as it is (D-029).
                if !heard.is_empty() && !self.open.contains_key(&leader) {
                    self.found.accepted += 1;
                    self.open.insert(leader, heard);
                }
            }
            TraceEvent::RaftChangeGivenUp { range, .. } => {
                let end = node.map(|node| self.end((node, *range), record.decided));
                if let Some(silent) = end.transpose()?.flatten() {
                    self.found.given_up += 1;
                    let least = self
                        .found
                        .shortest
                        .map_or(silent, |least| least.min(silent));
                    self.found.shortest = Some(least);
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                joint,
                old,
                ..
            } => {
                self.end((*server, *range), record.decided)?;
                if !joint {
                    self.voters.insert((*server, *range), old.clone());
                }
            }
            // A role taken or left ends the office, and the change with it.
            TraceEvent::RaftTerm { server, range, .. } => {
                self.end((*server, *range), record.decided)?;
            }
            TraceEvent::MessageSent { id, payload, .. } if !self.open.is_empty() => {
                self.sent.insert(*id, words(payload));
            }
            TraceEvent::MessageDelivered { id, .. } => {
                for (range, from) in self.sent.remove(id).unwrap_or_default() {
                    let leader = (node.unwrap_or_default(), range);
                    let heard = self.open.get_mut(&leader);
                    let last = heard.and_then(|heard| heard.get_mut(&from));
                    if let Some(since) = last.map(|last| std::mem::replace(last, record.at)) {
                        self.silent(leader, from, since, record.at)?;
                    }
                }
            }
            TraceEvent::NodePaused { node } => {
                self.paused.insert(*node, record.at);
            }
            TraceEvent::NodeResumed { node } => {
                if let Some(since) = self.paused.remove(node) {
                    let of = u64::from(node.get());
                    let its = self
                        .open
                        .iter_mut()
                        .filter(|((leader, _), _)| *leader == of);
                    for last in its.flat_map(|(_, heard)| heard.values_mut()) {
                        *last = *last + record.at.duration_since(since.max(*last));
                    }
                }
            }
            TraceEvent::NodeCrashed { node } => {
                self.paused.remove(node);
                let of = u64::from(node.get());
                let its: Vec<_> = self
                    .open
                    .keys()
                    .filter(|(on, _)| *on == of)
                    .copied()
                    .collect();
                for leader in its {
                    self.end(leader, record.at)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// How long the leaders of a run waited for the servers that their changes add.
///
/// # Errors
///
/// The first change that waited for longer than [`longest`] without a word of such a server.
pub fn waited(records: &[TraceRecord]) -> Result<Waited, String> {
    let mut reader = Reader::default();
    for record in records {
        reader.push(record)?;
    }
    if let Some(last) = records.last() {
        let paused: Vec<u64> = reader
            .paused
            .keys()
            .map(|node| u64::from(node.get()))
            .collect();
        let open: Vec<_> = reader.open.keys().copied().collect();
        for leader in open.into_iter().filter(|(on, _)| !paused.contains(on)) {
            reader.end(leader, last.at)?;
        }
    }
    Ok(reader.found)
}

#[cfg(test)]
mod tests {
    //! Leader 1 accepts at 0 a change that adds server 4, and only server 4 says anything.

    use super::*;
    use crate::answers::tests::{at, delivered, ms, payload};

    /// The voters `old`, put in force on server 1 or, with `joint`, on their way out.
    fn config(when: u64, joint: bool) -> TraceRecord {
        let event = TraceEvent::RaftConfig {
            server: 1,
            range: SINGLE_GROUP,
            index: 1,
            old: vec![1, 2, 3],
            new: vec![],
            joint,
            learners: vec![],
        };
        at(when, 1, event)
    }

    /// What is read of the change with `then` after it, in a run of nine seconds.
    fn read(then: impl IntoIterator<Item = TraceRecord>) -> Result<Waited, String> {
        let accepted = TraceEvent::RaftChangeAccepted {
            range: SINGLE_GROUP,
            voters: vec![1, 2, 4],
            term: 2,
        };
        let end = at(
            9_000,
            2,
            TraceEvent::NodeCrashed {
                node: NodeId::new(2),
            },
        );
        let mut records = vec![config(0, false), at(0, 1, accepted)];
        records.extend(then);
        records.push(end);
        waited(&records)
    }

    fn given_up(when: u64) -> TraceRecord {
        let event = TraceEvent::RaftChangeGivenUp {
            range: SINGLE_GROUP,
            voters: vec![1, 2, 4],
            silent: 4,
            term: 2,
        };
        at(when, 1, event)
    }

    /// A change that nothing ends is named, and so is one that ends too late, by any end.
    #[test]
    fn a_change_that_outlasts_its_servers_silence_is_named() {
        for then in [None, Some(given_up(2_501)), Some(config(2_501, true))] {
            let said = read(then).expect_err("too long");
            assert!(said.contains("server 1 still held a change"), "{said}");
        }
        let word = delivered(2_000, 7, 1, payload(5));
        assert!(
            read(word).is_err(),
            "silent for seven seconds after its word"
        );
    }

    /// The time runs from the last word of the server, and the change's end ends it.
    #[test]
    fn a_word_keeps_a_change_and_an_end_ends_it() {
        let word = delivered(2_000, 7, 1, payload(5));
        let found = read(word.into_iter().chain([given_up(4_000)])).expect("in time");
        assert_eq!((found.accepted, found.given_up, found.unread), (1, 1, 0));
        assert_eq!(found.longest, ms(2_000).duration_since(ms(0)));
        assert_eq!(found.shortest, Some(found.longest));
        read([config(2_000, true)]).expect("its joint entry");
    }

    /// The time in which the leader's process stood still is not counted.
    #[test]
    fn a_leader_that_stood_still_waits_for_longer() {
        let node = NodeId::new(1);
        let still = |ends: u64| {
            [
                at(1_000, 1, TraceEvent::NodePaused { node }),
                at(3_000, 1, TraceEvent::NodeResumed { node }),
                given_up(ends),
            ]
        };
        assert!(read(still(4_500)).is_ok(), "2,500 ms of its own");
        assert!(read(still(4_501)).is_err());
    }
}

//! An operator who asks for one merge every 5 ms, each time under a new number, until the attempt begins (SHARD.md
//! §6). The left range's leader answers him only once it knows how the right range stands, and has to ask for that.
//!
//! [`while_cut_off`]: the right range's leader hears everybody and nobody hears it. It can confirm no read, so what it
//! is asked waits there until its office ends. If each request asked for itself, that server would come to hold more
//! reads than its bound and stop itself. All who wait share one question ([`questions_at_once`]).
//!
//! [`while_split`]: the right range has just been split. Until the new range has an entry of its own, it can still have to
//! be made again from the old one's log, so neither half may freeze. The server that led the old range stands for
//! election in the new one at once, and again at every heartbeat (Q21). Nobody hears it for as long as the first of
//! these takes, and a heartbeat comes every 200 ms here. So the new range has no leader for that long, and an operator
//! who were not refused would have the old one frozen in that time. Server 1 leads the meta range and the right one, so
//! a question finds their leader at once.
// ananke#420, D-262, D-NNN

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MessageId, RangeState, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{ServerConfig, merge_client};
use ananke_shard::system::META_RANGE;
use bytes::Bytes;

use super::coordinated::WAIT;
use super::{LEFT, Pair, RIGHT, Report};
use crate::ranges::{NODES, fixture};

/// How often the operator asks.
const EVERY: Duration = Duration::from_millis(5);
/// After this long without an answer a node sends its question again: the shortest election timeout.
const DEADLINE: Duration = Duration::from_millis(100);
/// The heartbeat's interval and the election timeout of the nodes in [`while_split`], in ticks.
const BEAT: u64 = 20;
const SLOW: (u64, u64) = (60, 120);
/// How long the split's leader is cut off there: longer than a message's longest way, so that nothing of its first
/// election arrives.
const LOST: Duration = Duration::from_millis(15);

/// What a run left.
pub struct Insisted {
    /// The run.
    pub run: Report,
    /// The attempt that began in the end.
    pub begun: u64,
    /// How often the operator asked.
    pub asked: usize,
    /// How many of his requests nobody has answered.
    pub unanswered: usize,
}

impl Pair {
    /// Asks until the attempt begins, heals the network and ends the run once the attempt is over.
    fn insists(mut self) -> Insisted {
        let from = self.cluster.sim.trace_len();
        let begun = self.asks_every(EVERY);
        self.cluster.sim.heal();
        self.freed(from, begun, 3);
        self.run_for(Duration::from_secs(1));
        let answers = self.requests.iter();
        Insisted {
            begun,
            asked: self.requests.len(),
            unanswered: answers
                .filter(|said| said.lock().unwrap().is_none())
                .count(),
            run: self.end(),
        }
    }
}

/// Node 3 leads the left range and node 2 the right one. Nobody hears node 2 from the operator's first request until
/// the attempt begins.
#[must_use]
pub fn while_cut_off(seed: u64) -> Insisted {
    let mut pair = Pair::placed(seed, RangeVariants::correct(), 3, |_| WAIT);
    let [one, two, three] = pair.three();
    pair.cluster.sim.block(two, one);
    pair.cluster.sim.block(two, three);
    pair.insists()
}

/// The most questions for operators' requests that one node had out at the same time: how the right range stands, and
/// at meta which nodes have it. A question is out from the first message with its number until it is answered, or
/// until the last message with it if that does not happen before the node would send it again. The name of a leader
/// is no answer.
#[must_use]
pub fn questions_at_once(records: &[TraceRecord]) -> usize {
    struct Out {
        first: usize,
        last: usize,
        sent: Instant,
        answered: bool,
    }
    let clients: Vec<u64> = (1..=NODES).map(|n| merge_client(ServerId(n))).collect();
    let mut asked: BTreeMap<(u64, u64), Out> = BTreeMap::new();
    let mut answers: BTreeMap<MessageId, (u64, u64)> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::MessageSent { id, payload, .. } => {
                if let Ok(RangedRequest { request, .. }) = RangedRequest::decode(payload.clone()) {
                    let question = matches!(
                        request.command,
                        Command::Lookup { .. } | Command::MergeStatus { begun: 0, .. }
                    );
                    if question && clients.contains(&request.client) {
                        let out = asked.entry((request.client, request.seq)).or_insert(Out {
                            first: at,
                            last: at,
                            sent: record.at,
                            answered: false,
                        });
                        if !out.answered {
                            (out.last, out.sent) = (at, record.at);
                        }
                    }
                } else if let Ok(answer) = RangedResponse::decode(payload.clone())
                    && matches!(answer.response.reply, Reply::Outcome(_))
                    && clients.contains(&answer.response.client)
                {
                    answers.insert(*id, (answer.response.client, answer.response.seq));
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(out) = answers.get(id).and_then(|name| asked.get_mut(name))
                    && !out.answered
                    && record.at.duration_since(out.sent) < DEADLINE
                {
                    (out.last, out.answered) = (at, true);
                }
            }
            _ => {}
        }
    }
    let at_once = |client: u64, at: usize| {
        let of_it = asked.iter().filter(|((of, _), _)| *of == client);
        of_it
            .filter(|(_, out)| (out.first..=out.last).contains(&at))
            .count()
    };
    asked
        .iter()
        .map(|((client, _), out)| at_once(*client, out.first))
        .max()
        .unwrap_or(0)
}

/// The right range is split at `k3`. Its leader is the first to apply that, and is cut off for [`LOST`]. Then the
/// operator asks.
#[must_use]
pub fn while_split(seed: u64) -> Insisted {
    let mut pair = Pair::of(seed, 0.0, 1..=NODES, |node| {
        let mut config = ServerConfig {
            merge_wait: Some(WAIT),
            ..fixture::config(node)
        };
        config.raft.heartbeat_ticks = BEAT;
        config.raft.election_ticks = SLOW;
        config
    });
    pair.clients_work();
    for (range, leader) in [(META_RANGE.get(), 1), (RIGHT, 1), (LEFT, 3)] {
        pair.give_the_lead(range, leader);
    }
    pair.run_for(Duration::from_millis(300));
    let from = pair.cluster.sim.trace_len();
    let key = Bytes::from_static(b"k3");
    let _ = pair.send(RIGHT, Command::Split { key, right: 0 });
    let first = pair.finely(from, "the split", |record| split(record).and(record.node));
    pair.cluster.isolate(first);
    pair.run_for(LOST);
    pair.cluster.sim.heal();
    pair.insists()
}

/// The new range that a split of [`RIGHT`] has made, and the index of that split.
fn split(record: &TraceRecord) -> Option<(u64, u64)> {
    match record.event {
        TraceEvent::RangeSplit {
            range: RIGHT,
            right,
            index,
            ..
        } => Some((right, index)),
        _ => None,
    }
}

/// How long after the split of [`while_split`] the new range had a commit of its own, and how long after it a node
/// first had one of the two ranges in an attempt. In that order, or the split was still open when the merge
/// froze its range.
#[must_use]
pub fn closed_and_taken(run: &Report) -> (Option<Duration>, Option<Duration>) {
    let made = run
        .records
        .iter()
        .find_map(|record| Some((split(record)?, record.at)));
    let Some(((new, index), made)) = made else {
        return (None, None);
    };
    let first = |of: &dyn Fn(&TraceEvent) -> bool| {
        let found = run.records.iter().find(|record| of(&record.event));
        found.map(|record| record.at.duration_since(made))
    };
    let closed = first(
        &|event| matches!(event, TraceEvent::RaftCommit { range, index: at, .. } if *range == new && *at > index),
    );
    let taken = first(
        &|event| matches!(event, TraceEvent::RangeDescriptor { range: LEFT | RIGHT, state, .. } if !matches!(state, RangeState::Live)),
    );
    (closed, taken)
}

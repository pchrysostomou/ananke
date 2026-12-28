//! An operator who asks for one merge every 5 ms, each time under a new number, until the attempt begins (SHARD.md
//! §6). The left range's leader answers him only once it knows how the right range stands, and has to ask for that.
//!
//! [`while_cut_off`]: the right range's leader hears everybody and nobody hears it. It can confirm no read, so what it
//! is asked waits there until its office ends. If each request asked for itself, that server would come to hold more
//! reads than its bound and stop itself. All who wait share one question ([`questions_at_once`]).
//!
//! [`while_split`]: the right range has just been split. Until the new range has an entry of its own, it can still have to
//! be made again from the old one's log, so neither half may freeze. The server that led the old range stands for
//! election in the new one at once, and again at every heartbeat (Q21). The network keeps what a server says there, as
//! it may keep any message, until the operator has had his first refusal for the open split. An operator who were
//! not refused has the old range frozen in that time. So that he is told before another server stands for election too,
//! server 1 leads the meta range and the right one, and a question finds their leader at once.
// ananke#420, D-262, D-271

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MessageId, NodeId, RangeState, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_raft::message::Message;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{ServerConfig, merge_client};
use ananke_shard::system::META_RANGE;
use bytes::Bytes;

use super::coordinated::{STUCK, WAIT, begins, leads};
use super::{FINE, LEFT, Pair, RIGHT, Report};
use crate::raft;
use crate::ranges::{NODES, fixture};

/// How often the operator asks.
const EVERY: Duration = Duration::from_millis(5);
/// After this long without an answer a node sends its question again: the shortest election timeout.
const DEADLINE: Duration = Duration::from_millis(100);
/// The heartbeat's interval and the election timeout of the nodes in [`while_split`], in ticks.
const BEAT: u64 = 20;
const SLOW: (u64, u64) = (60, 120);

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
    /// The last server that took the right range's lead after his first request and before the attempt began, if one
    /// did.
    pub led_next: Option<u64>,
}

impl Pair {
    /// Asks until the attempt begins, where it has not done so (`begun`). Heals the network, and ends the run once
    /// the attempt is over, whose steps the trace has from its record `from` on.
    fn insists(mut self, from: usize, begun: Option<u64>) -> Insisted {
        let begun = begun.unwrap_or_else(|| self.asks_every(EVERY));
        let since = self.cluster.sim.trace_from(from);
        let before = since.iter().take_while(|record| begins(record).is_none());
        let led_next = before.filter_map(|record| leads(record, RIGHT)).last();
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
            led_next,
            run: self.end(),
        }
    }

    /// Splits [`RIGHT`] at `k3` and stops within [`FINE`] of the first apply, which is behind the trace's record `from`.
    /// Returns the new range. Its leader's node has no id for one until range 0 has granted it a block, and range 0 can
    /// get its leader late where elections are [`SLOW`]. The node refuses until then, and the operator asks again.
    // D-092
    fn splits_the_right(&mut self, from: usize) -> u64 {
        let limit = self.cluster.sim.now() + STUCK;
        let key = Bytes::from_static(b"k3");
        let ask = Command::Split { key, right: 0 };
        let no_id = Reply::Outcome(Outcome::Refused(SplitRefusal::NoRangeId));
        let mut answer = self.send(RIGHT, ask.clone());
        let mut next = from;
        loop {
            let fresh = self.cluster.sim.trace_from(next);
            next += fresh.len();
            if let Some((new, _)) = fresh.iter().find_map(split) {
                return new;
            }
            if self.cluster.sim.now() >= limit {
                self.give_up("the right range was not split");
            }
            let said = answer.lock().unwrap().take();
            if let Some(said) = said {
                assert_eq!(said, no_id, "the split was refused for another reason");
                answer = self.send(RIGHT, ask.clone());
            }
            self.cluster.sim.run_for(FINE);
        }
    }

    /// Asks until a request has been refused for an open split, or until the attempt begins although one is open.
    /// Then that attempt's index comes back. No server leads the new range `new` before that: each pre-vote for it
    /// since the trace's record `from` stays on its way.
    fn asks_while_open(&mut self, from: usize, new: u64) -> Option<u64> {
        let limit = self.cluster.sim.now() + STUCK;
        let (mut next, mut asks) = (from, self.cluster.sim.now());
        let mut kept: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
        let mut begun = None;
        while begun.is_none() && self.split_open() == 0 {
            if self.cluster.sim.now() >= limit {
                self.give_up("no request met the open split");
            }
            if self.cluster.sim.now() >= asks {
                self.send(LEFT, Command::RequestMerge { right: RIGHT });
                asks += EVERY;
            }
            let fresh = self.cluster.sim.trace_from(next);
            next += fresh.len();
            begun = fresh.iter().find_map(begins);
            // A frame can still wait in its sender's queue when the trace has it. It is under way a slice later, and
            // no way is as short as that.
            self.cluster.sim.run_for(FINE);
            for (sender, to) in fresh.iter().filter_map(|record| stands(record, new)) {
                let link = (self.cluster.node(sender).0, self.cluster.node(to).0);
                self.cluster.sim.hold_frames(link.0, link.1);
                kept.insert(link);
            }
        }
        for (sender, to) in kept {
            self.cluster.sim.release_frames(sender, to);
        }
        begun
    }
}

/// The two servers between which `record` shows a pre-vote for `range` that goes out.
fn stands(record: &TraceRecord, range: u64) -> Option<(u64, u64)> {
    let TraceEvent::MessageSent {
        from, to, payload, ..
    } = &record.event
    else {
        return None;
    };
    let decoded = ananke_shard::decode(payload.bytes()).ok()?;
    let of_it = decoded.messages.iter().any(|one| {
        one.range.get() == range && matches!(one.frame.message, Message::PreVote { .. })
    });
    let server = |addr: &SocketAddr| (1..=NODES).find(|n| raft::server_addr(*n) == *addr);
    of_it.then_some(())?;
    Some((server(from)?, server(to)?))
}

/// Node 3 leads the left range and node 2 the right one. Nobody hears node 2 from the operator's first request until
/// the attempt begins. So it begins once another server has taken the right range's lead ([`Insisted::led_next`]).
#[must_use]
pub fn while_cut_off(seed: u64) -> Insisted {
    let mut pair = Pair::placed(seed, RangeVariants::correct(), 3, |_| WAIT);
    let [one, two, three] = pair.three();
    pair.cluster.sim.block(two, one);
    pair.cluster.sim.block(two, three);
    let from = pair.cluster.sim.trace_len();
    pair.insists(from, None)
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
                if let Ok(RangedRequest { request, .. }) =
                    RangedRequest::decode(payload.bytes().clone())
                {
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
                } else if let Ok(answer) = RangedResponse::decode(payload.bytes().clone())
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

/// The right range is split at `k3`. From the first apply of that on the operator asks, and the new range gets no
/// leader until he has been refused once.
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
    let new = pair.splits_the_right(from);
    let begun = pair.asks_while_open(from, new);
    pair.insists(from, begun)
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

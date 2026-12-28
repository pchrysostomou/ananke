//! **An operator whose range is merged away** (SHARD.md §7; ananke#411). Four nodes, with the two ranges on the
//! first three. An operator asks for a move of the right range's replica from node 3 to node 4, and is cut off
//! before it hears more of the move. Once no change of the range's voters is open, the left range takes the right one in
//! for another operator. Then the first one is back. Nobody leads its range any more, and nobody holds a replica
//! of it.
// D-NNN

use std::time::Duration;

use ananke_env::{Instant, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_shard::client::RangedRequest;
use ananke_shard::movement::PATIENCE;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::apart::{AWAY, HOME, on_four_nodes};
use super::coordinated::STUCK;
use super::placed::OWNER;
use super::{AGAIN, LEFT, Pair, RIGHT, Report, SLICE, STEP};
use crate::ranges::fixture::{self, MoveResult};
use crate::split::watch;

/// What becomes of the request for the move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ask {
    /// The network loses it: the operator is cut off while it is on its way.
    Lost,
    /// The range's leader takes it while node 4 is cut off, and gives the change up in the end (D-245). Until
    /// then the merge is refused.
    GivenUp,
}

/// What a run left.
pub struct Gone {
    /// The run.
    pub run: Report,
    /// What the operator said of its move in the end. `None` if it still waits.
    pub said: Option<RebalancePhase>,
    /// How often the merge was refused since a change of voters was open.
    pub refused: usize,
    /// When the operator was back.
    pub back: Instant,
    /// The right range's first key.
    key: Bytes,
}

/// One run on nodes with `variants`, which the operator's driver has too.
#[must_use]
pub fn gone(seed: u64, variants: RangeVariants, ask: Ask) -> Gone {
    let mut pair = on_four_nodes(seed, variants);
    pair.give_the_lead(RIGHT, OWNER);
    let servers: Vec<NodeId> = pair.cluster.nodes.iter().map(|(node, _)| *node).collect();
    let (first, from) = (pair.cluster.operator, pair.cluster.sim.trace_len());
    let initial = pair.descriptor(RIGHT);
    let key = initial.start.clone();
    let ended = fixture::ask_for_move(&mut pair.cluster, initial, HOME, AWAY);
    pair.finely(
        from,
        &format!("{ask:?}: the request for the move"),
        |record| {
            let asked = match ask {
                // A cut loses what is under way.
                Ask::Lost => record.node == Some(first) && asks_for_a_move(&record.event),
                Ask::GivenUp => {
                    matches!(
                        record.event,
                        TraceEvent::RaftChangeAccepted { range: RIGHT, .. }
                    )
                }
            };
            asked.then_some(())
        },
    );
    pair.cluster.sim.partition(&[first], &servers);
    pair.cluster.operator = pair.cluster.sim.add_node();
    let mut refused = 0;
    if ask == Ask::GivenUp {
        let away = pair.cluster.node(AWAY).0;
        pair.cluster.isolate(away);
        refused = pair.refused_until_given_up(from);
    }
    pair.merges_at_last();
    pair.cluster.sim.heal();
    let back = pair.cluster.sim.now();
    while ended.lock().unwrap().is_none() && pair.cluster.sim.now() < back + STEP {
        pair.run_for(SLICE);
    }
    let said = match *ended.lock().unwrap() {
        Some(MoveResult::Finished(phase)) => Some(phase),
        None => None,
        Some(other) => pair.give_up(&format!("{ask:?}: the move did not begin: {other:?}")),
    };
    pair.run_for(Duration::from_millis(500));
    Gone {
        run: pair.end(),
        said,
        refused,
        back,
        key,
    }
}

/// Whether `event` is a request for a move, as the operator sends it.
fn asks_for_a_move(event: &TraceEvent) -> bool {
    let TraceEvent::MessageSent { payload, .. } = event else {
        return false;
    };
    let sent = RangedRequest::decode(payload.bytes().clone());
    sent.is_ok_and(|sent| matches!(sent.request.command, Command::MoveReplica { .. }))
}

impl Pair {
    /// Asks for the merge every [`AGAIN`] until the right range's leader has given the change of its voters up.
    /// Gives back how often the operator that asked heard that a change is open.
    fn refused_until_given_up(&mut self, from: usize) -> usize {
        let (limit, asked) = (self.cluster.sim.now() + STUCK, self.requests.len());
        loop {
            self.send(LEFT, Command::RequestMerge { right: RIGHT });
            let given_up = watch(&mut self.cluster.sim, from, AGAIN, SLICE, |record| {
                matches!(
                    record.event,
                    TraceEvent::RaftChangeGivenUp { range: RIGHT, .. }
                )
                .then_some(())
            });
            if given_up.is_some() {
                break;
            }
            if self.cluster.sim.now() >= limit {
                self.give_up("the right range's leader did not give the change up");
            }
        }
        let open = Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging));
        let answers = self.requests[asked..].iter();
        answers
            .filter(|answer| answer.lock().unwrap().as_ref() == Some(&open))
            .count()
    }
}

impl Gone {
    /// How long the operator took to say how its move ended, from the moment at which nothing kept that from it any
    /// more: its patience was over, it was back, and the meta range had the left range for the right one's keys.
    /// `None` if it said nothing, or before that.
    #[must_use]
    pub fn took(&self) -> Option<Duration> {
        let at = |which: &dyn Fn(&TraceEvent) -> bool| {
            let mut records = self.run.records.iter();
            let found = records.find(|record| which(&record.event));
            found.map(|record| record.at)
        };
        let moved = |phase| {
            at(
                &|event| matches!(event, TraceEvent::RebalanceMove { phase: of, .. } if *of == phase),
            )
        };
        let told = at(&|event| {
            matches!(event, TraceEvent::MetaApplied { descriptors, .. }
            if descriptors.iter().any(|own| {
                own.range == LEFT && own.start <= self.key && self.key < own.end
            }))
        })?;
        let patience = moved(RebalancePhase::Began)? + PATIENCE;
        let since = told.max(patience).max(self.back);
        moved(self.said?)?.checked_duration_since(since)
    }
}

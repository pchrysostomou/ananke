//! What the rebalancer's task remembers of the moves that it asked for (SHARD.md §7, step 6).
//!
//! The leader of a range says that it takes a move, and not how the move ends. The request can be
//! lost. The change can go with its leader, as long as nothing of it is in the log (D-032), or the
//! leader gives it up because the new server is silent (D-245). So the task looks in every round
//! at what the nodes have answered:
//!
//! - While the range's leader says that a change is in flight, the move goes on.
//! - Once the leader says that none is, the task asks it for the range's descriptor. With the new
//!   voters the move is done. With the old ones the same request goes out again, if the node that
//!   the replica goes to has said in this round that it holds nothing of the range.
//! - No leader is asked to take itself out. Where the node that the replica is to leave leads the
//!   range by then and says that no change is in flight, the move is abandoned at once. The range is
//!   left alone like one whose patience has ended, and then the policy has it handed over first.
//!   Without that pause a cluster in which the leadership comes back each time would have the same
//!   range handed over for ever, and no other one.
//! - A move that is not done within [`PATIENCE`] is abandoned, also where nobody answers for the
//!   range. This says only that the task stopped waiting. The change can still be in flight, so the
//!   range goes on taking up one of the slots until its leader has said that none is. Then the range
//!   is left alone for [`PASSED_OVER`] rounds, and after them the policy chooses anew.
//! - A move that is open as the task's office ends is abandoned with it. The next rebalancer finds
//!   the change in flight in the leader's answer, or finds none, and the policy chooses anew.
//!
//! Meta hears of a move after the range's own replicas. So the task keeps the descriptor that a
//! leader gave it for as long as meta's record is behind it.
// PROPOSED(D-NNN)

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{Instant, RebalancePhase};
use ananke_raft::types::ServerId;

use super::PASSED_OVER;
use crate::descriptor::RangeDescriptor;
use crate::movement::PATIENCE;
use crate::range::RangeId;
use crate::rebalance::{Pending, View};
use crate::summary::{NodeSummary, ReplicaSummary};

/// A move that the task asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Move {
    from: ServerId,
    to: ServerId,
    /// The range's generation and its voters as the task asked first.
    generation: u64,
    before: BTreeSet<ServerId>,
    /// When it asked first.
    began: Instant,
    stands: Stands,
}

/// How far the task is with a move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stands {
    /// It waits for the move.
    Open,
    /// It has stopped waiting, and the range's leader has not said since that no change is in
    /// flight.
    GivenUp,
    /// The leader has said so. The range is left alone for so many rounds more.
    LeftAlone(u32),
}

/// What the task has to do about a move that it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Next {
    /// To say how it ended.
    Ended {
        range: RangeId,
        from: ServerId,
        to: ServerId,
        phase: RebalancePhase,
    },
    /// To ask `leader` for it again.
    Again {
        range: RangeId,
        leader: ServerId,
        /// The one that the leader's descriptor has. A split since the first request has raised it
        /// and left the voters as they were.
        generation: u64,
        from: ServerId,
        to: ServerId,
    },
}

/// The moves that the task asked for in its office.
#[derive(Debug, Default)]
pub(super) struct Moves {
    asked: BTreeMap<RangeId, Move>,
    /// The descriptors that leaders gave and that meta does not have yet.
    later: BTreeMap<RangeId, RangeDescriptor>,
}

impl Moves {
    /// The task asks for a move of the range of `described` at `now`, for the first time.
    pub(super) fn ask(
        &mut self,
        described: &RangeDescriptor,
        from: ServerId,
        to: ServerId,
        now: Instant,
    ) {
        let moved = Move {
            from,
            to,
            generation: described.generation,
            before: described.voters.iter().copied().collect(),
            began: now,
            stands: Stands::Open,
        };
        self.asked.insert(described.range, moved);
    }

    /// The moves that the task still waits for: the range, the node that its replica leaves and the
    /// one that it goes to. One that it gave up is not among them, since it has said so.
    pub(super) fn open(&self) -> impl Iterator<Item = (RangeId, ServerId, ServerId)> + '_ {
        let open = self.asked.iter();
        open.filter(|(_, moved)| moved.stands == Stands::Open)
            .map(|(range, moved)| (*range, moved.from, moved.to))
    }

    /// Where the replica of `range` goes, if a move of it that this task asked for can be under way.
    pub(super) fn goes_to(&self, range: RangeId) -> Option<ServerId> {
        let moved = self.asked.get(&range);
        moved
            .filter(|moved| !matches!(moved.stands, Stands::LeftAlone(_)))
            .map(|moved| moved.to)
    }

    /// The ranges whose descriptor the task has to ask for now, each with the generation that the
    /// task knows and with its leader: the task waits for a move of the range, and the leader says
    /// that no change is in flight.
    pub(super) fn quiet(
        &self,
        answers: &BTreeMap<ServerId, NodeSummary>,
    ) -> Vec<(RangeId, u64, ServerId)> {
        let open = self.asked.iter();
        open.filter(|(_, moved)| moved.stands == Stands::Open)
            .filter_map(|(range, moved)| {
                let (leader, said) = led_by(answers, *range)?;
                (!said.changing).then_some((*range, moved.generation, leader))
            })
            .collect()
    }

    /// Puts what the leaders `described` into `ranges`, which are meta's records, wherever meta is
    /// behind. What meta has caught up with is forgotten.
    pub(super) fn correct(
        &mut self,
        ranges: &mut [RangeDescriptor],
        described: &BTreeMap<RangeId, RangeDescriptor>,
    ) {
        let mut later = std::mem::take(&mut self.later);
        later.extend(described.iter().map(|(id, held)| (*id, held.clone())));
        for record in ranges {
            if let Some(held) = later.remove(&record.range)
                && held.generation > record.generation
            {
                *record = held.clone();
                self.later.insert(held.range, held);
            }
        }
    }

    /// Puts what the task knows of its moves into `view`, and gives what it has to do about them.
    /// `described` is what the leaders gave that [`Self::quiet`] named. With `never_retried` it
    /// waits for ever on a change that has gone (SHARD.md §10's `MoveNeverRetried`).
    pub(super) fn settle(
        &mut self,
        view: &mut View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        described: &BTreeMap<RangeId, RangeDescriptor>,
        now: Instant,
        never_retried: bool,
    ) -> Vec<Next> {
        let mut next = Vec::new();
        self.asked.retain(|id, moved| {
            let led = led_by(answers, *id);
            let quiet = led.is_some_and(|(_, said)| !said.changing);
            let (from, to) = (moved.from, moved.to);
            let by_itself = quiet && led.is_some_and(|(leader, _)| leader == from);
            let ended = |phase| Next::Ended {
                range: *id,
                from,
                to,
                phase,
            };
            if moved.stands == Stands::Open {
                let held = described.get(id);
                if held.is_some_and(|held| moved.is_done(held)) {
                    next.push(ended(RebalancePhase::Done));
                    return false;
                }
                if !never_retried && (by_itself || now >= moved.began + PATIENCE) {
                    next.push(ended(RebalancePhase::Abandoned));
                    moved.stands = Stands::GivenUp;
                } else if !never_retried
                    && let (Some((leader, _)), Some(held)) = (led, held)
                    && moved.before == voters(held)
                    && view.takes(*id, to)
                {
                    next.push(Next::Again {
                        range: *id,
                        leader,
                        generation: held.generation,
                        from,
                        to,
                    });
                }
            }
            if moved.stands == Stands::GivenUp && quiet {
                moved.stands = Stands::LeftAlone(PASSED_OVER);
            }
            let Some(range) = view.ranges.get_mut(id) else {
                // Meta has the range no more: it was merged into another one. Only the end of the
                // move is still to be said.
                return moved.stands == Stands::Open;
            };
            if moved.stands == Stands::GivenUp {
                view.given_up.insert(*id);
            }
            match &mut moved.stands {
                Stands::Open | Stands::GivenUp => {
                    let as_before = range.voters.contains(&from) && !range.voters.contains(&to);
                    range.pending = Some(if as_before {
                        Pending::Move { from, to }
                    } else {
                        Pending::Change
                    });
                    true
                }
                Stands::LeftAlone(0) => false,
                Stands::LeftAlone(rounds) => {
                    // A round counts only if the leader has answered. A change that is in flight all
                    // the same takes up its slot.
                    *rounds -= u32::from(quiet);
                    if range.pending != Some(Pending::Change) {
                        range.pending = Some(Pending::HandOver);
                    }
                    true
                }
            }
        });
        next
    }
}

impl Move {
    /// Whether `held`, which the range's leader gave, has the voters that the move is for.
    fn is_done(&self, held: &RangeDescriptor) -> bool {
        let mut after = self.before.clone();
        after.remove(&self.from);
        after.insert(self.to);
        held.generation > self.generation && voters(held) == after
    }
}

fn voters(described: &RangeDescriptor) -> BTreeSet<ServerId> {
    described.voters.iter().copied().collect()
}

/// The node that says it leads `range`, in the latest term if two say so, and what it says. Meta
/// may not name it yet as a voter.
fn led_by(
    answers: &BTreeMap<ServerId, NodeSummary>,
    range: RangeId,
) -> Option<(ServerId, &ReplicaSummary)> {
    let said = answers.iter().filter_map(|(node, answer)| {
        let held = &answer.replicas;
        let at = held.binary_search_by_key(&range, |replica| replica.range);
        Some((*node, &held[at.ok()?])).filter(|(_, replica)| replica.leads)
    });
    said.max_by_key(|(_, replica)| replica.term)
}

#[cfg(test)]
mod tests;

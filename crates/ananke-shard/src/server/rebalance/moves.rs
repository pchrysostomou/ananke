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
//! - A move that is open as the task's office ends is abandoned with it. If its node crashes nobody
//!   says anything. Either way the next rebalancer finds the change in flight in the leader's
//!   answer, or finds none, and the policy chooses anew.
//!
//! A change that the task did not ask for counts as a move of its own would, at both its ends, from
//! the leader's first word of it until a leader has said that none is in flight, and which voters the
//! range has now. While the range has no leader it goes on counting, since the next one may go on
//! with it. One that is not over [`PATIENCE`] after the task first heard of it is given up as a move
//! of its own is, also where a leader still calls it under way: nobody knows then when the node that
//! the replica goes to has room again ([`View::given_up`]). The task asks for nothing in such a range,
//! and never says how the change ended, or that it was given up.
//!
//! Meta hears of a move after the range's own replicas. So the task keeps the descriptor that a
//! leader gave it for as long as meta's record is behind it. And each leader says at which
//! generation its descriptor is. Where that is a later one than the task knows, a change has ended
//! that the task has not seen the end of: one that it gave up, or one of an office before this one.
//! It asks the leader for the descriptor and plans with the new voters in the same round. A range
//! whose leader does not give it in time is passed over in that round, and the others are not.
// D-265
// PROPOSED(D-NNN): the changes that it did not ask for, and the generations.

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

/// A change in flight that a leader named and that the task did not ask for: what an office before
/// this one began, or an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Found {
    /// What it counts as.
    change: Pending,
    /// Its two ends as the leader named them. A leader that names others is in another change.
    ends: Option<(ServerId, ServerId)>,
    /// When the task first heard of it in its office.
    since: Instant,
}

/// The moves that the task asked for in its office.
#[derive(Debug, Default)]
pub(super) struct Moves {
    asked: BTreeMap<RangeId, Move>,
    /// The changes that it did not ask for.
    found: BTreeMap<RangeId, Found>,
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

    /// Puts what leaders gave in the rounds before into `ranges`, which are meta's records, wherever
    /// meta is still behind. What meta has caught up with is forgotten.
    pub(super) fn recall(&mut self, ranges: &mut [RangeDescriptor]) {
        let later = std::mem::take(&mut self.later);
        self.correct(ranges, &later);
    }

    /// The ranges whose descriptor the task has to ask for now, each with the generation that the
    /// task knows and with its leader. The leader says that no change is in flight, and the task
    /// waits for a move of the range, or has found a change there, or the leader is at a later
    /// generation. `ranges` are meta's records after [`Self::recall`].
    pub(super) fn quiet(
        &self,
        answers: &BTreeMap<ServerId, NodeSummary>,
        ranges: &[RangeDescriptor],
    ) -> Vec<(RangeId, u64, ServerId)> {
        let open = self.asked.iter();
        let open = open.filter(|(_, moved)| moved.stands == Stands::Open);
        let mut named: BTreeMap<_, _> = open
            .map(|(range, moved)| (*range, moved.generation))
            .collect();
        let behind = behind(answers, ranges);
        for record in ranges {
            if self.found.contains_key(&record.range) || behind.contains(&record.range) {
                named.entry(record.range).or_insert(record.generation);
            }
        }
        let named = named.into_iter().filter_map(|(range, generation)| {
            let (leader, said) = led_by(answers, range)?;
            (!said.changing).then_some((range, generation, leader))
        });
        named.collect()
    }

    /// Puts what the leaders `described` into `ranges` wherever those are behind, and keeps it.
    pub(super) fn correct(
        &mut self,
        ranges: &mut [RangeDescriptor],
        described: &BTreeMap<RangeId, RangeDescriptor>,
    ) {
        for record in ranges {
            if let Some(held) = described.get(&record.range)
                && held.generation > record.generation
            {
                record.clone_from(held);
                self.later.insert(held.range, held.clone());
            }
        }
    }

    /// Puts what the task knows of its moves into `view`, and gives what it has to do about them.
    /// `described` is what the leaders gave that [`Self::quiet`] named, and `behind` are the ranges
    /// that are behind their leaders all the same ([`behind`]). With `never_retried` it waits for
    /// ever on a change that has gone (SHARD.md §10's `MoveNeverRetried`).
    pub(super) fn settle(
        &mut self,
        view: &mut View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        (described, behind): (&BTreeMap<RangeId, RangeDescriptor>, &BTreeSet<RangeId>),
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
            // Which voters a change has left behind is not known before the leader has given them, so
            // both ends go on counting until then.
            if moved.stands == Stands::GivenUp && quiet && !behind.contains(id) {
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
                    range.pending = Some(range.swapping(from, to));
                    true
                }
                Stands::LeftAlone(0) => false,
                Stands::LeftAlone(rounds) => {
                    // A round counts only if the leader has answered. A change that is in flight all
                    // the same takes up its slot.
                    *rounds -= u32::from(quiet);
                    if !changes(range.pending) {
                        range.pending = Some(Pending::HandOver);
                        view.left_alone.insert(*id);
                    }
                    true
                }
            }
        });
        self.find(view, answers, described, now);
        for id in behind {
            // No change is in flight, so the range takes up no slot.
            if let Some(range) = view.ranges.get_mut(id) {
                range.pending = range.pending.or(Some(Pending::HandOver));
            }
        }
        next
    }

    /// Counts the changes in flight that the task did not ask for. One that has ended counts until its
    /// leader has given the range's descriptor too, since meta can still have the voters before it. One
    /// that takes longer than [`PATIENCE`] is given up, until a leader says that none is in flight.
    fn find(
        &mut self,
        view: &mut View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        described: &BTreeMap<RangeId, RangeDescriptor>,
        now: Instant,
    ) {
        let before = std::mem::take(&mut self.found);
        for (id, range) in &mut view.ranges {
            if self.asked.contains_key(id) {
                continue;
            }
            let said = led_by(answers, *id).map(|(_, said)| said);
            let changing = said.filter(|said| said.changing);
            let known = before.get(id).map(|found| match found.change {
                Pending::Move { from, to } => range.swapping(from, to),
                other => other,
            });
            let change = match (said, changing) {
                // A leader names both ends of a change of one voter for another until it has applied
                // it. Of any other change it names none.
                (_, Some(_)) => match range.pending {
                    Some(Pending::Move { from, to }) => Some(Pending::Move { from, to }),
                    _ => known.or(Some(Pending::Change)),
                },
                (Some(_), None) => known.filter(|_| !described.contains_key(id)),
                (None, None) => known,
            };
            let Some(change) = change else {
                continue;
            };
            range.pending = Some(change);
            let same = before.get(id).filter(|found| {
                let ends = changing.map(|said| said.swaps);
                ends.is_none_or(|ends| ends == found.ends)
            });
            let found = Found {
                change,
                ends: changing.map_or_else(|| same.and_then(|found| found.ends), |said| said.swaps),
                since: same.map_or(now, |found| found.since),
            };
            let quiet = said.is_some() && changing.is_none();
            if !quiet && now >= found.since + PATIENCE {
                view.given_up.insert(*id);
            }
            self.found.insert(*id, found);
        }
    }
}

/// The ranges that are at an earlier generation in `ranges` than their leaders say, who also say that
/// no change is in flight. The voters there can be the ones before a change that has ended.
// PROPOSED(D-NNN)
pub(super) fn behind(
    answers: &BTreeMap<ServerId, NodeSummary>,
    ranges: &[RangeDescriptor],
) -> BTreeSet<RangeId> {
    let behind = ranges.iter().filter(|record| {
        let led = led_by(answers, record.range);
        led.is_some_and(|(_, said)| !said.changing && said.generation > record.generation)
    });
    behind.map(|record| record.range).collect()
}

/// Whether a change of voters is what is under way.
pub(super) const fn changes(pending: Option<Pending>) -> bool {
    matches!(pending, Some(Pending::Change | Pending::Move { .. }))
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
pub(super) fn led_by(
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

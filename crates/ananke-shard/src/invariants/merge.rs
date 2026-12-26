//! What SHARD.md §8 asks of a merge of two ranges (§6): check 12, that a freeze ends only by its
//! merge or by an abort that took effect; check 22's clause on a change of voters of a range that
//! is merging or frozen; and the bound on how long a range stays frozen.
//!
//! A merge takes a range L and the range R to its right into one. `MergeBegin` at index `h` of L's
//! log begins an attempt. `Subsume` at index `f` of R's log freezes R for it. Then `Merge` ends
//! both, or `MergeAbort` in L's log ends the attempt and `Unfreeze` in R's ends the freeze.
//!
//! **A crash can leave out a record.** An entry is traced once its batch is durable, so a crash
//! between the two leaves a change that no record tells of. The next start of the node states the
//! descriptor that the change left. So the fold reads each step of a merge from its own record,
//! and from the descriptors too.
// D-244

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeState, TraceEvent};
use ananke_raft::steps::{Map, Set};
use bytes::Bytes;

use super::Held;

/// An attempt at a merge: the range on the left, and the index of `MergeBegin` in its log. The
/// index alone names none, since each range has a log of its own.
type Attempt = (u64, u64);

/// A freeze: the range on the right, and the index of `Subsume` in its log. A late copy of
/// `Subsume` can freeze a range a second time for one attempt.
type Freeze = (u64, u64);

pub mod proposals;

/// The clauses of check 12. Each keeps its own first violation (D-191).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FreezeClause {
    /// A range is unfrozen only after an abort of the attempt that froze it, and in the name of that
    /// attempt.
    AbortBeforeUnfreeze,
    /// One freeze does not end by a merge and by an unfreeze.
    MergeOrUnfreeze,
    /// One attempt does not end by a merge and by an abort.
    MergeOrAbort,
    /// The record of a freeze names the voters that the range has at the `Subsume`.
    // D-NNN
    NamesItsVoters,
    /// A frozen range names the start that the left range had when the attempt began.
    // D-NNN
    NamesItsStart,
}

/// One freeze of a range, from the first record that shows it to the first that shows its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frozen {
    /// The frozen range.
    pub range: u64,
    /// The range that would take it in.
    pub into: u64,
    /// The index of the attempt in that range's log.
    pub begun: u64,
    /// The index of the `Subsume` in the frozen range's log.
    pub index: u64,
    /// When the trace first showed the freeze.
    pub since: Instant,
    /// When it first showed the end, by the merge or by an unfreeze.
    pub ended: Option<Instant>,
}

impl Frozen {
    /// How long the range stayed frozen after the run's last heal: to the end of the freeze, or
    /// to the end of the run for one that is still open.
    ///
    /// # Panics
    ///
    /// If the last heal is after the run's end.
    #[must_use]
    pub fn lasted(&self, run: AfterHeal) -> Duration {
        run.assert_in_order();
        self.ended
            .unwrap_or(run.until)
            .checked_duration_since(self.since.max(run.healed))
            .unwrap_or_default()
    }
}

/// The part of a run in which a freeze is timed. The two instants have names here, since every
/// freeze would last no time at all if a caller took one for the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AfterHeal {
    /// The run's last heal.
    pub healed: Instant,
    /// The run's end.
    pub until: Instant,
}

impl AfterHeal {
    fn assert_in_order(self) {
        assert!(
            self.healed <= self.until,
            "the last heal is after the run's end: {self:?}"
        );
    }
}

/// The checks of a merge as one fold.
#[derive(Clone, Debug, Default)]
pub struct Merges {
    /// Every descriptor that the trace has shown, by range and applied index, whether an apply,
    /// an install or a start showed it.
    shown: Map<u64, Map<u64, Held>>,
    /// The applied index of the last descriptor that a node showed of its replica, by (node,
    /// range).
    own: Map<(u64, u64), u64>,
    /// The nodes that crashed and have not closed the restatement of their next start.
    starting: Set<u64>,
    /// The attempts that an abort ended, each with its right range.
    aborted: Map<Attempt, u64>,
    /// The attempts that a merge ended, each with its right range.
    merged: Map<Attempt, u64>,
    /// The freezes that the records of these merges name.
    // D-255
    named: Set<Freeze>,
    /// The freezes that an unfreeze ended.
    unfrozen: Set<Freeze>,
    /// The first of them, by its index, of each attempt and range.
    // D-255
    unfrozen_of: Map<(Attempt, u64), u64>,
    freezes: Map<Freeze, Frozen>,
    /// The freezes of each attempt.
    // D-255
    freezes_of: Set<(Attempt, Freeze)>,
    /// The voters that records of a freeze named before the trace had its descriptor, in the order
    /// of the records.
    // D-NNN
    voters: Map<Freeze, Vec<Vec<u64>>>,
    /// The left range's start that frozen descriptors of an attempt named, each with its range, before
    /// the trace had the left range's own.
    // D-NNN
    starts: Map<Attempt, Vec<(u64, Bytes)>>,
    first: Option<String>,
    broken: Map<FreezeClause, String>,
    change: Option<String>,
}

impl Merges {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::NodeCrashed { node } => {
                self.starting.insert(u64::from(node.get()));
            }
            TraceEvent::RangesRestated { .. } => {
                if let Some(node) = node {
                    self.starting.remove(&node);
                }
            }
            TraceEvent::RangeSubsumed {
                range,
                into,
                begun,
                index,
                voters,
                ..
            } => {
                let freeze = (*range, *index);
                self.freeze(freeze, (*into, *begun), record.at);
                self.names_voters(freeze, in_order(voters));
            }
            TraceEvent::RangeMergeAborted {
                range,
                right,
                begun,
                ..
            } => self.abort((*range, *begun), *right),
            TraceEvent::RangeUnfrozen {
                range,
                from,
                begun,
                subsumed,
                ..
            } => self.unfreeze((*range, *subsumed), (*from, *begun), record.at),
            TraceEvent::RangeMerged {
                range,
                right,
                begun,
                right_index,
                ..
            } => self.merge((*range, *begun), *right, Some(*right_index), record.at),
            TraceEvent::RangeDescriptor {
                range,
                applied,
                start,
                end,
                generation,
                voters,
                state,
                ..
            } => {
                let held = Held {
                    start: start.clone(),
                    end: end.clone(),
                    generation: *generation,
                    voters: voters.clone(),
                    state: state.clone(),
                };
                self.describe(node, *range, *applied, held, record.at);
            }
            TraceEvent::RaftChangeAccepted { range, applied, .. } => {
                self.accept(node, *range, *applied);
            }
            _ => {}
        }
    }

    /// Reads a descriptor of `range` at the applied index `index`, against the last one that the
    /// trace has shown below it. A crash cuts at most the last change of a replica from the trace,
    /// and every change before that one has been shown. So the difference is one change:
    ///
    /// - A frozen range that is not frozen by that `Subsume` any more has been unfrozen.
    /// - A merging range that ends further right, at a higher generation, has taken R in.
    /// - A merging range that is live, with nothing else changed, has given the attempt up. This
    ///   counts only where a start states it. Any other replica that shows it follows a record of
    ///   the abort, so without one something is wrong.
    fn describe(&mut self, node: Option<u64>, range: u64, index: u64, held: Held, at: Instant) {
        if let RangeState::Subsumed {
            into,
            begun,
            index: f,
            ref into_start,
            ..
        } = held.state
        {
            self.freeze((range, f), (into, begun), at);
            // D-NNN
            self.names_start((into, begun), range, into_start.clone());
        }
        let below = self
            .shown
            .get(&range)
            .and_then(|shown| shown.range(..index).next_back())
            .map(|(_, below)| below.clone());
        if let Some(below) = below
            && below.state != held.state
        {
            match below.state {
                RangeState::Subsumed {
                    into,
                    begun,
                    index: f,
                    ..
                } => self.unfreeze((range, f), (into, begun), at),
                RangeState::Merging { right, begun, .. } => {
                    let live = Held {
                        state: RangeState::Live,
                        ..below.clone()
                    };
                    if held.end > below.end && held.generation > below.generation {
                        self.merge((range, begun), right, None, at);
                    } else if held == live && node.is_some_and(|node| self.starting.contains(&node))
                    {
                        self.abort((range, begun), right);
                    }
                }
                _ => {}
            }
        }
        if let Some(node) = node {
            self.own.insert((node, range), index);
        }
        self.show((range, index), held);
    }

    /// The first descriptor of a range at an index stands. Whatever was named of it before is asked now.
    // D-NNN
    fn show(&mut self, place: (u64, u64), held: Held) {
        let shown = self.shown.entry(place.0).or_default();
        shown.entry(place.1).or_insert(held);
        for named in self.voters.remove(&place).unwrap_or_default() {
            self.names_voters(place, named);
        }
        for (right, named) in self.starts.remove(&place).unwrap_or_default() {
            self.names_start(place, right, named);
        }
    }

    /// The voters that a record of a freeze named, against those of the descriptor that the same
    /// `Subsume` wrote. A replica that lags names them again and is asked again. A frozen range can
    /// change its voters later, by a change that it had accepted before, so no later descriptor is
    /// asked.
    // D-NNN
    fn names_voters(&mut self, freeze: Freeze, named: Vec<u64>) {
        let wrote = (self.shown.get(&freeze.0)).and_then(|shown| shown.get(&freeze.1));
        let Some(wrote) = wrote else {
            self.voters.entry(freeze).or_default().push(named);
            return;
        };
        let has = in_order(&wrote.voters);
        if named != has {
            self.fail(
                FreezeClause::NamesItsVoters,
                other_voters(freeze, &named, &has),
            );
        }
    }

    /// The start of the left range that a frozen descriptor of `right` named, against the one that its
    /// `MergeBegin` found. The left range does not split while it merges, so its start stands.
    // D-NNN
    fn names_start(&mut self, attempt: Attempt, right: u64, named: Bytes) {
        let left = (self.shown.get(&attempt.0)).and_then(|shown| shown.get(&attempt.1));
        let Some(left) = left else {
            let waiting = self.starts.entry(attempt).or_default();
            waiting.push((right, named));
            return;
        };
        if named != left.start {
            let what = other_start(attempt, &left.start, right, &named);
            self.fail(FreezeClause::NamesItsStart, what);
        }
    }

    fn fail(&mut self, clause: FreezeClause, what: String) {
        self.first.get_or_insert_with(|| what.clone());
        self.broken.entry(clause).or_insert(what);
    }

    /// The first record of a freeze opens it. One that comes after its end opens nothing: a
    /// replica that lags applies the same `Subsume` later.
    fn freeze(&mut self, freeze: Freeze, attempt: Attempt, at: Instant) {
        if self.freezes.contains_key(&freeze) {
            return;
        }
        let frozen = Frozen {
            range: freeze.0,
            into: attempt.0,
            begun: attempt.1,
            index: freeze.1,
            since: at,
            ended: None,
        };
        self.freezes.insert(freeze, frozen);
        self.freezes_of.insert((attempt, freeze));
    }

    fn abort(&mut self, attempt: Attempt, right: u64) {
        if self.merged.contains_key(&attempt) {
            self.fail(FreezeClause::MergeOrAbort, both_ends(attempt, right));
        }
        self.aborted.entry(attempt).or_insert(right);
    }

    fn unfreeze(&mut self, freeze: Freeze, attempt: Attempt, at: Instant) {
        let shown = self.freezes.get(&freeze);
        let froze = shown.map_or(attempt, |frozen| (frozen.into, frozen.begun));
        if froze != attempt {
            self.fail(
                FreezeClause::AbortBeforeUnfreeze,
                unfrozen_for_another(freeze, attempt, froze),
            );
        }
        if self.aborted.get(&attempt) != Some(&freeze.0) {
            self.fail(
                FreezeClause::AbortBeforeUnfreeze,
                format!(
                    "a freeze ends by its merge or its abort: range {} was unfrozen from its \
                     freeze at {} with no abort before it of the attempt at {} of range {}",
                    freeze.0, freeze.1, attempt.1, attempt.0
                ),
            );
        }
        if self.merged.get(&attempt) == Some(&freeze.0) || self.named.contains(&freeze) {
            self.fail(
                FreezeClause::MergeOrUnfreeze,
                merged_and_unfrozen(freeze, attempt),
            );
        }
        if self.unfrozen.insert(freeze) {
            let first = self.unfrozen_of.entry((attempt, freeze.0));
            let first = first.or_insert(freeze.1);
            *first = freeze.1.min(*first);
        }
        self.end(freeze, at);
    }

    /// A merge of `attempt`, which names the freeze at `named` in its own record. A descriptor
    /// that shows the merge names none.
    fn merge(&mut self, attempt: Attempt, right: u64, named: Option<u64>, at: Instant) {
        if self.aborted.contains_key(&attempt) {
            self.fail(FreezeClause::MergeOrAbort, both_ends(attempt, right));
        }
        let of_attempt = self.unfrozen_of.get(&(attempt, right)).copied();
        let by_name = named.filter(|index| self.unfrozen.contains(&(right, *index)));
        if let Some(index) = of_attempt.into_iter().chain(by_name).min() {
            self.fail(
                FreezeClause::MergeOrUnfreeze,
                merged_and_unfrozen((right, index), attempt),
            );
        }
        let right = *self.merged.entry(attempt).or_insert(right);
        if let Some(index) = named {
            self.named.insert((right, index));
        }
        let all = (attempt, (0, 0))..=(attempt, (u64::MAX, u64::MAX));
        let ended: Vec<Freeze> = (self.freezes_of.range(all).map(|(_, freeze)| *freeze)).collect();
        for freeze in ended {
            self.end(freeze, at);
        }
    }

    fn end(&mut self, freeze: Freeze, at: Instant) {
        if let Some(frozen) = self.freezes.get_mut(&freeze) {
            frozen.ended.get_or_insert(at);
        }
    }

    /// Check 22's clause. A node traces an apply and puts the new descriptor in its table before
    /// its core learns the index, and it takes or refuses a change by its table. So the later of
    /// two indexes counts: the core's `applied`, and the last one at which the node has shown its
    /// own replica.
    fn accept(&mut self, node: Option<u64>, range: u64, applied: u64) {
        let own = node.and_then(|node| self.own.get(&(node, range)));
        let ahead = own.map_or(applied, |own| applied.max(*own));
        let held_up = self
            .shown
            .get(&range)
            .and_then(|shown| shown.range(..=ahead).next_back())
            .map(|(_, held)| &held.state)
            .filter(|state| **state != RangeState::Live);
        if let Some(state) = held_up {
            let what = format!(
                "membership change on a merging or frozen range: node {node:?} accepted a change \
                 of range {range} at applied index {applied}, where the range is {state:?} at \
                 index {ahead}"
            );
            self.change.get_or_insert(what);
        }
    }

    /// Every freeze that the trace has shown, by range and index. A run measures from these how
    /// long a freeze lasts ([`Frozen::lasted`]).
    pub fn freezes(&self) -> impl Iterator<Item = &Frozen> {
        self.freezes.values()
    }

    /// Whether every freeze that `asked` takes ended within `bound`, counted from the later of the
    /// freeze and the run's last heal. A freeze that is open at the run's end breaks the bound only
    /// if the bound has passed. The caller measures the bound (Q39), and leaves out a range that
    /// has no majority of replicas able to vote.
    ///
    /// A run without a freeze passes, and so does one of whose freezes `asked` takes none. So the
    /// caller counts [`Merges::freezes`] as well.
    ///
    /// # Errors
    ///
    /// The first freeze, by range and index, that lasted longer.
    ///
    /// # Panics
    ///
    /// If the last heal is after the run's end, also in a run without a freeze.
    pub fn bound_verdict(
        &self,
        bound: Duration,
        run: AfterHeal,
        asked: impl Fn(&Frozen) -> bool,
    ) -> Result<(), String> {
        run.assert_in_order();
        let over = |frozen: &&Frozen| asked(frozen) && frozen.lasted(run) > bound;
        self.freezes().find(over).map_or(Ok(()), |frozen| {
            Err(format!(
                "a frozen range is merged or unfrozen within {bound:?}: {frozen:?} lasted {:?}",
                frozen.lasted(run)
            ))
        })
    }

    /// Check 12: the first violation of any of its clauses, in the order of the records.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.first.clone().map_or(Ok(()), Err)
    }

    /// The first violation of one clause of check 12, whatever another clause found before it.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict_of(&self, clause: FreezeClause) -> Result<(), String> {
        self.broken.get(&clause).cloned().map_or(Ok(()), Err)
    }

    /// Check 22's clause: no change of voters was accepted on a merging or frozen range.
    ///
    /// # Errors
    ///
    /// The first such acceptance.
    pub fn change_verdict(&self) -> Result<(), String> {
        self.change.clone().map_or(Ok(()), Err)
    }
}

/// The fold over `records` from the first: what a fold that was fed them in pieces must equal
/// (D-046).
#[must_use]
pub fn merges(records: &[TraceRecord]) -> Merges {
    let mut merges = Merges::default();
    for record in records {
        merges.push(record);
    }
    merges
}

/// Voters in the order of their numbers, in which two lists of the same ones are equal.
fn in_order(voters: &[u64]) -> Vec<u64> {
    let mut voters = voters.to_vec();
    voters.sort_unstable();
    voters
}

fn both_ends(attempt: Attempt, right: u64) -> String {
    format!(
        "one end of an attempt: the attempt at {} of range {} on range {right} was merged and \
         aborted",
        attempt.1, attempt.0
    )
}

fn unfrozen_for_another(freeze: Freeze, attempt: Attempt, froze: Attempt) -> String {
    format!(
        "a freeze ends by its merge or its abort: range {} was unfrozen from its freeze at {} for \
         the attempt at {} of range {}, and the one at {} of range {} had frozen it",
        freeze.0, freeze.1, attempt.1, attempt.0, froze.1, froze.0
    )
}

fn other_voters(freeze: Freeze, named: &[u64], has: &[u64]) -> String {
    format!(
        "a freeze names its range's voters: range {} was frozen at {} with {named:?}, and has {has:?}",
        freeze.0, freeze.1
    )
}

fn other_start(attempt: Attempt, start: &Bytes, right: u64, named: &Bytes) -> String {
    format!(
        "a frozen range names where the left one starts: range {right} was frozen for range {}, whose \
         attempt at {} began with the start {start:?}, and names {named:?}",
        attempt.0, attempt.1
    )
}

fn merged_and_unfrozen(freeze: Freeze, attempt: Attempt) -> String {
    format!(
        "one end of a freeze: range {}, frozen at {}, was unfrozen and merged by the attempt at \
         {} of range {}",
        freeze.0, freeze.1, attempt.1, attempt.0
    )
}

#[cfg(test)]
mod tests {
    //! Records written by hand. A list is made of steps, and step `n` happens at `n` milliseconds.

    use std::collections::{BTreeMap, BTreeSet};

    use FreezeClause::{
        AbortBeforeUnfreeze, MergeOrAbort, MergeOrUnfreeze, NamesItsStart, NamesItsVoters,
    };
    use ananke_env::NodeId;
    use bytes::Bytes;

    use super::*;

    /// The range that takes L in, in some lists; L; and R.
    const K: u64 = 2;
    const L: u64 = 4;
    const R: u64 = 7;
    /// Two ranges far from these.
    const P: u64 = 8;
    const Q: u64 = 9;

    type Step = Vec<TraceRecord>;

    fn record(node: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(0),
            decided: Instant::from_nanos(0),
            node: Some(id(node)),
            event,
        }
    }

    fn id(node: u64) -> NodeId {
        NodeId::new(u32::try_from(node).expect("small"))
    }

    fn held(start: &'static [u8], end: &'static [u8], generation: u64, state: RangeState) -> Held {
        Held {
            start: Bytes::from_static(start),
            end: Bytes::from_static(end),
            generation,
            voters: vec![1, 2, 3],
            state,
        }
    }

    fn left(state: RangeState) -> Held {
        held(b"a", b"k", 3, state)
    }

    fn right(state: RangeState) -> Held {
        held(b"k", b"t", 5, state)
    }

    /// L once it has taken R in.
    fn grown() -> Held {
        held(b"a", b"t", 6, RangeState::Live)
    }

    fn merging(begun: u64) -> RangeState {
        RangeState::Merging {
            right: R,
            right_generation: 5,
            begun,
        }
    }

    fn subsumed(begun: u64, index: u64) -> RangeState {
        RangeState::Subsumed {
            into: L,
            into_start: Bytes::from_static(b"a"),
            begun,
            index,
        }
    }

    fn shows(node: u64, range: u64, index: u64, held: Held) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied: index,
                start: held.start,
                end: held.end,
                generation: held.generation,
                voters: held.voters,
                state: held.state,
            },
        )
    }

    fn begins(node: u64, begun: u64) -> Step {
        vec![shows(node, L, begun, left(merging(begun)))]
    }

    fn freezes(node: u64, begun: u64, index: u64) -> Step {
        let event = TraceEvent::RangeSubsumed {
            range: R,
            into: L,
            begun,
            index,
            generation: 5,
            voters: vec![1, 2, 3],
        };
        let frozen = right(subsumed(begun, index));
        vec![record(node, event), shows(node, R, index, frozen)]
    }

    fn abort_of(node: u64, range: u64, right: u64, begun: u64, index: u64) -> TraceRecord {
        let event = TraceEvent::RangeMergeAborted {
            range,
            right,
            begun,
            index,
        };
        record(node, event)
    }

    fn aborts(node: u64, begun: u64, index: u64) -> Step {
        let live = left(RangeState::Live);
        vec![
            abort_of(node, L, R, begun, index),
            shows(node, L, index, live),
        ]
    }

    fn unfreezes(node: u64, begun: u64, subsumed: u64, index: u64) -> Step {
        let event = TraceEvent::RangeUnfrozen {
            range: R,
            from: L,
            begun,
            subsumed,
            index,
        };
        let live = right(RangeState::Live);
        vec![record(node, event), shows(node, R, index, live)]
    }

    fn merge_of(
        node: u64,
        range: u64,
        right: u64,
        begun: u64,
        named: u64,
        index: u64,
    ) -> TraceRecord {
        let event = TraceEvent::RangeMerged {
            range,
            right,
            begun,
            index,
            right_index: named,
            right_generation: 5,
            right_applied: named,
        };
        record(node, event)
    }

    fn merges_in(node: u64, begun: u64, named: u64, index: u64) -> Step {
        vec![
            merge_of(node, L, R, begun, named, index),
            shows(node, L, index, grown()),
        ]
    }

    /// `range` takes `right` in by its attempt at `begun`, on a freeze at `index`.
    fn takes_in(node: u64, range: u64, right: u64, begun: u64, index: u64) -> Step {
        let frozen = TraceEvent::RangeSubsumed {
            range: right,
            into: range,
            begun,
            index,
            generation: 5,
            voters: vec![1, 2, 3],
        };
        let merged = merge_of(node, range, right, begun, index, begun + 3);
        vec![record(node, frozen), merged]
    }

    /// A crash of `node`, and its next start, which states `held` of `range`.
    fn restarts(node: u64, range: u64, index: u64, held: Held) -> Step {
        let closed = TraceEvent::RangesRestated {
            ranges: vec![range],
            run: 1,
            departed: Vec::new(),
        };
        vec![
            record(node, TraceEvent::NodeCrashed { node: id(node) }),
            shows(node, range, index, held),
            record(node, closed),
        ]
    }

    fn accepts(node: u64, range: u64, applied: u64) -> Step {
        let event = TraceEvent::RaftChangeAccepted {
            range,
            voters: vec![1, 2, 4],
            applied,
            term: 1,
        };
        vec![record(node, event)]
    }

    const fn ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    fn at(step: u64) -> Instant {
        Instant::from_nanos(step * 1_000_000)
    }

    fn broken(merges: &Merges) -> Vec<FreezeClause> {
        [AbortBeforeUnfreeze, MergeOrUnfreeze, MergeOrAbort]
            .into_iter()
            .filter(|clause| merges.verdict_of(*clause).is_err())
            .collect()
    }

    fn run(healed: u64, until: u64) -> AfterHeal {
        AfterHeal {
            healed: at(healed),
            until: at(until),
        }
    }

    fn within(merges: &Merges, bound: u64, healed: u64, until: u64) -> bool {
        merges
            .bound_verdict(ms(bound), run(healed, until), |_| true)
            .is_ok()
    }

    /// Everything that a fold says, for a run that ends at `until`.
    fn said(merges: &Merges, until: Instant) -> impl PartialEq + std::fmt::Debug + use<> {
        let healed = at(0);
        (
            merges.verdict(),
            [
                AbortBeforeUnfreeze,
                MergeOrUnfreeze,
                MergeOrAbort,
                NamesItsVoters,
                NamesItsStart,
            ]
            .map(|of| merges.verdict_of(of)),
            merges.change_verdict(),
            merges.bound_verdict(ms(1), AfterHeal { healed, until }, |_| true),
            merges.freezes().copied().collect::<Vec<_>>(),
        )
    }

    /// The fold over a list. It is fed record by record, and after each it has to say what the
    /// fold over the whole list up to there says (D-046).
    fn fold(steps: impl IntoIterator<Item = Step>) -> Merges {
        let mut records = Vec::new();
        for (n, step) in (0..).zip(steps) {
            records.extend(step.into_iter().map(|record| TraceRecord {
                at: at(n),
                decided: at(n),
                ..record
            }));
        }
        let mut fed = Merges::default();
        for (n, record) in records.iter().enumerate() {
            fed.push(record);
            assert_eq!(
                said(&fed, record.at),
                said(&merges(&records[..=n]), record.at),
                "after {} records",
                n + 1
            );
        }
        fed
    }

    #[test]
    fn an_unfreeze_needs_an_abort_of_its_attempt_before_it() {
        let after = |ends: Vec<Step>| {
            let mut steps = vec![begins(1, 10), freezes(2, 10, 20)];
            steps.extend(ends);
            broken(&fold(steps))
        };
        assert_eq!(after(vec![aborts(1, 10, 12), unfreezes(2, 10, 20, 22)]), []);
        // A late copy of `Subsume` freezes R again for the attempt, and the same abort ends that.
        let copy = vec![
            aborts(1, 10, 12),
            unfreezes(2, 10, 20, 22),
            freezes(2, 10, 24),
        ];
        assert_eq!(after([copy, vec![unfreezes(3, 10, 24, 26)]].concat()), []);

        let early = vec![unfreezes(2, 10, 20, 22), aborts(1, 10, 12)];
        assert_eq!(after(early), [AbortBeforeUnfreeze]);
        for other in [
            abort_of(1, L, R, 8, 9),
            abort_of(1, L, K, 10, 12),
            abort_of(1, K, R, 10, 12),
        ] {
            let ends = vec![vec![other], unfreezes(2, 10, 20, 22)];
            assert_eq!(after(ends), [AbortBeforeUnfreeze]);
        }
    }

    #[test]
    fn an_unfreeze_is_judged_by_the_freeze_that_it_ended() {
        // A late copy of the first attempt's `Unfreeze` ends the freeze of the second.
        let mut late = unfreezes(2, 10, 20, 42);
        let steps = |last: Step| {
            let first = [begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12)];
            let second = [unfreezes(2, 10, 20, 22), begins(1, 30), freezes(2, 30, 40)];
            broken(&fold(first.into_iter().chain(second).chain([last])))
        };
        assert_eq!(steps(late.clone()), [AbortBeforeUnfreeze]);
        late.pop();
        assert_eq!(steps(late), []);
    }

    #[test]
    fn an_unfreeze_names_the_attempt_that_froze_the_range() {
        // Both attempts were given up, so either has its abort.
        let after = |named: u64| {
            let first = [begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12)];
            let second = [unfreezes(2, 10, 20, 22), begins(1, 30), freezes(2, 30, 40)];
            let end = [aborts(1, 30, 32), unfreezes(2, named, 40, 42)];
            fold(first.into_iter().chain(second).chain(end))
        };
        assert_eq!(broken(&after(30)), []);
        let other = after(10);
        assert_eq!(broken(&other), [AbortBeforeUnfreeze]);
        let said = other
            .verdict()
            .expect_err("a thaw in another attempt's name");
        assert!(
            said.contains("the one at 30 of range 4 had frozen it"),
            "{said}"
        );
    }

    /// **What a freeze names of its two ranges is asked.** Its record names the voters of the right
    /// range, in any order, and its descriptor the start of the left one. A second replica is asked too,
    /// and so is a record that comes before the other range has shown what it names.
    // D-NNN
    #[test]
    fn a_freeze_names_its_two_ranges_as_they_are() {
        let freeze = |node: u64, names: &[u64], start: &'static [u8]| {
            let mut step = freezes(node, 10, 20);
            for record in &mut step {
                match &mut record.event {
                    TraceEvent::RangeSubsumed { voters, .. } => *voters = names.to_vec(),
                    TraceEvent::RangeDescriptor {
                        state: RangeState::Subsumed { into_start, .. },
                        ..
                    } => *into_start = Bytes::from_static(start),
                    _ => unreachable!("a freeze is these two"),
                }
            }
            step
        };
        let all = &[1, 2, 3][..];
        for (names, start, expected) in [
            (&[3, 1, 2][..], &b"a"[..], None),
            (&[1, 2], b"a", Some(NamesItsVoters)),
            (&[1, 2, 4], b"a", Some(NamesItsVoters)),
            (all, b"b", Some(NamesItsStart)),
        ] {
            let wrong = || freeze(2, names, start);
            for steps in [
                vec![begins(1, 10), wrong()],
                vec![begins(1, 10), freezes(1, 10, 20), wrong()],
                vec![wrong(), begins(1, 10)],
            ] {
                let found = broken(&fold(steps));
                assert_eq!(found, Vec::from_iter(expected), "{names:?} {start:?}");
            }
        }
    }

    #[test]
    fn an_abort_that_a_crash_left_unrecorded_is_read_from_the_next_start() {
        let live = || left(RangeState::Live);
        let then_unfrozen = |shown: Step| {
            let steps = [begins(1, 10), freezes(2, 10, 20), shown];
            broken(&fold(steps.into_iter().chain([unfreezes(2, 10, 20, 22)])))
        };
        assert_eq!(then_unfrozen(restarts(1, L, 12, live())), []);

        // A replica that has not come to the attempt yet; an attempt that still stands; a merge
        // followed by a split where R began, so that only the generation tells; other voters.
        let split_since = held(b"a", b"k", 7, RangeState::Live);
        let moved = Held {
            voters: vec![1, 2, 4],
            ..live()
        };
        for shown in [
            restarts(3, L, 9, live()),
            restarts(1, L, 12, left(merging(10))),
            restarts(1, L, 14, split_since),
            restarts(1, L, 12, moved),
        ] {
            assert_eq!(then_unfrozen(shown), [AbortBeforeUnfreeze]);
        }
        // Only a start states what a crash cut. An apply or an install that shows the same comes
        // after a record of the abort.
        assert_eq!(
            then_unfrozen(vec![shows(1, L, 12, live())]),
            [AbortBeforeUnfreeze]
        );
        let mut started = restarts(1, L, 10, left(merging(10)));
        started.push(shows(1, L, 12, live()));
        assert_eq!(then_unfrozen(started), [AbortBeforeUnfreeze]);
        // L was live all the while: the attempt never was, and nobody gave it up.
        let never = [
            freezes(2, 10, 20),
            restarts(1, L, 12, live()),
            unfreezes(2, 10, 20, 22),
        ];
        assert_eq!(broken(&fold(never)), [AbortBeforeUnfreeze]);
    }

    /// An attempt that was given up, and a second one that merged.
    fn given_up_and_tried_again() -> Vec<Step> {
        vec![
            begins(1, 10),
            freezes(2, 10, 20),
            aborts(1, 10, 12),
            unfreezes(2, 10, 20, 22),
            begins(1, 30),
            freezes(2, 30, 40),
            merges_in(1, 30, 40, 33),
        ]
    }

    #[test]
    fn a_freeze_does_not_end_by_a_merge_and_by_an_unfreeze() {
        assert_eq!(broken(&fold(given_up_and_tried_again())), []);
        // The second attempt merges on the freeze of the first, which had ended.
        let mut stale = given_up_and_tried_again();
        stale[6] = merges_in(1, 30, 20, 33);
        assert_eq!(broken(&fold(stale)), [MergeOrUnfreeze]);
        // The other way round: it takes a freeze that still stands for its own, and the unfreeze
        // of the first attempt comes after the merge.
        let mut stale = given_up_and_tried_again();
        let unfrozen = stale.remove(3);
        stale.truncate(4);
        stale.extend([merges_in(1, 30, 20, 33), unfrozen]);
        assert_eq!(broken(&fold(stale)), [MergeOrUnfreeze]);

        // With no abort, clause 1 sees it too. Either end can be one that only a start states.
        let merged = [merges_in(1, 10, 20, 13), restarts(1, L, 13, grown())];
        let unfrozen = [
            unfreezes(2, 10, 20, 22),
            restarts(2, R, 22, right(RangeState::Live)),
        ];
        for merge in &merged {
            for unfreeze in &unfrozen {
                for ends in [[merge, unfreeze], [unfreeze, merge]] {
                    let steps = [begins(1, 10), freezes(2, 10, 20)];
                    let fold = fold(steps.into_iter().chain(ends.map(Clone::clone)));
                    assert_eq!(broken(&fold), [AbortBeforeUnfreeze, MergeOrUnfreeze]);
                }
            }
        }
    }

    #[test]
    fn an_attempt_does_not_end_by_a_merge_and_by_an_abort() {
        let merged = [merges_in(1, 10, 20, 13), restarts(1, L, 13, grown())];
        let aborted = [
            vec![abort_of(2, L, R, 10, 12)],
            restarts(2, L, 12, left(RangeState::Live)),
        ];
        for merge in &merged {
            for abort in &aborted {
                for ends in [[merge, abort], [abort, merge]] {
                    let one = [begins(1, 10), freezes(2, 10, 20), ends[0].clone()];
                    assert_eq!(broken(&fold(one.clone())), []);
                    let both = fold(one.into_iter().chain([ends[1].clone()]));
                    // A start that shows the merge after one that shows the abort differs from it
                    // by more than one change, and says nothing.
                    let silent = ends == [&aborted[1], &merged[1]];
                    let clauses: &[_] = if silent { &[] } else { &[MergeOrAbort] };
                    assert_eq!(broken(&both), clauses);
                }
            }
        }
    }

    #[test]
    fn each_clause_keeps_its_own_first_violation() {
        // Shape (e)'s run with the rule on aborts broken: R is unfrozen on node 2, and then node 1
        // merges.
        let early = [begins(1, 10), freezes(2, 10, 20), unfreezes(2, 10, 20, 22)];
        let fold = fold(early.into_iter().chain([merges_in(1, 10, 20, 13)]));
        assert_eq!(fold.verdict(), fold.verdict_of(AbortBeforeUnfreeze));
        let second = fold.verdict_of(MergeOrUnfreeze).expect_err("both ends");
        assert!(second.contains("unfrozen and merged"), "{second}");
        assert_eq!(fold.verdict_of(MergeOrAbort), Ok(()));
    }

    #[test]
    fn the_verdict_is_the_violation_that_the_records_show_first() {
        let steps = [
            begins(1, 10),
            freezes(2, 10, 20),
            merges_in(1, 10, 20, 13),
            vec![abort_of(2, L, R, 10, 12)],
            unfreezes(2, 10, 20, 22),
        ];
        let fold = fold(steps);
        assert_eq!(broken(&fold), [MergeOrUnfreeze, MergeOrAbort]);
        assert_eq!(fold.verdict(), fold.verdict_of(MergeOrAbort));
    }

    #[test]
    fn no_change_is_accepted_where_a_range_merges_or_is_frozen() {
        let accepted = |steps: Vec<Step>| fold(steps).change_verdict().is_ok();
        // Node 2 has not come to the attempt, or to the freeze.
        assert!(accepted(vec![begins(1, 10), accepts(2, L, 9)]));
        assert!(!accepted(vec![begins(1, 10), accepts(2, L, 10)]));
        assert!(accepted(vec![freezes(1, 10, 20), accepts(2, R, 19)]));
        assert!(!accepted(vec![freezes(1, 10, 20), accepts(2, R, 20)]));
        // Only a start shows that the range merges.
        let stated = restarts(1, L, 10, left(merging(10)));
        assert!(!accepted(vec![stated, accepts(1, L, 11)]));
        // The attempt is over at 12. Node 1 has shown that it knows, node 2 has not.
        let over = |last: Step| accepted(vec![begins(1, 10), aborts(1, 10, 12), last]);
        assert!(over(accepts(2, L, 12)));
        assert!(over(accepts(1, L, 11)));
        assert!(!over(accepts(2, L, 11)));
    }

    #[test]
    fn a_node_ahead_of_its_core_is_judged_by_what_it_has_shown() {
        let accepted = |steps: Vec<Step>| fold(steps).change_verdict().is_ok();
        // It has shown its own replica merging or frozen, and its core is one entry behind.
        assert!(!accepted(vec![begins(1, 10), accepts(1, L, 9)]));
        assert!(!accepted(vec![freezes(2, 10, 20), accepts(2, R, 19)]));
        // It has shown it live again, after the merge and after the unfreeze.
        let merged = merges_in(1, 10, 20, 13);
        assert!(accepted(vec![begins(1, 10), merged, accepts(1, L, 12)]));
        let unfrozen = unfreezes(2, 10, 20, 22);
        assert!(accepted(vec![
            freezes(2, 10, 20),
            unfrozen,
            accepts(2, R, 21)
        ]));
        // Its core has passed what it showed last, and another node has shown the attempt.
        let before = vec![shows(2, L, 5, left(RangeState::Live))];
        assert!(!accepted(vec![before, begins(1, 10), accepts(2, L, 10)]));
    }

    #[test]
    fn a_freeze_lasts_no_longer_than_the_bound_it_is_given() {
        let frozen_and = |ends: Vec<Step>| {
            let steps = [begins(1, 10), freezes(2, 10, 20)];
            fold(steps.into_iter().chain(ends))
        };
        let live = || right(RangeState::Live);
        // It begins at step 1 and ends at step 3, whichever way, and whether its own record or a
        // start shows the end. A replica that comes to `Subsume` later opens nothing.
        for end in [
            unfreezes(2, 10, 20, 22),
            restarts(2, R, 22, live()),
            merges_in(1, 10, 20, 13),
            restarts(1, L, 13, grown()),
        ] {
            let freeze = frozen_and(vec![Vec::new(), end, freezes(3, 10, 20)]);
            assert!(within(&freeze, 2, 0, 100));
            assert!(!within(&freeze, 1, 0, 100));
            // The last heal came at step 2, or after the end.
            assert!(within(&freeze, 1, 2, 100));
            assert!(!within(&freeze, 0, 2, 100));
            assert!(within(&freeze, 0, 50, 100));
        }
        // One that is still open is asked at the end of the run, also if only a start shows it.
        let stated = restarts(2, R, 20, right(subsumed(10, 20)));
        for open in [frozen_and(vec![]), fold([begins(1, 10), stated])] {
            assert!(within(&open, 3, 0, 4));
            assert!(!within(&open, 2, 0, 4));
            let nobody = open.bound_verdict(ms(2), run(0, 4), |_| false);
            assert_eq!(nobody, Ok(()));
        }
        // A second freeze for one attempt has a time of its own, from step 4.
        let again = vec![
            aborts(1, 10, 12),
            unfreezes(2, 10, 20, 22),
            freezes(2, 10, 24),
        ];
        let again = frozen_and(again);
        assert!(within(&again, 6, 0, 10));
        assert!(!within(&again, 5, 0, 10));
        let lasted = again.freezes().map(|freeze| freeze.lasted(run(0, 10)));
        assert_eq!(lasted.collect::<Vec<_>>(), [ms(2), ms(6)]);
        // A run without a freeze passes any bound, so its caller counts them.
        let none = fold([begins(1, 10)]);
        assert!(within(&none, 0, 0, 100));
        assert_eq!(none.freezes().count(), 0);
    }

    #[test]
    #[should_panic(expected = "the last heal is after the run's end")]
    fn the_bound_is_not_asked_of_a_run_that_ends_before_its_last_heal() {
        // Also where there is no freeze to time.
        within(&fold([begins(1, 10)]), 5, 1000, 2);
    }

    #[test]
    #[should_panic(expected = "the last heal is after the run's end")]
    fn a_freeze_is_not_timed_in_a_run_that_ends_before_its_last_heal() {
        let open = fold([begins(1, 10), freezes(2, 10, 20)]);
        for freeze in open.freezes() {
            assert_eq!(freeze.lasted(run(1000, 2)), ms(0));
        }
    }

    #[test]
    fn a_replica_that_ends_a_freeze_later_does_not_lengthen_it() {
        let first = [begins(1, 10), freezes(2, 10, 20)];
        let unfrozen = [
            aborts(1, 10, 12),
            unfreezes(2, 10, 20, 22),
            unfreezes(3, 10, 20, 22),
        ];
        let merged = [
            Vec::new(),
            merges_in(1, 10, 20, 13),
            merges_in(3, 10, 20, 13),
        ];
        // From step 1 to step 3. The other replica comes to the end at step 4.
        for ends in [unfrozen, merged] {
            let freeze = fold(first.iter().cloned().chain(ends));
            assert_eq!(broken(&freeze), []);
            assert!(within(&freeze, 2, 0, 100));
        }
    }

    #[test]
    fn a_late_unfreeze_does_not_end_the_next_freeze_of_its_range() {
        // Replica 3 comes to the first freeze and its end while the second freeze stands.
        let mut steps = given_up_and_tried_again();
        steps.truncate(6);
        steps.extend([freezes(3, 10, 20), unfreezes(3, 10, 20, 22)]);
        let fold = fold(steps);
        assert_eq!(broken(&fold), []);
        assert!(!within(&fold, 5, 0, 100));
    }

    #[test]
    fn a_merge_ends_no_freeze_of_another_range_s_attempt_at_its_index() {
        let steps = [begins(1, 10), freezes(2, 10, 20), takes_in(1, P, Q, 10, 15)];
        let fold = fold(steps);
        assert_eq!(broken(&fold), []);
        assert!(!within(&fold, 5, 0, 100));
    }

    #[test]
    fn a_merge_that_names_an_index_does_not_exclude_another_range_s_unfreeze_there() {
        // L gives R up. K takes L in by a freeze at 20 of L's log, and then R is unfrozen from
        // its own freeze at 20.
        let given_up = [begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12)];
        let ends = [takes_in(1, K, L, 50, 20), unfreezes(2, 10, 20, 22)];
        assert_eq!(broken(&fold(given_up.into_iter().chain(ends))), []);
    }

    #[test]
    fn an_unfreeze_at_an_index_does_not_exclude_another_range_s_merge_that_names_it() {
        let given_up = [begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12)];
        let ends = [unfreezes(2, 10, 20, 22), takes_in(1, K, L, 50, 20)];
        assert_eq!(broken(&fold(given_up.into_iter().chain(ends))), []);
    }

    #[test]
    fn a_start_goes_on_while_another_node_closes_its_own() {
        let steps = [
            begins(1, 10),
            freezes(2, 10, 20),
            vec![record(1, TraceEvent::NodeCrashed { node: id(1) })],
            restarts(3, L, 11, left(merging(10))),
            // The rest of node 1's start. It states the abort that its crash cut.
            restarts(1, L, 12, left(RangeState::Live)).split_off(1),
            unfreezes(2, 10, 20, 22),
        ];
        assert_eq!(broken(&fold(steps)), []);
    }

    /// The orders of events that the two reviews of the merge's design worked out by hand, each
    /// of which left R frozen or lost a write.
    #[test]
    fn the_orders_of_the_two_reviews_are_judged() {
        let taken_into_k = || vec![merge_of(1, K, L, 50, 15, 60)];
        let cut_short = held(b"a", b"f", 4, RangeState::Live);
        let both: &[_] = &[AbortBeforeUnfreeze, MergeOrUnfreeze];
        let orders: Vec<(&str, Vec<Step>, &[_], bool)> = vec![
            (
                "a leader applies MergeBegin after it took office, and does not resume",
                vec![
                    begins(1, 10),
                    freezes(2, 10, 20),
                    restarts(1, L, 10, left(merging(10))),
                    begins(2, 10),
                ],
                &[],
                true,
            ),
            (
                "the heir of L has no record of the abort",
                vec![
                    begins(1, 10),
                    freezes(2, 10, 20),
                    aborts(1, 10, 12),
                    taken_into_k(),
                ],
                &[],
                true,
            ),
            (
                "R's leader asks once, before the abort, and the coordinator fails after it",
                vec![begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12)],
                &[],
                true,
            ),
            (
                "Subsume is sent for an attempt that never was: L was split first",
                vec![freezes(2, 10, 20), vec![shows(1, L, 9, cut_short.clone())]],
                &[],
                true,
            ),
            (
                "and somebody takes the live L for an abort",
                vec![
                    freezes(2, 10, 20),
                    restarts(1, L, 11, cut_short),
                    unfreezes(2, 10, 20, 22),
                ],
                &[AbortBeforeUnfreeze],
                false,
            ),
            (
                "a late copy of Subsume freezes R again, and nobody asks",
                vec![
                    begins(1, 10),
                    freezes(2, 10, 20),
                    aborts(1, 10, 12),
                    unfreezes(2, 10, 20, 22),
                    freezes(2, 10, 24),
                ],
                &[],
                true,
            ),
            (
                "the heir answers with an abort of its own attempt at the same index",
                vec![
                    vec![abort_of(1, K, L, 10, 12)],
                    begins(1, 10),
                    freezes(2, 10, 20),
                    merges_in(1, 10, 20, 13),
                    taken_into_k(),
                    unfreezes(2, 10, 20, 22),
                ],
                both,
                false,
            ),
            (
                "the merge won, and an abort that applied as nothing is taken for one",
                vec![
                    begins(1, 10),
                    freezes(2, 10, 20),
                    merges_in(1, 10, 20, 13),
                    unfreezes(2, 10, 20, 22),
                ],
                both,
                false,
            ),
            (
                "not seen here: node 3 keeps a frozen R that the merge left behind",
                vec![
                    begins(1, 10),
                    freezes(3, 10, 20),
                    merges_in(1, 10, 20, 13),
                    restarts(3, R, 20, right(subsumed(10, 20))),
                ],
                &[],
                false,
            ),
        ];
        for (order, steps, clauses, stays_frozen) in orders {
            let fold = fold(steps);
            assert_eq!(broken(&fold), clauses, "{order}");
            assert_eq!(within(&fold, 5, 0, 50), !stays_frozen, "{order}");
        }
    }

    /// How the fold found the ends of attempts and freezes before D-255: by a walk over all that
    /// it had seen. What a freeze names of its two ranges is asked in the same way.
    // D-255, D-NNN
    #[derive(Default)]
    struct Walks {
        merged: BTreeMap<Attempt, (u64, BTreeSet<u64>)>,
        unfrozen: BTreeMap<Freeze, Attempt>,
        /// The voters that the records of freezes named, the starts that frozen ranges named, and every
        /// descriptor with its range and index, all as they came.
        voters: Vec<(Freeze, Vec<u64>)>,
        starts: Vec<(Attempt, u64, Bytes)>,
        shown: Vec<((u64, u64), Held)>,
        /// The aborts, the freezes and the violations.
        said: Merges,
    }

    impl Walks {
        fn abort(&mut self, attempt: Attempt, right: u64) {
            if self.merged.contains_key(&attempt) {
                self.said.fail(MergeOrAbort, both_ends(attempt, right));
            }
            self.said.aborted.entry(attempt).or_insert(right);
        }

        fn unfreeze(&mut self, freeze: Freeze, attempt: Attempt, at: Instant) {
            let all = self.said.freezes.values();
            let shown = all.filter(|frozen| (frozen.range, frozen.index) == freeze);
            let froze = shown.map(|frozen| (frozen.into, frozen.begun)).next();
            if let Some(froze) = froze.filter(|froze| *froze != attempt) {
                let what = unfrozen_for_another(freeze, attempt, froze);
                self.said.fail(AbortBeforeUnfreeze, what);
            }
            if self.said.aborted.get(&attempt) != Some(&freeze.0) {
                let what = format!(
                    "a freeze ends by its merge or its abort: range {} was unfrozen from its \
                     freeze at {} with no abort before it of the attempt at {} of range {}",
                    freeze.0, freeze.1, attempt.1, attempt.0
                );
                self.said.fail(AbortBeforeUnfreeze, what);
            }
            let merged = self.merged.iter().any(|(of, (right, named))| {
                *right == freeze.0 && (*of == attempt || named.contains(&freeze.1))
            });
            if merged {
                let what = merged_and_unfrozen(freeze, attempt);
                self.said.fail(MergeOrUnfreeze, what);
            }
            self.unfrozen.entry(freeze).or_insert(attempt);
            self.end(at, |frozen| (frozen.range, frozen.index) == freeze);
        }

        fn merge(&mut self, attempt: Attempt, right: u64, named: Option<u64>, at: Instant) {
            if self.said.aborted.contains_key(&attempt) {
                self.said.fail(MergeOrAbort, both_ends(attempt, right));
            }
            let unfrozen = self.unfrozen.iter().find(|((range, index), of)| {
                *range == right && (**of == attempt || Some(*index) == named)
            });
            if let Some((&freeze, _)) = unfrozen {
                let what = merged_and_unfrozen(freeze, attempt);
                self.said.fail(MergeOrUnfreeze, what);
            }
            let none = (right, BTreeSet::new());
            let (_, names) = self.merged.entry(attempt).or_insert(none);
            names.extend(named);
            self.end(at, |frozen| (frozen.into, frozen.begun) == attempt);
        }

        /// Asks all that was ever named against the first descriptor of the range that it speaks of.
        fn names(&mut self) {
            let first = |place| {
                let mut all = self.shown.iter();
                all.find(|(of, _)| *of == place).map(|(_, held)| held)
            };
            for (freeze, named) in &self.voters {
                let Some(wrote) = first(*freeze) else {
                    continue;
                };
                if !(named.iter().all(|voter| wrote.voters.contains(voter))
                    && wrote.voters.iter().all(|voter| named.contains(voter)))
                {
                    let has = in_order(&wrote.voters);
                    let what = other_voters(*freeze, &in_order(named), &has);
                    self.said.fail(NamesItsVoters, what);
                }
            }
            for (attempt, right, named) in &self.starts {
                if let Some(left) = first(*attempt).filter(|left| left.start != *named) {
                    let what = other_start(*attempt, &left.start, *right, named);
                    self.said.fail(NamesItsStart, what);
                }
            }
        }

        fn end(&mut self, at: Instant, which: impl Fn(&Frozen) -> bool) {
            let all = self.said.freezes.values_mut();
            for frozen in all.filter(|frozen| which(frozen)) {
                frozen.ended.get_or_insert(at);
            }
        }
    }

    // D-255
    #[test]
    fn the_ends_are_those_that_a_walk_over_everything_finds() {
        let mut seen = BTreeSet::new();
        for seed in 1..=1000 {
            let mut state: u64 = seed;
            let mut draw = |below: u64| {
                state = state
                    .wrapping_mul(0x5851_f42d_4c95_7f2d)
                    .wrapping_add(0x1405_7b7e_f767_814f);
                (state >> 33) % below
            };
            let (mut fold, mut walks) = (Merges::default(), Walks::default());
            for step in 0..42 {
                let (attempt, freeze) = ((draw(2), draw(3)), (draw(2), draw(3)));
                match draw(7) {
                    0 => {
                        fold.freeze(freeze, attempt, at(step));
                        walks.said.freeze(freeze, attempt, at(step));
                    }
                    1 => {
                        fold.abort(attempt, freeze.0);
                        walks.abort(attempt, freeze.0);
                    }
                    2 => {
                        fold.unfreeze(freeze, attempt, at(step));
                        walks.unfreeze(freeze, attempt, at(step));
                    }
                    3 => {
                        let named = (draw(4) > 0).then_some(freeze.1);
                        fold.merge(attempt, freeze.0, named, at(step));
                        walks.merge(attempt, freeze.0, named, at(step));
                    }
                    // One in eight names others than all the rest do. D-NNN
                    4 => {
                        let named = match draw(8) {
                            0 => &[1, 2][..],
                            1 => &[3, 1, 2],
                            _ => &[1, 2, 3],
                        };
                        fold.names_voters(freeze, in_order(named));
                        walks.voters.push((freeze, named.to_vec()));
                    }
                    5 => {
                        let named = Bytes::from_static(if draw(8) == 0 { b"b" } else { b"a" });
                        fold.names_start(attempt, freeze.0, named.clone());
                        walks.starts.push((attempt, freeze.0, named));
                    }
                    _ => {
                        let mut held = left(RangeState::Live);
                        if draw(8) == 0 {
                            held.voters.push(4);
                        }
                        if draw(8) == 0 {
                            held.start = Bytes::from_static(b"b");
                        }
                        fold.show(freeze, held.clone());
                        walks.shown.push((freeze, held));
                    }
                }
                walks.names();
                assert_eq!(
                    said(&fold, at(step)),
                    said(&walks.said, at(step)),
                    "seed {seed}, step {step}"
                );
            }
            seen.insert(broken(&fold));
        }
        let ends = vec![AbortBeforeUnfreeze, MergeOrUnfreeze, MergeOrAbort];
        assert!(seen.contains(&ends));
        for names in [
            &[NamesItsVoters][..],
            &[NamesItsStart],
            &[NamesItsVoters, NamesItsStart],
        ] {
            assert!(seen.contains(&[&ends[..], names].concat()), "{names:?}");
        }
    }
}

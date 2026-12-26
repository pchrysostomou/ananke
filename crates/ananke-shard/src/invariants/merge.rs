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
// D-NNN

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeState, TraceEvent};

use super::Held;

/// An attempt at a merge: the range on the left, and the index of `MergeBegin` in its log. The
/// index alone names none, since each range has a log of its own.
type Attempt = (u64, u64);

/// A freeze: the range on the right, and the index of `Subsume` in its log. A late copy of
/// `Subsume` can freeze a range a second time for one attempt.
type Freeze = (u64, u64);

/// The clauses of check 12. Each keeps its own first violation (D-191).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FreezeClause {
    /// A range is unfrozen only after an abort of the attempt that froze it.
    AbortBeforeUnfreeze,
    /// One freeze does not end by a merge and by an unfreeze.
    MergeOrUnfreeze,
    /// One attempt does not end by a merge and by an abort.
    MergeOrAbort,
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
    /// How long the range stayed frozen after `healed`, the run's last heal: to the end of the
    /// freeze, or to `until`, the end of the run, for one that is still open.
    #[must_use]
    pub fn lasted(&self, healed: Instant, until: Instant) -> Duration {
        self.ended
            .unwrap_or(until)
            .checked_duration_since(self.since.max(healed))
            .unwrap_or_default()
    }
}

/// The checks of a merge as one fold.
#[derive(Clone, Debug, Default)]
pub struct Merges {
    /// Every descriptor that the trace has shown, by range and applied index, whether an apply,
    /// an install or a start showed it.
    shown: BTreeMap<u64, BTreeMap<u64, Held>>,
    /// The applied index of the last descriptor that a node showed of its replica, by (node,
    /// range).
    own: BTreeMap<(u64, u64), u64>,
    /// The nodes that crashed and have not closed the restatement of their next start.
    starting: BTreeSet<u64>,
    /// The attempts that an abort ended, each with its right range.
    aborted: BTreeMap<Attempt, u64>,
    /// The attempts that a merge ended, each with its right range and the freezes it was seen to
    /// name.
    merged: BTreeMap<Attempt, (u64, BTreeSet<u64>)>,
    /// The freezes that an unfreeze ended, each with its attempt.
    unfrozen: BTreeMap<Freeze, Attempt>,
    freezes: BTreeMap<Freeze, Frozen>,
    first: Option<String>,
    broken: BTreeMap<FreezeClause, String>,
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
                ..
            } => self.freeze((*range, *index), (*into, *begun), record.at),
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
            ..
        } = held.state
        {
            self.freeze((range, f), (into, begun), at);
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
        self.shown
            .entry(range)
            .or_default()
            .entry(index)
            .or_insert(held);
    }

    fn fail(&mut self, clause: FreezeClause, what: String) {
        self.first.get_or_insert_with(|| what.clone());
        self.broken.entry(clause).or_insert(what);
    }

    /// The first record of a freeze opens it. One that comes after its end opens nothing: a
    /// replica that lags applies the same `Subsume` later.
    fn freeze(&mut self, freeze: Freeze, attempt: Attempt, at: Instant) {
        self.freezes.entry(freeze).or_insert(Frozen {
            range: freeze.0,
            into: attempt.0,
            begun: attempt.1,
            index: freeze.1,
            since: at,
            ended: None,
        });
    }

    fn abort(&mut self, attempt: Attempt, right: u64) {
        if self.merged.contains_key(&attempt) {
            self.fail(FreezeClause::MergeOrAbort, both_ends(attempt, right));
        }
        self.aborted.entry(attempt).or_insert(right);
    }

    fn unfreeze(&mut self, freeze: Freeze, attempt: Attempt, at: Instant) {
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
        let merged = self.merged.iter().any(|(of, (right, named))| {
            *right == freeze.0 && (*of == attempt || named.contains(&freeze.1))
        });
        if merged {
            self.fail(
                FreezeClause::MergeOrUnfreeze,
                merged_and_unfrozen(freeze, attempt),
            );
        }
        self.unfrozen.entry(freeze).or_insert(attempt);
        self.end(at, |frozen| (frozen.range, frozen.index) == freeze);
    }

    /// A merge of `attempt`, which names the freeze at `named` in its own record. A descriptor
    /// that shows the merge names none.
    fn merge(&mut self, attempt: Attempt, right: u64, named: Option<u64>, at: Instant) {
        if self.aborted.contains_key(&attempt) {
            self.fail(FreezeClause::MergeOrAbort, both_ends(attempt, right));
        }
        let unfrozen = self.unfrozen.iter().find(|((range, index), of)| {
            *range == right && (**of == attempt || Some(*index) == named)
        });
        if let Some((&freeze, _)) = unfrozen {
            self.fail(
                FreezeClause::MergeOrUnfreeze,
                merged_and_unfrozen(freeze, attempt),
            );
        }
        let (_, names) = self
            .merged
            .entry(attempt)
            .or_insert((right, BTreeSet::new()));
        names.extend(named);
        self.end(at, |frozen| (frozen.into, frozen.begun) == attempt);
    }

    fn end(&mut self, at: Instant, which: impl Fn(&Frozen) -> bool) {
        for frozen in self.freezes.values_mut().filter(|frozen| which(frozen)) {
            frozen.ended.get_or_insert(at);
        }
    }

    /// Check 22's clause. The core learns of an apply after the node has traced it, so a node
    /// can take a change for a range that it has shown live while its core still names the index
    /// below. Such a change is not one on a merging range.
    fn accept(&mut self, node: Option<u64>, range: u64, applied: u64) {
        let held_up = |index: u64| {
            self.shown
                .get(&range)
                .and_then(|shown| shown.range(..=index).next_back())
                .map(|(_, held)| &held.state)
                .filter(|state| **state != RangeState::Live)
        };
        let own = node.and_then(|node| self.own.get(&(node, range)));
        let ahead = own.map_or(applied, |own| applied.max(*own));
        if let (Some(state), Some(_)) = (held_up(applied), held_up(ahead)) {
            let what = format!(
                "membership change on a merging or frozen range: node {node:?} accepted a change \
                 of range {range} at applied index {applied}, where the range is {state:?}"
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
    /// freeze and `healed`, the run's last heal. `until` is the end of the run. A freeze that is
    /// open there breaks the bound only if the bound has passed. The caller measures the bound
    /// (Q39), and leaves out a range that has no majority of replicas able to vote.
    ///
    /// # Errors
    ///
    /// The first freeze, by range and index, that lasted longer.
    pub fn bound_verdict(
        &self,
        bound: Duration,
        healed: Instant,
        until: Instant,
        asked: impl Fn(&Frozen) -> bool,
    ) -> Result<(), String> {
        let over = |frozen: &&Frozen| asked(frozen) && frozen.lasted(healed, until) > bound;
        self.freezes().find(over).map_or(Ok(()), |frozen| {
            Err(format!(
                "a frozen range is merged or unfrozen within {bound:?}: {frozen:?} lasted {:?}",
                frozen.lasted(healed, until)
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

fn both_ends(attempt: Attempt, right: u64) -> String {
    format!(
        "one end of an attempt: the attempt at {} of range {} on range {right} was merged and \
         aborted",
        attempt.1, attempt.0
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

    use FreezeClause::{AbortBeforeUnfreeze, MergeOrAbort, MergeOrUnfreeze};
    use ananke_env::NodeId;
    use bytes::Bytes;

    use super::*;

    /// The range that takes L in, in some lists; L; and R.
    const K: u64 = 2;
    const L: u64 = 4;
    const R: u64 = 7;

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

    fn within(merges: &Merges, bound: u64, healed: u64, until: u64) -> bool {
        merges
            .bound_verdict(ms(bound), at(healed), at(until), |_| true)
            .is_ok()
    }

    /// Everything that a fold says, for a run that ends at `until`.
    fn said(merges: &Merges, until: Instant) -> impl PartialEq + std::fmt::Debug + use<> {
        (
            merges.verdict(),
            [AbortBeforeUnfreeze, MergeOrUnfreeze, MergeOrAbort].map(|of| merges.verdict_of(of)),
            merges.change_verdict(),
            merges.bound_verdict(ms(1), at(0), until, |_| true),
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
            let nobody = open.bound_verdict(ms(2), at(0), at(4), |_| false);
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
        let lasted = again.freezes().map(|freeze| freeze.lasted(at(0), at(10)));
        assert_eq!(lasted.collect::<Vec<_>>(), [ms(2), ms(6)]);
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

    // ---- rm3a: the reviewer's lists ----

    fn rm3a_left(generation: u64, voters: &[u64], state: RangeState) -> Held {
        Held { voters: voters.to_vec(), ..held(b"a", b"k", generation, state) }
    }

    /// Correct orders. None may fail.
    #[test]
    fn rm3a_correct_orders_pass() {
        let live = || left(RangeState::Live);
        let moved = |state| rm3a_left(4, &[1, 2, 4], state);
        let orders: Vec<(&str, Vec<Step>)> = vec![
            ("a change that was in flight ends while L merges, and the abort is cut", vec![
                begins(1, 10), freezes(2, 10, 20), vec![shows(1, L, 12, moved(merging(10)))],
                restarts(1, L, 14, moved(RangeState::Live)), unfreezes(2, 10, 20, 22),
            ]),
            ("the same, and that change is cut too", vec![
                begins(1, 10), freezes(2, 10, 20), restarts(2, L, 12, moved(merging(10))),
                restarts(1, L, 14, moved(RangeState::Live)), unfreezes(2, 10, 20, 22),
            ]),
            ("two nodes start at once, and the other one closes first", vec![
                begins(1, 10), freezes(2, 10, 20),
                vec![record(1, TraceEvent::NodeCrashed { node: id(1) })],
                restarts(3, L, 11, left(merging(10))),
                restarts(1, L, 12, live())[1..].to_vec(), unfreezes(2, 10, 20, 22),
            ]),
            ("a replica of R that lags comes to the first unfreeze after the second merge", {
                let mut steps = given_up_and_tried_again();
                steps.extend([freezes(3, 10, 20), unfreezes(3, 10, 20, 22), freezes(3, 30, 40)]);
                steps
            }),
            ("K takes in L by a freeze at the index at which R was unfrozen", vec![
                begins(1, 10), freezes(2, 10, 20), aborts(1, 10, 12), unfreezes(2, 10, 20, 22),
                vec![merge_of(1, K, L, 50, 20, 60)], unfreezes(3, 10, 20, 22),
                vec![merge_of(2, K, L, 50, 20, 60)],
            ]),
        ];
        for (order, steps) in orders {
            assert_eq!(broken(&fold(steps)), [], "{order}");
        }
        // The node is ahead of its core: after the merge, and after the unfreeze.
        let accepted = |steps: Vec<Step>| fold(steps).change_verdict().is_ok();
        assert!(accepted(vec![begins(1, 10), merges_in(1, 10, 20, 13), accepts(1, L, 12)]));
        assert!(accepted(vec![freezes(2, 10, 20), unfreezes(2, 10, 20, 22), accepts(2, R, 21)]));
    }

    /// What passes, though the trace itself speaks against it.
    #[test]
    fn rm3a_wrong_orders_that_pass() {
        // Node 1 loses L's state at a start. R is unfrozen on its word, and then node 2, which is
        // further on, still shows L in the attempt.
        let lost = [begins(1, 10), freezes(2, 10, 20), restarts(1, L, 12, left(RangeState::Live)),
            unfreezes(2, 10, 20, 22), restarts(2, L, 14, left(merging(10)))];
        assert_eq!(broken(&fold(lost)), []);
        // Node 1 has shown its own L merging, and then takes a change by a core one entry behind.
        assert!(fold([begins(1, 10), accepts(1, L, 9)]).change_verdict().is_ok());
        assert!(fold([freezes(2, 10, 20), accepts(2, R, 19)]).change_verdict().is_ok());
        // The two instants the wrong way round: a freeze that never ends passes any bound.
        let open = fold([begins(1, 10), freezes(2, 10, 20)]);
        assert!(!within(&open, 5, 2, 1000));
        assert!(within(&open, 5, 1000, 2));
        assert!(within(&fold([begins(1, 10)]), 0, 0, 1000), "no freeze at all");
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum E { Put, Begin(u64, u64, u8), Subsume(u64, u64, u64), Merge(u64, u64, u64), Abort(u64, u64), Unfreeze(u64, u64, u64), Change, Split }

    #[derive(Clone)]
    struct Rep { applied: u64, core: u64, held: Held, aborts: BTreeSet<Attempt> }

    struct World { seed: u64, logs: BTreeMap<u64, Vec<E>>, nodes: Vec<(bool, BTreeMap<u64, Rep>)>, out: Vec<TraceRecord>, late: Vec<(u64, E)>,
        cut: Vec<Vec<Freeze>>, ended: BTreeSet<Freeze>, durable: BTreeSet<Attempt>, fault: u8, wrong: u64, counts: [u64; 6] }

    impl World {
        fn roll(&mut self, n: u64) -> u64 {
            self.seed ^= self.seed << 13; self.seed ^= self.seed >> 7; self.seed ^= self.seed << 17;
            (self.seed >> 11) % n
        }
        fn new(seed: u64, fault: u8) -> Self {
            let ends: [(u64, &[u8], &[u8], u64); 4] = [(2, b"A", b"a", 2), (4, b"a", b"k", 3), (7, b"k", b"t", 5), (9, b"t", b"z", 1)];
            let reps: BTreeMap<_, _> = ends.iter().map(|&(r, start, end, generation)| {
                let held = Held { start: Bytes::from_static(start), end: Bytes::from_static(end), generation, voters: vec![1, 2, 3], state: RangeState::Live };
                (r, Rep { applied: 0, core: 0, held, aborts: BTreeSet::new() })
            }).collect();
            World { seed: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1, logs: ends.iter().map(|e| (e.0, vec![])).collect(), nodes: vec![(true, reps); 3], out: vec![], late: vec![], cut: vec![vec![]; 3], ended: BTreeSet::new(), durable: BTreeSet::new(), fault, wrong: 0, counts: [0; 6] }
        }
        fn apply(&mut self, n: usize, r: u64) {
            let Some(rep) = self.nodes[n].1.get(&r).cloned() else { return };
            let Some(&e) = self.logs[&r].get(rep.applied as usize) else { return };
            let (at, node, mut new) = (rep.applied + 1, n as u64 + 1, rep.clone());
            (new.applied, new.core) = (at, rep.applied);
            let (mut records, mut ends) = (vec![], vec![]);
            let (mut born, mut gone) = (None, None);
            let begun_of = |state: &RangeState| if let RangeState::Merging { begun, .. } = state { Some(*begun) } else { None };
            match e {
                E::Put => {}
                E::Begin(right, right_generation, boundary) => if new.held.state == RangeState::Live && new.held.end[0] == boundary {
                    new.held.state = RangeState::Merging { right, right_generation, begun: at };
                },
                E::Subsume(into, begun, generation) => if new.held.state == RangeState::Live && new.held.generation == generation {
                    new.held.state = RangeState::Subsumed { into, into_start: Bytes::new(), begun, index: at };
                    records.push(record(node, TraceEvent::RangeSubsumed { range: r, into, begun, index: at, generation, voters: vec![1, 2, 3] }));
                },
                E::Merge(right, begun, f) => if begun_of(&new.held.state) == Some(begun) {
                    let Some(other) = self.nodes[n].1.get(&right).filter(|o| matches!(o.held.state, RangeState::Subsumed { into, index, .. } if into == r && index == f)) else { return };
                    let RangeState::Merging { right_generation: generation, .. } = new.held.state else { return };
                    new.held = Held { end: other.held.end.clone(), generation: new.held.generation.max(generation) + 1, state: RangeState::Live, ..new.held };
                    new.aborts.extend(&other.aborts);
                    records.push(merge_of(node, r, right, begun, f, at));
                    ends.push((right, f)); gone = Some(right); self.counts[0] += 1;
                },
                E::Abort(right, begun) => if begun_of(&new.held.state) == Some(begun) {
                    new.held.state = RangeState::Live; new.aborts.insert((r, begun));
                    records.push(abort_of(node, r, right, begun, at)); self.durable.insert((r, begun)); self.counts[1] += 1;
                },
                E::Unfreeze(from, begun, f) => if matches!(new.held.state, RangeState::Subsumed { into, index, .. } if into == from && index == f) {
                    new.held.state = RangeState::Live; ends.push((r, f)); self.counts[2] += 1;
                    if !self.durable.contains(&(from, begun)) { self.wrong += 1; }
                    records.push(record(node, TraceEvent::RangeUnfrozen { range: r, from, begun, subsumed: f, index: at }));
                },
                E::Change => { new.held.generation += 1; new.held.voters.reverse(); }
                E::Split => if new.held.state == RangeState::Live && new.held.end.len() == 1 && new.held.end[0] - new.held.start[0] > 5 {
                    let (cut, id) = (Bytes::from(vec![new.held.end[0] - 4]), r * 1000 + at);
                    let generation = new.held.generation + 1;
                    let right = Held { start: cut.clone(), generation, state: RangeState::Live, ..new.held.clone() };
                    new.held = Held { end: cut, generation, ..new.held };
                    born = Some((id, Rep { applied: 0, core: 0, held: right, aborts: BTreeSet::new() })); self.logs.entry(id).or_default();
                },
            }
            if new.held != rep.held { records.push(shows(node, r, at, new.held.clone())); }
            if let Some(gone) = gone { self.nodes[n].1.remove(&gone); }
            if let Some((id, right)) = born { self.nodes[n].1.entry(id).or_insert(right); }
            self.nodes[n].1.insert(r, new);
            self.land(n, records, ends);
        }
        /// The batch is durable. A crash can come before its records.
        fn land(&mut self, n: usize, records: Vec<TraceRecord>, ends: Vec<Freeze>) {
            if !records.is_empty() && self.roll(5) == 0 {
                self.cut[n].extend(ends); self.crash(n); self.counts[3] += 1;
            } else { self.out.extend(records); self.ended.extend(ends); }
        }
        fn crash(&mut self, n: usize) {
            self.nodes[n].0 = false;
            self.out.push(record(n as u64 + 1, TraceEvent::NodeCrashed { node: id(n as u64 + 1) }));
        }
        fn start(&mut self, n: usize) {
            for (r, rep) in &mut self.nodes[n].1 { rep.core = rep.applied; self.out.push(shows(n as u64 + 1, *r, rep.applied, rep.held.clone())); }
            let ends = std::mem::take(&mut self.cut[n]); self.ended.extend(ends);
            if self.roll(6) == 0 { return self.crash(n); }
            self.nodes[n].0 = true;
            self.out.push(record(n as u64 + 1, TraceEvent::RangesRestated { ranges: vec![], run: 1, departed: vec![] }));
        }
        fn append(&mut self, r: u64, e: E) { self.logs.entry(r).or_default().push(e); if self.roll(4) == 0 { self.late.push((r, e)); } }
        fn install(&mut self, n: usize, r: u64) {
            let from = self.roll(3) as usize;
            let Some(new) = self.nodes[from].1.get(&r).cloned().filter(|_| self.nodes[from].0) else { return };
            if self.nodes[n].1.get(&r).is_none_or(|own| own.applied >= new.applied) { return }
            let gone: Vec<_> = self.nodes[n].1.iter().filter(|(o, rep)| **o != r && rep.held.start >= new.held.start && rep.held.start < new.held.end).map(|(o, _)| *o).collect();
            for o in gone { self.nodes[n].1.remove(&o); }
            let shown = shows(n as u64 + 1, r, new.applied, new.held.clone());
            self.nodes[n].1.insert(r, new); self.counts[4] += 1;
            self.land(n, vec![shown], vec![]);
        }
        fn propose(&mut self, n: usize, r: u64) {
            let Some(rep) = self.nodes[n].1.get(&r).cloned() else { return };
            let begins_above = self.logs[&r][rep.applied as usize..].iter().any(|e| matches!(e, E::Begin(..)));
            if self.fault == 2 && rep.held.state != RangeState::Live && self.roll(4) == 0 {
                self.wrong += 1; self.out.extend(accepts(n as u64 + 1, r, rep.core)); return;
            }
            match &rep.held.state {
                RangeState::Live => match self.roll(6) {
                    0 | 1 => if let Some((right, o)) = self.nodes[n].1.iter().find(|(_, o)| o.held.start == rep.held.end && o.held.state == RangeState::Live && o.held.voters == rep.held.voters) { let e = E::Begin(*right, o.held.generation, o.held.start[0]); self.append(r, e); },
                    2 => if !begins_above {
                        self.out.extend(accepts(n as u64 + 1, r, rep.core)); self.counts[5] += 1;
                        if self.roll(2) == 0 { self.logs.get_mut(&r).expect("log").push(E::Change); }
                    },
                    3 => self.append(r, E::Split),
                    _ => self.append(r, E::Put),
                },
                &RangeState::Merging { right, right_generation, begun } => match self.roll(4) {
                    0 | 1 => {
                        let f: BTreeSet<_> = self.nodes.iter().map(|(up, reps)| reps.get(&right).filter(|o| *up && o.held.generation == right_generation && o.held.voters == rep.held.voters).and_then(|o| match o.held.state { RangeState::Subsumed { into, begun: h, index, .. } if (into, h) == (r, begun) => Some(index), _ => None })).collect();
                        match f.into_iter().collect::<Vec<_>>()[..] { [Some(f)] => self.append(r, E::Merge(right, begun, f)), _ => self.append(right, E::Subsume(r, begun, right_generation)) }
                    },
                    2 => self.append(r, E::Abort(right, begun)),
                    _ => self.append(r, E::Put),
                },
                &RangeState::Subsumed { into, begun, index, .. } => {
                    let recorded = self.nodes.iter().any(|(up, reps)| *up && reps.values().any(|o| o.aborts.contains(&(into, begun))));
                    let early = self.fault == 1 && self.logs[&into].iter().any(|e| matches!(e, E::Abort(_, h) if *h == begun));
                    if recorded || early { self.append(r, E::Unfreeze(into, begun, index)); }
                }
                _ => {}
            }
        }
        fn run(mut self) -> Self {
            for _ in 0..400 {
                let n = self.roll(3) as usize;
                if !self.nodes[n].0 { if self.roll(3) == 0 { self.start(n); } continue; }
                let held: Vec<u64> = self.nodes[n].1.keys().copied().collect();
                let r = held[self.roll(held.len() as u64) as usize];
                match self.roll(24) {
                    0 => self.crash(n),
                    1 => self.install(n, r),
                    2..=6 => self.propose(n, r),
                    7 => if !self.late.is_empty() { let at = self.roll(self.late.len() as u64) as usize; let (r, e) = self.late.swap_remove(at); self.append(r, e); },
                    8..=11 => if let Some(rep) = self.nodes[n].1.get_mut(&r) { rep.core = rep.applied; },
                    _ => { if let Some(rep) = self.nodes[n].1.get_mut(&r) { rep.core = rep.applied; } self.apply(n, r); }
                }
            }
            self
        }
    }

    /// The accepting node's own last descriptor, or the one at its core's index if that is later.
    fn rm3a_stricter(records: &[TraceRecord]) -> bool {
        let mut fed = Merges::default();
        records.iter().any(|record| {
            fed.push(record);
            let TraceEvent::RaftChangeAccepted { range, applied, .. } = &record.event else { return false };
            let own = record.node.and_then(|node| fed.own.get(&(u64::from(node.get()), *range))).copied().unwrap_or(0);
            fed.shown.get(range).and_then(|shown| shown.range(..=own.max(*applied)).next_back()).is_some_and(|(_, held)| held.state != RangeState::Live)
        })
    }

    #[test]
    fn rm3a_random_histories() {
        let mut counts = [0; 6];
        for seed in 1..=30_000 {
            let world = World::new(seed, 0).run();
            let fold = merges(&world.out);
            assert_eq!((fold.verdict(), fold.change_verdict()), (Ok(()), Ok(())), "seed {seed}");
            assert!(!rm3a_stricter(&world.out), "the stricter clause of check 22 fails seed {seed}");
            let ended: BTreeSet<Freeze> = fold.freezes().filter(|f| f.ended.is_some()).map(|f| (f.range, f.index)).collect();
            assert_eq!(ended, world.ended, "seed {seed}");
            for (sum, one) in counts.iter_mut().zip(world.counts) { *sum += one; }
        }
        eprintln!("RM3A correct: merges, aborts, unfreezes, cut records, installs, accepted changes: {counts:?}");
        for fault in [1, 2] {
            let (mut wrong, mut caught, mut stricter, mut extra) = (0, 0, 0, 0);
            for seed in 1..=10_000 {
                let world = World::new(seed, fault).run();
                let fold = merges(&world.out);
                let named = if fault == 1 { fold.verdict_of(AbortBeforeUnfreeze).is_err() } else { fold.change_verdict().is_err() };
                wrong += u64::from(world.wrong > 0); caught += u64::from(named && world.wrong > 0); extra += u64::from(named && world.wrong == 0);
                stricter += u64::from(rm3a_stricter(&world.out) && world.wrong > 0);
            }
            eprintln!("RM3A fault {fault}: histories with a wrong deed {wrong}, named {caught}, named without one {extra}, by the stricter clause {stricter}");
        }
    }
}

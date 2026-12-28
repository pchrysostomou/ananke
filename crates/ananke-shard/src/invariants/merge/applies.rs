//! Check 11: a merge applies only where its preconditions hold (SHARD.md §8).
//!
//! The left range L takes its right neighbour R in with one entry of its own log, `Merge`. That entry
//! rests on a freeze: an entry `Subsume` in R's log at an index `f`, after which R changes no more.
//! Every replica of L that takes R in traces a [`TraceEvent::RangeMerged`]. The fold asks five things
//! of each ([`Precondition`]).
//!
//! A replica of L whose node lacks R stands still before the entry, and says so with a
//! [`TraceEvent::RangeMergeStalled`]. The fold asks whether it was right to: a node that has R frozen by this
//! attempt, and has applied it as far as the freeze, may not stand still.
//!
//! It asks them of the trace and not of the entry. The entry carries what the coordinator believed, and a
//! coordinator that is wrong writes an entry that agrees with itself.
//!
//! What the trace does not say yet is asked again as the run goes on ([`Applies::open`]): a node can fail
//! between an apply and its record, and then a later record has the value.
// D-267

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeState, TraceEvent};
use ananke_raft::steps::Map;

use crate::invariants::Descriptors;
use crate::invariants::configurations::{Candidate, Configurations};

/// What must hold where a replica of L takes R in.
// D-267
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Precondition {
    /// Some replica of R was frozen by the entry that the merge names, for this attempt and at the
    /// generation that the merge gives to R.
    Frozen,
    /// L ended where R began.
    Adjacent,
    /// Both had the same voters, L just before the merge and R at its freeze, and neither was
    /// changing them.
    SameVoters,
    /// No replica of R ever shows a generation above that of the freeze. A change of R's voters
    /// that was in flight there would give it one.
    NothingAfter,
    /// The node's own replica of R had applied its log as far as the freeze. If it had not, this
    /// replica of L lacks what R had committed before it.
    RightApplied,
    /// A replica of L that stands still at the entry has a reason: its node's own R is not there, is not
    /// frozen by this attempt, or has not applied its log as far as the freeze.
    StandsStillForCause,
}

/// One merge as one node traced it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Merged {
    node: u64,
    left: u64,
    index: u64,
    right: u64,
    frozen_at: u64,
}

/// Check 11's fold.
// D-267
#[derive(Clone, Debug, Default)]
pub struct Applies {
    /// The freezes that a replica has traced, by the range and the index: into which range, for which
    /// attempt and at which generation.
    freezes: Map<(u64, u64), (u64, u64, u64)>,
    /// The highest generation that any replica of a range has shown.
    highest: Map<u64, u64>,
    /// How far each node's replica of each range has applied its log, as its last record has it.
    applied: Map<(u64, u64), u64>,
    /// The freeze that each node's own replica of a range is under, as that node has said: into which
    /// range, for which attempt and at which index.
    under: Map<(u64, u64), (u64, u64, u64)>,
    /// The ranges that a merge has taken, each with its generation there.
    taken: Map<u64, u64>,
    /// The merges whose spans or voters the trace does not have yet.
    open: Vec<Merged>,
    judged: usize,
    first: Option<String>,
    broken: Map<Precondition, String>,
}

impl Applies {
    /// Folds one record. `descriptors` and `configurations` have it already.
    pub(in crate::invariants) fn push(
        &mut self,
        record: &TraceRecord,
        descriptors: &Descriptors,
        configurations: &Configurations,
    ) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeSubsumed {
                range,
                into,
                begun,
                index,
                generation,
                ..
            } => {
                let freeze = (*into, *begun, *generation);
                self.freezes.entry((*range, *index)).or_insert(freeze);
                if let Some(node) = node {
                    self.under.insert((node, *range), (*into, *begun, *index));
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                applied,
                generation,
                state,
                ..
            } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *applied);
                    self.under.remove(&(node, *range));
                    if let RangeState::Subsumed {
                        into, begun, index, ..
                    } = state
                    {
                        self.under.insert((node, *range), (*into, *begun, *index));
                    }
                }
                // A crash can cut the freeze's own record on every node. The next start states it.
                if let RangeState::Subsumed {
                    into, begun, index, ..
                } = state
                {
                    let freeze = (*into, *begun, *generation);
                    self.freezes.entry((*range, *index)).or_insert(freeze);
                }
                let highest = self.highest.entry(*range).or_default();
                *highest = (*highest).max(*generation);
                self.nothing_after(*range);
            }
            // A snapshot can make a node's replica of R behind the freeze. No entry of R applies there
            // then, and no descriptor is traced: its creation alone says how far it has come.
            TraceEvent::RangeCreated {
                range, floor_index, ..
            } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *floor_index);
                    self.under.remove(&(node, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    self.under.remove(&(node, *range));
                }
                return;
            }
            // A node that lost its store has none of the replicas that it had, and its start says so.
            TraceEvent::RangesRestated { ranges, .. } => {
                self.under
                    .retain(|(of, range), _| Some(*of) != node || ranges.contains(range));
                return;
            }
            TraceEvent::RangeMergeStalled {
                range,
                right,
                index,
            } => {
                self.stands_still(
                    node.unwrap_or_default(),
                    (*range, *right, *index),
                    descriptors,
                );
                return;
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                ..
            } => {
                self.applied.insert((*server, *range), *applied);
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => {
                self.applied.insert((*server, *range), *index);
            }
            TraceEvent::RangeMerged {
                range,
                right,
                begun,
                index,
                right_index,
                right_generation,
                right_applied,
            } => {
                let merged = Merged {
                    node: node.unwrap_or_default(),
                    left: *range,
                    index: *index,
                    right: *right,
                    frozen_at: *right_index,
                };
                self.taken.entry(*right).or_insert(*right_generation);
                self.rests_on_a_freeze(merged, (*range, *begun, *right_generation));
                self.right_is_here(merged, *right_applied);
                self.nothing_after(*right);
                self.open.push(merged);
            }
            _ => return,
        }
        if !self.open.is_empty() {
            let open = std::mem::take(&mut self.open);
            for merged in open {
                match self.fits(merged, descriptors, configurations) {
                    Some(()) => self.judged += 1,
                    None => self.open.push(merged),
                }
            }
        }
    }

    fn rests_on_a_freeze(&mut self, merged: Merged, expected: (u64, u64, u64)) {
        let freeze = self.freezes.get(&(merged.right, merged.frozen_at)).copied();
        if freeze != Some(expected) {
            let (into, begun, generation) = expected;
            let what = format!(
                "it rests on a freeze of range {} at index {} for the attempt {begun} of range {into}, at \
                 generation {generation}, and the trace has {freeze:?} there",
                merged.right, merged.frozen_at
            );
            self.fail(Precondition::Frozen, merged, &what);
        }
    }

    /// Whether the node had R as the entry of L at `index` asks for it. The attempt is the one that L was in
    /// just below that entry. Nothing is said where the trace does not have it.
    fn stands_still(
        &mut self,
        node: u64,
        (left, right, index): (u64, u64, u64),
        descriptors: &Descriptors,
    ) {
        let before = descriptors.at(left, index.saturating_sub(1));
        let Some(RangeState::Merging { begun, .. }) = before.map(|held| &held.state) else {
            return;
        };
        let Some((into, attempt, frozen_at)) = self.under.get(&(node, right)).copied() else {
            return;
        };
        let applied = (self.applied.get(&(node, right)).copied()).unwrap_or_default();
        if (into, attempt) == (left, *begun) && applied >= frozen_at {
            let what = format!(
                "node {node}: range {left} stands still before index {index} for want of range {right}, whose \
                 replica on that node was frozen at {frozen_at} by this very attempt and had applied {applied}"
            );
            self.broken(Precondition::StandsStillForCause, what);
        }
    }

    fn right_is_here(&mut self, merged: Merged, said: u64) {
        let traced = (self.applied.get(&(merged.node, merged.right)).copied()).unwrap_or_default();
        if said < merged.frozen_at || traced < merged.frozen_at {
            let what = format!(
                "its own replica of range {} had applied {said} by the merge's record and {traced} by its \
                 own, below the freeze at {}",
                merged.right, merged.frozen_at
            );
            self.fail(Precondition::RightApplied, merged, &what);
        }
    }

    /// Whether the two ranges fitted. Nothing where the trace cannot say yet.
    fn fits(
        &mut self,
        merged: Merged,
        descriptors: &Descriptors,
        configurations: &Configurations,
    ) -> Option<()> {
        let before = merged.index.checked_sub(1)?;
        let left = descriptors.at(merged.left, before)?;
        let right = descriptors.at(merged.right, merged.frozen_at)?;
        let in_force = |range, index| {
            (configurations.applied_to(range, index)).then(|| configurations.at(range, index))?
        };
        let voters = (
            in_force(merged.left, before)?,
            in_force(merged.right, merged.frozen_at)?,
        );
        let apart = (left.end != right.start).then(|| {
            format!(
                "range {} ended at {:?} and range {} began at {:?}",
                merged.left, left.end, merged.right, right.start
            )
        });
        let sorted = |one: &Candidate| {
            let mut voters = one.voters.clone();
            voters.sort_unstable();
            (one.joint, voters)
        };
        let (of_left, of_right) = (sorted(voters.0), sorted(voters.1));
        let differ = (of_left != of_right || of_left.0).then(|| {
            let shown = |(joint, voters): (bool, Vec<u64>)| {
                format!("{}{voters:?}", if joint { "changing " } else { "" })
            };
            format!(
                "range {} had the voters {} and range {} had {} at its freeze",
                merged.left,
                shown(of_left.clone()),
                merged.right,
                shown(of_right.clone())
            )
        });
        if let Some(what) = apart {
            self.fail(Precondition::Adjacent, merged, &what);
        }
        if let Some(what) = differ {
            self.fail(Precondition::SameVoters, merged, &what);
        }
        Some(())
    }

    fn nothing_after(&mut self, range: u64) {
        let (Some(taken), Some(highest)) = (self.taken.get(&range), self.highest.get(&range))
        else {
            return;
        };
        if highest > taken {
            let what = format!(
                "range {range} was taken in at generation {taken}, and a replica of it shows {highest}"
            );
            self.broken(Precondition::NothingAfter, what);
        }
    }

    fn fail(&mut self, clause: Precondition, merged: Merged, what: &str) {
        let Merged {
            node,
            left,
            index,
            right,
            ..
        } = merged;
        self.broken(
            clause,
            format!("node {node} took range {right} into range {left} at index {index}: {what}"),
        );
    }

    fn broken(&mut self, clause: Precondition, what: String) {
        self.first.get_or_insert_with(|| what.clone());
        self.broken.entry(clause).or_insert(what);
    }

    /// How many merges the fold has judged whole, counted for each node.
    #[must_use]
    pub const fn judged(&self) -> usize {
        self.judged
    }

    /// How many it has not, since the trace does not have the spans or the voters.
    #[must_use]
    pub const fn open(&self) -> usize {
        self.open.len()
    }

    /// Whether every merge had what it rests on.
    ///
    /// # Errors
    ///
    /// The first violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.first.clone().map_or(Ok(()), Err)
    }

    /// [`Self::verdict`] at the end of a run. A merge that still waits there was never asked about its
    /// neighbours or its voters, so it is a violation as well.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let Some(waits) = self.open.first() else {
            return Ok(());
        };
        Err(format!(
            "node {} took range {} into range {} at index {}, and the trace ends without the spans or \
             the voters that the merge rests on (SHARD.md §6, step 3)",
            waits.node, waits.right, waits.left, waits.index
        ))
    }

    /// The first violation of one precondition, whatever the others found before it.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict_of(&self, clause: Precondition) -> Result<(), String> {
        self.broken.get(&clause).cloned().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RecoveredAs};
    use ananke_raft::apply::user_key;
    use bytes::Bytes;

    use super::*;
    use crate::invariants::{Checker, Fold};

    const L: u64 = 2;
    const R: u64 = 3;
    /// The attempt's index in L's log, the freeze's in R's, and the merge's in L's.
    const BEGUN: u64 = 3;
    const FROZEN_AT: u64 = 5;
    const MERGED_AT: u64 = 7;

    fn record(node: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(0),
            decided: Instant::from_nanos(0),
            node: Some(NodeId::new(u32::try_from(node).expect("small"))),
            event,
        }
    }

    fn created(node: u64, range: u64, span: (&[u8], &[u8]), voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RangeCreated {
            range,
            cause: RangeCause::Bootstrap,
            parent: None,
            start: user_key(span.0),
            end: user_key(span.1),
            generation: 1,
            voters: voters.to_vec(),
            floor_index: 0,
            floor_term: 0,
            incarnation: 1,
        };
        record(node, event)
    }

    fn shows(
        node: u64,
        range: u64,
        span: (&[u8], &[u8]),
        (applied, generation): (u64, u64),
        state: RangeState,
    ) -> TraceRecord {
        let event = TraceEvent::RangeDescriptor {
            range,
            index: applied,
            applied,
            start: user_key(span.0),
            end: user_key(span.1),
            generation,
            voters: vec![1, 2, 3],
            state,
        };
        record(node, event)
    }

    /// The voters of `range` are being changed: node 1 applies the first half of that at 2, and nothing
    /// ends it.
    fn changing(range: u64) -> [TraceRecord; 3] {
        let (server, index, entry_term, hash) = (1, 2, 1, 7);
        [
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            },
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old: vec![1, 2, 3],
                new: vec![1, 2, 4],
                joint: true,
                learners: Vec::new(),
            },
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                hash,
                key: None,
                effect: ApplyEffect::Took,
            },
        ]
        .map(|event| record(1, event))
    }

    /// What a run can have wrong.
    #[derive(Clone, Copy, PartialEq)]
    enum Wrong {
        Nothing,
        /// No node has the freeze's own record, and a start states R as frozen.
        StatedAlone,
        NoFreeze,
        OtherAttempt,
        /// The freeze is for a merge into another range.
        OtherInto,
        /// The merge gives R a generation that its freeze did not have.
        OtherGeneration,
        Gap,
        OtherVoters,
        /// Both ranges are in the same change of their voters.
        BothChanging,
        RaisedBefore,
        RaisedAfter,
        SaysBehind,
        TracedBehind,
    }

    /// L takes R in on node 1, with `wrong`.
    fn run(wrong: Wrong) -> Vec<TraceRecord> {
        let left: (&[u8], &[u8]) = (b"a", b"m");
        let right: (&[u8], &[u8]) = (if wrong == Wrong::Gap { b"n" } else { b"m" }, b"z");
        let voters: &[u64] = if wrong == Wrong::OtherVoters {
            &[1, 2, 4]
        } else {
            &[1, 2, 3]
        };
        let mut records = Vec::new();
        for node in [1, 2, 3] {
            records.push(created(node, L, left, &[1, 2, 3]));
            records.push(created(node, R, right, voters));
        }
        if wrong == Wrong::BothChanging {
            records.extend([L, R].into_iter().flat_map(changing));
        }
        let merging = RangeState::Merging {
            right: R,
            right_generation: 1,
            begun: BEGUN,
        };
        records.push(shows(1, L, left, (BEGUN, 1), merging));
        let begun = if wrong == Wrong::OtherAttempt {
            9
        } else {
            BEGUN
        };
        let into = if wrong == Wrong::OtherInto { 9 } else { L };
        let subsumed = RangeState::Subsumed {
            into,
            into_start: Bytes::from_static(b"a"),
            begun,
            index: FROZEN_AT,
        };
        let applied = FROZEN_AT - u64::from(wrong == Wrong::TracedBehind);
        if !matches!(wrong, Wrong::NoFreeze | Wrong::StatedAlone) {
            let event = TraceEvent::RangeSubsumed {
                range: R,
                into,
                begun,
                index: FROZEN_AT,
                generation: 1,
                voters: voters.to_vec(),
            };
            records.push(record(2, event));
            records.push(shows(2, R, right, (FROZEN_AT, 1), subsumed.clone()));
        }
        let state = if wrong == Wrong::NoFreeze {
            RangeState::Live
        } else {
            subsumed
        };
        records.push(shows(1, R, right, (applied, 1), state));
        let raised = shows(3, R, right, (FROZEN_AT + 1, 2), RangeState::Live);
        if wrong == Wrong::RaisedBefore {
            records.push(raised.clone());
        }
        let merged = TraceEvent::RangeMerged {
            range: L,
            right: R,
            begun: BEGUN,
            index: MERGED_AT,
            right_index: FROZEN_AT,
            right_generation: 1 + u64::from(wrong == Wrong::OtherGeneration),
            right_applied: FROZEN_AT - u64::from(wrong == Wrong::SaysBehind),
        };
        records.push(record(1, merged));
        if wrong == Wrong::RaisedAfter {
            records.push(raised);
        }
        records
    }

    fn fold(records: &[TraceRecord]) -> Checker {
        let mut checker = Checker::new(true);
        for record in records {
            checker.push(record);
        }
        checker
    }

    /// **Each precondition is asked by itself.** One thing is wrong in each run, and the clause that names it
    /// speaks, and no other one.
    // D-267
    #[test]
    fn a_merge_that_lacks_one_precondition_is_named_by_it_alone() {
        use Precondition::{Adjacent, Frozen, NothingAfter, RightApplied, SameVoters};
        let clauses = [Frozen, Adjacent, SameVoters, NothingAfter, RightApplied];
        let cases = [
            (Wrong::Nothing, None),
            (Wrong::StatedAlone, None),
            (Wrong::NoFreeze, Some(Frozen)),
            (Wrong::OtherAttempt, Some(Frozen)),
            (Wrong::OtherInto, Some(Frozen)),
            (Wrong::OtherGeneration, Some(Frozen)),
            (Wrong::Gap, Some(Adjacent)),
            (Wrong::OtherVoters, Some(SameVoters)),
            (Wrong::BothChanging, Some(SameVoters)),
            (Wrong::RaisedBefore, Some(NothingAfter)),
            (Wrong::RaisedAfter, Some(NothingAfter)),
            (Wrong::SaysBehind, Some(RightApplied)),
            (Wrong::TracedBehind, Some(RightApplied)),
        ];
        for (case, (wrong, named)) in cases.into_iter().enumerate() {
            let checker = fold(&run(wrong));
            let applies = checker.applies();
            assert_eq!((applies.judged(), applies.open()), (1, 0), "case {case}");
            let spoke = clauses.map(|clause| applies.verdict_of(clause).is_err());
            let expected = clauses.map(|clause| Some(clause) == named);
            assert_eq!(spoke, expected, "case {case}: {:?}", applies.verdict());
            let verdict = checker.verdict_of(Fold::MergeApplies);
            assert_eq!(verdict.is_err(), named.is_some(), "case {case}");
            if let Err(fault) = verdict {
                assert!(fault.starts_with(Fold::MergeApplies.words()), "{fault}");
            }
        }
    }

    /// The replica of L on node 1 stands still before the entry. It may where R is not on that node as the
    /// entry asks for it, and it may not where R is.
    // D-276
    #[test]
    fn a_replica_stands_still_at_a_merge_only_for_want_of_the_right_range() {
        let before_the_merge = |wrong| {
            let taken =
                |record: &TraceRecord| matches!(record.event, TraceEvent::RangeMerged { .. });
            let records = run(wrong);
            let at = records.iter().position(taken).expect("node 1 takes R in");
            records[..at].to_vec()
        };
        let says = |mut records: Vec<TraceRecord>| {
            let stalled = TraceEvent::RangeMergeStalled {
                range: L,
                right: R,
                index: MERGED_AT,
            };
            records.push(record(1, stalled));
            let folds = fold(&records);
            folds
                .applies()
                .verdict_of(Precondition::StandsStillForCause)
        };
        let fault = says(before_the_merge(Wrong::Nothing)).expect_err("R is there");
        assert!(fault.contains("stands still before index 7 for want of range 3"));
        for reason in [
            Wrong::NoFreeze,
            Wrong::OtherAttempt,
            Wrong::OtherInto,
            Wrong::TracedBehind,
        ] {
            says(before_the_merge(reason)).expect("R is not there as the entry asks");
        }
        // R left the node, or the node lost its store and says at its start what it has.
        let removed = TraceEvent::RangeRemoved {
            range: R,
            generation: 1,
            incarnation: 1,
            cause: RangeRemovedCause::Replaced,
            kept: None,
        };
        let starts = TraceEvent::RangesRestated {
            ranges: vec![L],
            departed: Vec::new(),
            run: 2,
        };
        for gone in [removed, starts] {
            let mut records = before_the_merge(Wrong::Nothing);
            records.push(record(1, gone));
            says(records).expect("the node has no R");
        }
    }

    /// A node that had no R gets it by a snapshot, and its replica has then applied as much as the
    /// snapshot. From the freeze on that is enough for the merge, and from below it is not. A start says
    /// how much the replica has applied since, also where a crash cut the records of that.
    // D-267
    #[test]
    fn a_right_replica_that_a_snapshot_made_has_applied_what_the_snapshot_has() {
        for (floor, started, fault) in [
            (FROZEN_AT - 1, None, true),
            (FROZEN_AT, None, false),
            (FROZEN_AT + 1, None, false),
            (FROZEN_AT - 2, Some(FROZEN_AT - 1), true),
            (FROZEN_AT - 1, Some(FROZEN_AT), false),
        ] {
            let mut records = run(Wrong::Nothing);
            let of_r = |record: &TraceRecord| {
                record.node == Some(NodeId::new(1))
                    && matches!(record.event, TraceEvent::RangeDescriptor { range: R, .. })
            };
            let first = records.iter().position(of_r).expect("node 1 shows R");
            let made = |record: &&TraceRecord| {
                matches!(record.event, TraceEvent::RangeCreated { range: R, .. })
            };
            let mut made = records.iter().find(made).expect("R is made").clone();
            made.node = Some(NodeId::new(1));
            if let TraceEvent::RangeCreated {
                cause, floor_index, ..
            } = &mut made.event
            {
                (*cause, *floor_index) = (RangeCause::Snapshot, floor);
            }
            records[first] = made;
            records.retain(|record| !of_r(record));
            if let Some(applied) = started {
                let event = TraceEvent::RaftRecovered {
                    server: 1,
                    range: R,
                    term: 1,
                    applied,
                    last_index: applied,
                    incarnation: 2,
                    state: RecoveredAs::Neither,
                };
                records.insert(first + 1, record(1, event));
            }
            let checker = fold(&records);
            let applies = checker.applies();
            assert_eq!((applies.judged(), applies.open()), (1, 0));
            let verdict = applies.verdict();
            assert_eq!(
                verdict.is_err(),
                fault,
                "from {floor}, a start at {started:?}: {verdict:?}"
            );
        }
    }

    /// What the trace cannot say yet waits: without R's creation nobody knows R's voters.
    // D-267
    #[test]
    fn a_merge_whose_voters_the_trace_does_not_have_waits_for_them() {
        let (creations, others): (Vec<_>, Vec<_>) = run(Wrong::OtherVoters)
            .into_iter()
            .partition(|record| matches!(record.event, TraceEvent::RangeCreated { range: R, .. }));
        let mut checker = fold(&others);
        assert_eq!(
            (checker.applies().judged(), checker.applies().open()),
            (0, 1)
        );
        assert_eq!(checker.applies().verdict(), Ok(()));
        let ended = checker.ended_of(Fold::MergeApplies);
        let ended = ended.expect_err("a run that ends here has a merge that was never asked");
        assert!(ended.starts_with(Fold::MergeApplies.words()), "{ended}");
        for record in &creations {
            checker.push(record);
        }
        // The merge's record once more, as the second replica of L would trace it.
        checker.push(others.last().expect("records"));
        let voters = checker.applies().verdict_of(Precondition::SameVoters);
        assert!(voters.is_err(), "{voters:?}");
    }
}

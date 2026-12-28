//! The range layer's checks on a merge in a plain form (SHARD.md §8): checks 11 and 12, check 13's
//! question for a range that has merged, check 18's clause on a merge, both clauses of check 22, and
//! check 9's on the fence; and of the bound on a stall how long it could have run at most. The folds
//! of `ananke_shard::invariants` learn a run record by record. Here the whole of it is laid out
//! first, and each check asks its question of that.
//!
//! They are written from §8's sentences and share no code with the folds, check 7's map included. A
//! reading names the record at which the run first breaks its check, so it can be held against the
//! fold at every prefix (`sim/tests/merge_folds.rs`).
// D-NNN

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, MergeEnd, RangeCause, RangeState, TraceEvent};
use ananke_shard::invariants::Fold;
use bytes::Bytes;

/// Where a run first breaks a check: `records[..=at]` is the shortest prefix that does. It is the number
/// of the records where only the run's end shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broken {
    /// The place of the record.
    pub at: usize,
    /// What is wrong.
    pub what: String,
}

/// The checks that have a plain form here.
pub const READ: [Fold; 8] = [
    Fold::MergeApplies,
    Fold::FreezeEnds,
    Fold::AttemptEnds,
    Fold::SplitLineage,
    Fold::ChangeWhileMerging,
    Fold::ChangeAfterFirstApply,
    Fold::JoinsBehindTheMerge,
    Fold::FenceOfAMerge,
];

/// Where `records` first break `fold`, one of [`READ`]. Of check 18 only the clause on a merge is read.
///
/// # Panics
///
/// Where `fold` has no plain form.
#[must_use]
pub fn broken(records: &[TraceRecord], fold: Fold) -> Option<Broken> {
    Laid::out(records).broken(fold)
}

/// The longest that a replica stood still at a merge: from its first `RangeMergeStalled` since its node's
/// start to the snapshot that took it past the merge, the crash of its node, the end of the replica or the
/// end of the run. §8's bound on a stall runs for a part of that at most, since it stops while the voters
/// are not in contact. So where this is within the bound, nothing can break it.
#[must_use]
pub fn longest_stand(records: &[TraceRecord]) -> Duration {
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut longest = Duration::ZERO;
    let mut over = |since: Option<Instant>, now: Instant| {
        let stood = since.map(|since| now.duration_since(since));
        longest = longest.max(stood.unwrap_or_default());
    };
    for record in records {
        let (node, now) = (node_of(record), record.at);
        match record.event {
            TraceEvent::RangeMergeStalled { range, .. } => {
                open.entry((node, range)).or_insert(now);
            }
            TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            }
            | TraceEvent::RangeRemoved { range, .. } => over(open.remove(&(node, range)), now),
            TraceEvent::NodeCrashed { .. } => {
                let gone: Vec<_> = open.keys().copied().filter(|key| key.0 == node).collect();
                for key in gone {
                    over(open.remove(&key), now);
                }
            }
            _ => {}
        }
    }
    let end = records.last().map(|record| record.at);
    for since in open.values() {
        over(Some(*since), end.unwrap_or(*since));
    }
    longest
}

/// One replica's descriptor as a record shows it.
struct Shown {
    at: usize,
    node: u64,
    index: u64,
    /// Whether an apply made it. Else a start or an install states it.
    made: bool,
    start: Bytes,
    end: Bytes,
    generation: u64,
    voters: BTreeSet<u64>,
    /// `None` where the record says none, as an install's `RangeCreated`.
    state: Option<RangeState>,
}

/// One server's configuration of a range, as it stood in its log.
struct Config {
    at: usize,
    index: u64,
    old: BTreeSet<u64>,
    new: BTreeSet<u64>,
    joint: bool,
}

/// A `RangeMerged`, or a statement that shows one.
struct Merge {
    at: usize,
    node: u64,
    left: u64,
    right: u64,
    begun: u64,
    index: u64,
    right_index: u64,
    right_generation: u64,
    right_applied: u64,
}

/// By node and range: from which record on what was so.
type Steps = BTreeMap<(u64, u64), Vec<(usize, Option<u64>)>>;

/// A range and the index of an entry in its log. It names a freeze by the right range's, and an attempt by
/// the left range's.
type Entry = (u64, u64);

/// An entry that a leader proposed for a client: the record, the leader, and the client with its number.
type Proposed = (usize, u64, (u64, u64));

/// A run, laid out by range and by replica.
pub struct Laid<'a> {
    records: &'a [TraceRecord],
    /// By range, in the trace's order.
    shown: BTreeMap<u64, Vec<Shown>>,
    /// By node and range: how far the replica had applied from which record on. `None` once it is gone.
    applied: Steps,
    /// By range and index: the first record of an apply of it.
    first: BTreeMap<u64, BTreeMap<u64, usize>>,
    /// By node and range.
    configs: BTreeMap<(u64, u64), Vec<Config>>,
    /// By node and range: from which record on it led in which term. `None` where it leads no more.
    led: Steps,
    merges: Vec<Merge>,
}

fn node_of(record: &TraceRecord) -> u64 {
    record.node.map_or(0, |node| u64::from(node.get()))
}

/// The last of `list` that stood before the record at `before`.
fn last<T: Copy>(list: Option<&Vec<(usize, T)>>, before: usize) -> Option<T> {
    let list = list?;
    let held = list.partition_point(|(at, _)| *at < before);
    held.checked_sub(1).map(|place| list[place].1)
}

/// What a look at the run up to a record says of a question.
enum Answer {
    Right,
    Wrong(String),
    /// A crash can have cut what would answer it.
    Open(String),
}

impl<'a> Laid<'a> {
    /// Lays `records` out.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn out(records: &'a [TraceRecord]) -> Self {
        let mut laid = Self {
            records,
            shown: BTreeMap::new(),
            applied: BTreeMap::new(),
            first: BTreeMap::new(),
            configs: BTreeMap::new(),
            led: BTreeMap::new(),
            merges: Vec::new(),
        };
        for (at, record) in records.iter().enumerate() {
            let node = node_of(record);
            match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause,
                    start,
                    end,
                    generation,
                    voters,
                    floor_index,
                    ..
                } => {
                    let made = *cause != RangeCause::Snapshot;
                    laid.shown.entry(*range).or_default().push(Shown {
                        at,
                        node,
                        index: *floor_index,
                        made,
                        start: start.clone(),
                        end: end.clone(),
                        generation: *generation,
                        voters: voters.iter().copied().collect(),
                        state: made.then_some(RangeState::Live),
                    });
                    // No `RaftConfig` says who votes in a range that a split makes: its creation does.
                    if made {
                        let configs = laid.configs.entry((node, *range)).or_default();
                        configs.push(Config {
                            at,
                            index: *floor_index,
                            old: voters.iter().copied().collect(),
                            new: BTreeSet::new(),
                            joint: false,
                        });
                    }
                    laid.applies(at, node, *range, Some(*floor_index));
                }
                TraceEvent::RangeDescriptor {
                    range,
                    index,
                    applied,
                    start,
                    end,
                    generation,
                    voters,
                    state,
                } => {
                    // An apply's descriptor is traced before the apply that makes it (D-107).
                    let had = last(laid.applied.get(&(node, *range)), at).flatten();
                    let made = had.is_none_or(|had| *applied > had);
                    laid.shown.entry(*range).or_default().push(Shown {
                        at,
                        node,
                        index: if made { *index } else { *applied },
                        made,
                        start: start.clone(),
                        end: end.clone(),
                        generation: *generation,
                        voters: voters.iter().copied().collect(),
                        state: Some(state.clone()),
                    });
                }
                TraceEvent::RaftApply {
                    server,
                    range,
                    index,
                    ..
                } => {
                    laid.applies(at, *server, *range, Some(*index));
                    let of = laid.first.entry(*range).or_default();
                    of.entry(*index).or_insert(at);
                }
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    applied,
                    ..
                } => {
                    laid.applies(at, *server, *range, Some(*applied));
                    laid.leads(at, *server, *range, None);
                }
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    taken: false,
                    ..
                } => laid.applies(at, *server, *range, Some(*last_index)),
                TraceEvent::RangeRemoved { range, .. } => {
                    laid.applies(at, node, *range, None);
                    laid.leads(at, node, *range, None);
                }
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    new,
                    joint,
                    ..
                } => laid
                    .configs
                    .entry((*server, *range))
                    .or_default()
                    .push(Config {
                        at,
                        index: *index,
                        old: old.iter().copied().collect(),
                        new: new.iter().copied().collect(),
                        joint: *joint,
                    }),
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } => laid.leads(at, *server, *range, Some(*term)),
                TraceEvent::RaftTerm { server, range, .. } => {
                    laid.leads(at, *server, *range, None);
                }
                TraceEvent::RangeMerged {
                    range,
                    right,
                    begun,
                    index,
                    right_index,
                    right_generation,
                    right_applied,
                } => laid.merges.push(Merge {
                    at,
                    node,
                    left: *range,
                    right: *right,
                    begun: *begun,
                    index: *index,
                    right_index: *right_index,
                    right_generation: *right_generation,
                    right_applied: *right_applied,
                }),
                _ => {}
            }
        }
        laid
    }

    fn applies(&mut self, at: usize, node: u64, range: u64, index: Option<u64>) {
        self.applied
            .entry((node, range))
            .or_default()
            .push((at, index));
    }

    fn leads(&mut self, at: usize, node: u64, range: u64, term: Option<u64>) {
        self.led.entry((node, range)).or_default().push((at, term));
    }

    /// Where the run first breaks `fold`, one of [`READ`].
    ///
    /// # Panics
    ///
    /// Where `fold` has no plain form.
    #[must_use]
    pub fn broken(&self, fold: Fold) -> Option<Broken> {
        let found = match fold {
            Fold::MergeApplies => self.merges_that_should_not_apply(),
            Fold::FreezeEnds => self.freezes_that_end_wrongly(),
            Fold::AttemptEnds => self.ends_proposed_too_early(),
            Fold::SplitLineage => self.merged_descriptors(),
            Fold::ChangeWhileMerging => self.changes_during_an_attempt(),
            Fold::ChangeAfterFirstApply => self.changes_before_an_own_entry(),
            Fold::JoinsBehindTheMerge => self.voters_below_the_merge(),
            Fold::FenceOfAMerge => self.writes_across_the_fence(),
            other => panic!("{other} has no plain form here"),
        };
        found.into_iter().min_by_key(|broken| broken.at)
    }

    fn shown_of(&self, range: u64) -> &[Shown] {
        self.shown.get(&range).map_or(&[], Vec::as_slice)
    }

    /// Check 7's value: the descriptor of `range` in force at `index`, of those that applies had made
    /// before the record at `before`. Of two at one index the first.
    fn value(&self, range: u64, index: u64, before: usize) -> Option<&Shown> {
        let known = self.shown_of(range).iter();
        known
            .filter(|shown| shown.made && shown.index <= index && shown.at < before)
            .min_by_key(|shown| (std::cmp::Reverse(shown.index), shown.at))
    }

    fn has_applied(&self, node: u64, range: u64, before: usize) -> Option<u64> {
        last(self.applied.get(&(node, range)), before).flatten()
    }

    /// Whether an apply of every entry of `range` above `after` and up to `until` had been traced before the
    /// record at `before`. Where one is missing, it can have changed the range.
    fn all_traced(&self, range: u64, after: u64, until: u64, before: usize) -> bool {
        let first = self.first.get(&range);
        (after + 1..=until).all(|index| {
            first
                .and_then(|first| first.get(&index))
                .is_some_and(|at| *at < before)
        })
    }

    /// The configuration of `range` at `index`: what stood in the log of a server that had applied so far.
    fn config(&self, range: u64, index: u64, before: usize) -> Option<&Config> {
        let of_range = self.configs.iter().filter(|((_, of), _)| *of == range);
        of_range
            .filter(|((server, _), _)| self.has_applied(*server, range, before) >= Some(index))
            .find_map(|(_, configs)| {
                let mut log: Vec<&Config> = Vec::new();
                for config in configs.iter().filter(|config| config.at < before) {
                    log.retain(|kept| kept.index < config.index);
                    log.push(config);
                }
                log.into_iter().rfind(|config| config.index <= index)
            })
    }

    /// Asks `question` at the record at `at`, and where it stays open again at each later one that applies
    /// an entry of one of `ranges` or shows its descriptor, and at last at the run's end.
    fn ask(
        &self,
        at: usize,
        ranges: [u64; 2],
        question: impl Fn(usize) -> Answer,
    ) -> Option<Broken> {
        let mut open = match question(at + 1) {
            Answer::Right => return None,
            Answer::Wrong(what) => return Some(Broken { at, what }),
            Answer::Open(what) => what,
        };
        for (later, record) in self.records.iter().enumerate().skip(at + 1) {
            let of = match &record.event {
                TraceEvent::RaftApply { range, .. }
                | TraceEvent::RangeDescriptor { range, .. }
                | TraceEvent::RangeCreated { range, .. }
                | TraceEvent::RaftConfig { range, .. } => *range,
                _ => continue,
            };
            if !ranges.contains(&of) {
                continue;
            }
            match question(later + 1) {
                Answer::Right => return None,
                Answer::Wrong(what) => return Some(Broken { at: later, what }),
                Answer::Open(what) => open = what,
            }
        }
        Some(Broken {
            at: self.records.len(),
            what: format!("where the run ends: {open}"),
        })
    }

    /// Check 11, one clause after another.
    fn merges_that_should_not_apply(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        for merge in &self.merges {
            let Merge {
                at,
                node,
                left,
                right,
                ..
            } = *merge;
            let mut wrong = |at: usize, what: String| found.push(Broken { at, what });
            if !self.froze(merge) {
                wrong(at, format!("nobody has frozen {right} for the merge"));
            }
            let applied = self.has_applied(node, right, at);
            if applied < Some(merge.right_index) || merge.right_applied < merge.right_index {
                wrong(
                    at,
                    format!("node {node} had applied {applied:?} of {right}"),
                );
            }
            for shown in self.shown_of(right) {
                if shown.generation > merge.right_generation {
                    let generation = shown.generation;
                    wrong(
                        at.max(shown.at),
                        format!("{right} came to generation {generation}"),
                    );
                }
            }
            let spans = |before| {
                let of_left = self.value(left, merge.index - 1, before);
                let of_right = self.value(right, merge.right_index, before);
                let (Some(of_left), Some(of_right)) = (of_left, of_right) else {
                    return Answer::Open(format!("no span of {left} or of {right}"));
                };
                let (end, start) = (&of_left.end, &of_right.start);
                if end == start {
                    return Answer::Right;
                }
                let what = format!("{left} ended at {end:?} and {right} began at {start:?}");
                let traced = self.all_traced(left, of_left.index, merge.index - 1, before)
                    && self.all_traced(right, of_right.index, merge.right_index, before);
                if traced {
                    Answer::Wrong(what)
                } else {
                    Answer::Open(what)
                }
            };
            found.extend(self.ask(at, [left, right], spans));
            let voters = |before| {
                let of_left = self.config(left, merge.index - 1, before);
                let of_right = self.config(right, merge.right_index, before);
                let (Some(of_left), Some(of_right)) = (of_left, of_right) else {
                    return Answer::Open(format!("no voters of {left} or of {right}"));
                };
                if !of_left.joint && !of_right.joint && of_left.old == of_right.old {
                    return Answer::Right;
                }
                let sides = |config: &Config| (config.old.clone(), config.new.clone());
                Answer::Wrong(format!("{:?} and {:?}", sides(of_left), sides(of_right)))
            };
            found.extend(self.ask(at, [left, right], voters));
        }
        found
    }

    /// Whether some replica had frozen the right range for `merge`: its record says so, or a descriptor.
    fn froze(&self, merge: &Merge) -> bool {
        let by_record = self.records[..merge.at].iter().any(|record| {
            matches!(record.event, TraceEvent::RangeSubsumed { range, into, begun, index, generation, .. }
                if (range, into, begun, index, generation)
                    == (merge.right, merge.left, merge.begun, merge.right_index, merge.right_generation))
        });
        let held = |shown: &Shown| {
            shown.at < merge.at
                && shown.generation == merge.right_generation
                && frozen(shown) == Some((merge.right_index, (merge.left, merge.begun)))
        };
        by_record || self.shown_of(merge.right).iter().any(held)
    }

    /// Of the replicas' descriptors of `range` that stood before the record at `before`, the last one below
    /// `index`.
    fn shown_below(&self, range: u64, index: u64, before: usize) -> Option<&Shown> {
        let known = self.shown_of(range).iter();
        known
            .filter(|shown| shown.index < index && shown.at < before && shown.state.is_some())
            .max_by_key(|shown| (shown.index, shown.at))
    }

    /// Check 12's fold on the freezes.
    fn freezes_that_end_wrongly(&self) -> Vec<Broken> {
        let Ends {
            froze,
            merged,
            aborted,
            freed,
        } = self.ends();
        let mut found = Vec::new();
        let mut wrong = |at: usize, what: String| found.push(Broken { at, what });
        for (at, freeze, attempt) in &freed {
            if !(aborted.iter()).any(|(before, of)| of == attempt && before < at) {
                wrong(
                    *at,
                    format!("{freeze:?} is freed and nobody has aborted {attempt:?}"),
                );
            }
            for (when, of, by) in &froze {
                if of == freeze && by != attempt {
                    wrong(
                        *at.max(when),
                        format!("{freeze:?} is of {by:?} and not of {attempt:?}"),
                    );
                }
            }
            for (when, of, by) in &merged {
                if of.as_ref() == Some(freeze) || by == attempt {
                    wrong(*at.max(when), format!("{freeze:?} is merged and freed"));
                }
            }
        }
        for (at, _, attempt) in &merged {
            for (when, _) in aborted.iter().filter(|(_, of)| of == attempt) {
                wrong(*at.max(when), format!("{attempt:?} is merged and aborted"));
            }
        }
        for (at, record) in self.records.iter().enumerate() {
            let TraceEvent::RangeSubsumed {
                range,
                index,
                voters,
                ..
            } = &record.event
            else {
                continue;
            };
            let named: BTreeSet<u64> = voters.iter().copied().collect();
            let own = self.value(*range, *index, usize::MAX);
            if let Some(own) = own.filter(|own| own.voters != named) {
                wrong(
                    at.max(own.at),
                    format!("the freeze of {range} names {named:?}"),
                );
            }
        }
        for shown in self.shown.values().flatten() {
            let Some(RangeState::Subsumed {
                into,
                into_start,
                begun,
                ..
            }) = &shown.state
            else {
                continue;
            };
            let left = self.value(*into, *begun, usize::MAX);
            if let Some(left) = left.filter(|left| left.start != *into_start) {
                wrong(
                    shown.at.max(left.at),
                    format!("{into} does not start at {into_start:?}"),
                );
            }
        }
        found
    }

    /// Everything that begins or ends a freeze or an attempt, by its record, or by the next descriptor that
    /// shows it where a crash cut that.
    fn ends(&self) -> Ends {
        let mut ends = Ends::default();
        for (at, record) in self.records.iter().enumerate() {
            match record.event {
                TraceEvent::RangeSubsumed {
                    range,
                    into,
                    begun,
                    index,
                    ..
                } => ends.froze.push((at, (range, index), (into, begun))),
                TraceEvent::RangeMerged {
                    range,
                    right,
                    begun,
                    right_index,
                    ..
                } => ends
                    .merged
                    .push((at, Some((right, right_index)), (range, begun))),
                TraceEvent::RangeMergeAborted { range, begun, .. } => {
                    ends.aborted.push((at, (range, begun)));
                }
                TraceEvent::RangeUnfrozen {
                    range,
                    from,
                    begun,
                    subsumed,
                    ..
                } => ends.freed.push((at, (range, subsumed), (from, begun))),
                _ => {}
            }
        }
        for (range, all) in &self.shown {
            for shown in all.iter().filter(|shown| shown.state.is_some()) {
                if let Some((index, attempt)) = frozen(shown) {
                    ends.froze.push((shown.at, (*range, index), attempt));
                }
                if shown.made {
                    continue;
                }
                let Some(below) = self.shown_below(*range, shown.index, shown.at) else {
                    continue;
                };
                let same = below.generation == shown.generation && below.end == shown.end;
                let live = shown.state == Some(RangeState::Live);
                match &below.state {
                    Some(RangeState::Merging { begun, .. }) if shown.index > *begun => {
                        if same && live {
                            ends.aborted.push((shown.at, (*range, *begun)));
                        } else if below.generation < shown.generation && below.end != shown.end {
                            ends.merged.push((shown.at, None, (*range, *begun)));
                        }
                    }
                    Some(RangeState::Subsumed { .. }) if same && live => {
                        let (index, attempt) = frozen(below).expect("it is frozen");
                        ends.freed.push((shown.at, (*range, index), attempt));
                    }
                    _ => {}
                }
            }
        }
        ends
    }

    /// Check 12's fold on what the leader of a left range proposes.
    fn ends_proposed_too_early(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        let mut merges = BTreeSet::new();
        for (at, record) in self.records.iter().enumerate() {
            let TraceEvent::RangeMergeProposed {
                server,
                range,
                begun,
                end,
                term,
                ..
            } = record.event
            else {
                continue;
            };
            let mut wrong = |what: String| found.push(Broken { at, what });
            if !self.applied_of_its_term(server, range, term, u64::MAX, at) {
                wrong(format!(
                    "{server} ends an attempt of {range} in term {term} with no entry of the term applied"
                ));
            }
            let of = (server, range, term, begun);
            match end {
                MergeEnd::Merge => {
                    merges.insert(of);
                }
                MergeEnd::Abort if merges.contains(&of) => {
                    wrong(format!(
                        "{server} aborts the attempt {begun} of {range} after its merge"
                    ));
                }
                MergeEnd::Abort => {}
            }
        }
        found
    }

    /// Whether `server` had traced the apply of an entry of `range` of `term`, at or below `until`, before the
    /// record at `before`.
    fn applied_of_its_term(
        &self,
        server: u64,
        range: u64,
        term: u64,
        until: u64,
        before: usize,
    ) -> bool {
        self.records[..before].iter().rev().any(|record| {
            matches!(record.event, TraceEvent::RaftApply { server: by, range: of, index, entry_term, .. }
                if (by, of, entry_term) == (server, range, term) && index <= until)
        })
    }

    /// Check 18's clause on a merge, at the first record of each.
    fn merged_descriptors(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        let mut seen = BTreeSet::new();
        for merge in &self.merges {
            let Merge {
                at,
                left,
                right,
                begun,
                index,
                ..
            } = *merge;
            if !seen.insert((left, index)) {
                continue;
            }
            let question = |before| {
                let left_before = self.value(left, index - 1, before);
                let right_before = self.value(right, merge.right_index, before);
                let after = self
                    .value(left, index, before)
                    .filter(|after| after.index == index);
                let (Some(was), Some(taken), Some(after)) = (left_before, right_before, after)
                else {
                    return Answer::Open(format!("no descriptor of {left} or of {right}"));
                };
                let of = matches!(was.state, Some(RangeState::Merging { right: named, begun: at, .. })
                    if (named, at) == (right, begun));
                let generation = was.generation.max(merge.right_generation) + 1;
                let as_it_should = after.start == was.start
                    && after.end == taken.end
                    && after.generation == generation
                    && after.voters == was.voters
                    && after.state == Some(RangeState::Live);
                if of && as_it_should && taken.generation == merge.right_generation {
                    return Answer::Right;
                }
                let what = format!(
                    "{left} at {index} is [{:?}, {:?}) at {} with {:?}, and was at {} in {:?}; {right} was at {}",
                    after.start,
                    after.end,
                    after.generation,
                    after.voters,
                    was.generation,
                    was.state,
                    taken.generation
                );
                let traced = self.all_traced(left, was.index, index - 1, before)
                    && self.all_traced(right, taken.index, merge.right_index, before);
                if traced {
                    Answer::Wrong(what)
                } else {
                    Answer::Open(what)
                }
            };
            // The clause is asked at the first apply of the entry, whose record comes last (§8). A trace
            // that ends between the two records has not come to it.
            let Some(applied) = self.first.get(&left).and_then(|first| first.get(&index)) else {
                continue;
            };
            found.extend(self.ask(at.max(*applied), [left, right], question));
        }
        found
    }

    /// Check 22's clause on a merging or frozen range.
    fn changes_during_an_attempt(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        for (at, record) in self.records.iter().enumerate() {
            let TraceEvent::RaftChangeAccepted { range, applied, .. } = &record.event else {
                continue;
            };
            let node = node_of(record);
            let before = || self.shown_of(*range).iter().filter(|shown| shown.at < at);
            let own = before()
                .filter(|shown| shown.node == node)
                .map(|shown| shown.index);
            let upto = own.last().unwrap_or(0).max(*applied);
            let state = before()
                .filter(|shown| shown.index <= upto && shown.state.is_some())
                .max_by_key(|shown| (shown.index, shown.at))
                .and_then(|shown| shown.state.as_ref());
            if state.is_some_and(|state| *state != RangeState::Live) {
                let what = format!("node {node} takes a change of {range}, which is {state:?}");
                found.push(Broken { at, what });
            }
        }
        found
    }

    /// Check 22's clause on a leader's first entry.
    fn changes_before_an_own_entry(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        for (at, record) in self.records.iter().enumerate() {
            let TraceEvent::RaftChangeAccepted {
                range,
                applied,
                term,
                ..
            } = record.event
            else {
                continue;
            };
            let node = node_of(record);
            let leads = last(self.led.get(&(node, range)), at).flatten() == Some(term);
            if !leads || !self.applied_of_its_term(node, range, term, applied, at) {
                let what = format!(
                    "node {node} takes a change of {range} in term {term} at {applied}, and leads: {leads}"
                );
                found.push(Broken { at, what });
            }
        }
        found
    }

    /// Check 13's question for a range that has merged: who becomes a voter has come to the last merge that
    /// the leader has applied.
    fn voters_below_the_merge(&self) -> Vec<Broken> {
        let mut found = Vec::new();
        for ((server, range), configs) in &self.configs {
            for config in configs.iter().filter(|config| config.joint) {
                let at = config.at;
                if last(self.led.get(&(*server, *range)), at)
                    .flatten()
                    .is_none()
                {
                    continue;
                }
                let had = self.has_applied(*server, *range, at);
                let merges = self.merges.iter();
                let last_merge = merges
                    .filter(|merge| merge.left == *range && Some(merge.index) <= had)
                    .map(|merge| merge.index)
                    .max();
                let Some(merge) = last_merge else {
                    continue;
                };
                for voter in config.new.difference(&config.old) {
                    let come = self.has_applied(*voter, *range, at);
                    if come < Some(merge) {
                        let what = format!(
                            "{voter} becomes a voter of {range} at {come:?}, below the merge at {merge}"
                        );
                        found.push(Broken { at, what });
                    }
                }
            }
        }
        found
    }

    /// Check 9's clause on the fence of a merge.
    fn writes_across_the_fence(&self) -> Vec<Broken> {
        let merged: BTreeSet<u64> = self.merges.iter().map(|merge| merge.left).collect();
        // By client and number, and by range, index and term.
        let mut named: BTreeMap<(u64, u64, u64), Vec<(usize, u64)>> = BTreeMap::new();
        let mut proposed: BTreeMap<(u64, u64, u64), Proposed> = BTreeMap::new();
        let mut found = Vec::new();
        for (at, record) in self.records.iter().enumerate() {
            match &record.event {
                TraceEvent::ClientSend {
                    client,
                    seq,
                    range,
                    generation,
                    ..
                } if merged.contains(range) => {
                    let of = named.entry((*client, *seq, *range)).or_default();
                    of.push((at, *generation));
                }
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client,
                    seq,
                    index,
                    term,
                } if merged.contains(range) => {
                    proposed.insert((*range, *index, *term), (at, *server, (*client, *seq)));
                }
                TraceEvent::RaftApply {
                    range,
                    index,
                    entry_term,
                    key,
                    effect: effect @ (ApplyEffect::Fenced | ApplyEffect::Applied),
                    ..
                } => {
                    let fenced = *effect == ApplyEffect::Fenced;
                    let last_merge = (self.merges.iter())
                        .filter(|merge| merge.left == *range && merge.index < *index)
                        .max_by_key(|merge| merge.index);
                    let mut wrong = |what: String| found.push(Broken { at, what });
                    let Some(merge) = last_merge else {
                        if fenced {
                            wrong(format!(
                                "{range} refuses the write at {index} and has not merged"
                            ));
                        }
                        continue;
                    };
                    let after = self
                        .value(*range, merge.index, at)
                        .map(|after| after.generation);
                    let entry = proposed.get(&(*range, *index, *entry_term));
                    let (Some(after), Some((when, leader, (client, seq))), Some(_)) =
                        (after, entry, key)
                    else {
                        continue;
                    };
                    let sends = named.get(&(*client, *seq, *range));
                    let mut before = (sends.into_iter().flatten())
                        .filter(|(sent, _)| sent < when)
                        .map(|(_, generation)| *generation)
                        .peekable();
                    if before.peek().is_none() {
                        continue;
                    }
                    let (low, high): (Vec<u64>, Vec<u64>) =
                        before.partition(|generation| *generation < after);
                    if fenced && low.is_empty() {
                        let had = self.has_applied(*leader, *range, *when);
                        if had >= Some(merge.index) {
                            wrong(format!(
                                "{range} refuses the write at {index}, named at {high:?}, above the merge at {}",
                                merge.index
                            ));
                        }
                    }
                    if !fenced && high.is_empty() {
                        wrong(format!(
                            "{range} takes the write at {index}, named at {low:?}, from below the merge at {}",
                            merge.index
                        ));
                    }
                }
                _ => {}
            }
        }
        found
    }
}

/// The freeze that a descriptor is in: the index of its entry, and the attempt that it is for.
fn frozen(shown: &Shown) -> Option<(u64, Entry)> {
    match &shown.state {
        Some(RangeState::Subsumed {
            into, begun, index, ..
        }) => Some((*index, (*into, *begun))),
        _ => None,
    }
}

/// What begins and ends freezes and attempts, each with its record.
#[derive(Default)]
struct Ends {
    froze: Vec<(usize, Entry, Entry)>,
    merged: Vec<(usize, Option<Entry>, Entry)>,
    aborted: Vec<(usize, Entry)>,
    freed: Vec<(usize, Entry, Entry)>,
}

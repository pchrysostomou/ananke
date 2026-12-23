//! SHARD.md §8's checks 7 to 10, 14 and 16 to 22 as folds over the trace, in
//! the range layer where Q40 puts checks 7 to 22: descriptor agreement, one owner per key
//! on a node, serving within span, owners' generations rising, meta never going back, a
//! client refreshing on a mismatch, the lineage of range ids and splits, the ranges
//! tiling the keyspace, and a placeholder granting nothing. Each is a fold fed one record
//! at a time, with a verdict readable at any prefix, so one [`Checker`] runs them — check
//! 18 is two, [`IdsUnique`] and [`SplitLineage`] — incrementally beside
//! `ananke_raft::invariants`'s and again over the whole trace at the end (D-046; §8).
//!
//! **Check 7** holds a map from (range, index) to the descriptor in force from that
//! index: a `RangeCreated` of a bootstrap or a split is the value at (range,
//! `floor_index`), a `RangeDescriptor` at an apply the value at (range, `index`), and
//! a second value for one (range, index) is a violation. A restatement at a node's
//! start and an install — its `RangeCreated` or its `RangeDescriptor` — are
//! statements: each carries an index and must equal the map's latest value at or below
//! it, judged when it is traced and again at every later value of its range at or
//! below that index (D-107). Every other check reads "the descriptor in force
//! before an index" off this map: the latest value strictly below it.
//!
//! **Check 8**, [`OneOwnerPerKey`], Stage C's four clauses: no two of a node's spans
//! overlap, and a voter of P at a split that applied it holds R at every restatement
//! after, until it removes R (D-107), under the owner's reading R of 2026-11-14
//! (PROPOSED D-141);
//! no install replaces another replica's span (D-128);
//! and no node creates a replica it already holds initialised
//! (D-116), SHARD.md §5's "R already initialised here" asked of the trace. The
//! second clause is folded, compared under the equivalence test, and not in the
//! [`Checker`]'s verdict ([`Fold::RightHalf`]): the node sweep and the sharded sweep
//! assert it of the correct system beside that verdict (PROPOSED D-141). The installed
//! voters it reads past ([`OneOwnerPerKey::installed_voters`]) are measured and printed,
//! and no bound on their wait is asserted until the owner rules on it (PROPOSED D-141).
//!
//! **Check 9**: a `RaftApply` whose effect is `applied` and whose key lies outside the
//! span of its range's descriptor in force before its index, or whose descriptor is
//! subsumed, is a violation; so is one whose effect is `out_of_span` for a key inside
//! it; a `RaftRead` whose key lies outside the descriptor at its `applied`, or on a
//! subsumed one, is a violation.
//!
//! **Check 10**: the first applied write of each (range, index) is folded with the
//! generation of its range's descriptor in force before that index, into a map from
//! key to the (generation, range) that last wrote it; a write at a lower generation is
//! a violation, and so is a write by a different range at a generation not above the
//! recorded one — sibling halves share `g + 1`, so without the range a left half
//! writing a key its right sibling had written would pass.
//!
//! **Check 16**: every descriptor a meta apply names — range, start, end, generation
//! and voters — equals the first value check 7 traces for its range at its generation.
//! One whose value was traced before the meta apply is judged there. One whose value
//! was not, but which a replica had stated exactly — a restatement or an install,
//! traced before the meta apply — waits and is judged on the record that puts that
//! value; one still waiting where a run ends is a violation there, asked of a whole run
//! only ([`MetaNeverGoesBack::ended`]). Any other — one with no value traced, which no
//! replica stated exactly — is a violation at the meta apply (D-192). And per key, over
//! the sub-intervals each apply won, the generation meta names never falls from one meta
//! index to the next. A read served by range 0 or range 1 is a lookup, which any key may
//! ask (Q36), and check 9 holds it to nothing: check 16 and the convergence bound are
//! what hold meta to account.
//!
//! **Check 17**: a `ClientSend` for an operation, after a `ClientMismatch` for it that
//! named a descriptor of generation G whose span contains the operation's key, to a
//! range at a generation below G, is a violation. The send that was refused is tied to
//! its operation through the `invoked` its own `ClientSend` carried.
//!
//! **Check 18**, two folds: [`IdsUnique`], the range-id clause over `RangeIdsLeased`
//! (D-099), and [`SplitLineage`], the split clause at each split's first
//! apply, which also holds a right half to a block granted to the node that led its
//! parent (D-100), under the run that node took office in, which each start
//! states on its `RangesRestated` (PROPOSED D-137). The split clause reads P's configuration in force at the
//! split's index from a history of the configurations each range committed, which a
//! right half's creation seeds at its floor (D-106).
//!
//! **Check 19**, [`Tiling`]: the latest value of every range in check 7's map, a range
//! dropped at its merge; after every record no two of those spans overlap, and after
//! every `RaftApply` of a range command they cover, with no gap, the keyspace the
//! bootstrap's creations made addressable. Its instrument is `SplitLeavesGap`, a right
//! half written one key short, as the owner ruled on D-093 (PROPOSED D-140).
//!
//! **Checks 14 and 21** require evidence for each collection or removal by merge.
//! Recovery and restatement can only report a removed replica after a new creation.
//!
//! **Check 22** requires a membership change to follow a recorded apply in the leader's
//! term, on that replica, at or before the index recorded on the acceptance.
//!
//! **Each fold has a verdict of its own** ([`Fold`], [`Checker::verdict_of`]), so that a
//! run in which two folds are in violation shows both: [`Checker::verdict`], which
//! stops a run, reports the first of them in the order 7, 9, 10, 16, 17, 18, 20, then
//! check 8's overlap, install and created-twice clauses, checks 22, 14 and 21, and check 19, which comes
//! after every other so that a violation another fold names on the same records stays
//! that fold's (PROPOSED D-140); and a catch read through it alone would
//! credit every write applied outside its span to check 9 and never show check 10 trip
//! on the same write (D-106). Check 8's four clauses are a verdict each ([`Fold::Overlap`],
//! [`Fold::RightHalf`], [`Fold::InstallSpan`], [`Fold::CreatedTwice`]), and the right half's is
//! not in the checker's (D-107, D-116, D-128).
//!
//! The keys the trace carries are user keys; the spans are encoded (§1), so every
//! comparison encodes the key as the store does (`ananke_raft::apply::user_key`).
// D-097: checks 7, 9, 10 and 17.
// D-098: check 16, and check 9's lookups.
// D-106: a verdict per fold, and check 18's configuration history.
// D-107: check 7's restatement clause, and check 8.
// D-116: check 8's created-twice clause.
// PROPOSED(D-140): check 19.

mod readd;
pub use readd::{DelayedAnswer, ReaddWindow};

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, Instant, RangeCause, RangeState, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_raft::store::RAFT_TENANT;
use bytes::Bytes;

use crate::range::RangeId;

/// A descriptor as check 7 holds it: what a creation or a `RangeDescriptor` carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// The span's first key, encoded.
    pub start: Bytes,
    /// The key past the span's last, encoded.
    pub end: Bytes,
    /// The generation.
    pub generation: u64,
    /// The voters.
    pub voters: Vec<u64>,
    /// The state.
    pub state: RangeState,
}

impl Held {
    /// Whether the encoded `key` lies in the span.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start[..] <= *key && *key < self.end[..]
    }

    /// Whether the range serves the encoded `key`: in the span and not subsumed
    /// (SHARD.md §3).
    #[must_use]
    pub fn serves(&self, key: &[u8]) -> bool {
        self.contains(key) && self.state != RangeState::Subsumed
    }
}

/// Check 7's map: per range, the descriptor in force from each index it changed at.
#[derive(Clone, Debug, Default)]
pub struct Descriptors {
    by_range: BTreeMap<u64, BTreeMap<u64, Held>>,
    /// The first value traced for each (range, generation): what a lookup by
    /// generation takes (SHARD.md §8, check 7).
    // D-098
    by_generation: BTreeMap<(u64, u64), Held>,
    /// Voters actually stated by a descriptor record, including one first seen on
    /// recovery. A creation alone is not evidence that a later removal committed.
    stated_voters: BTreeMap<(u64, u64), Vec<u64>>,
    /// Each replica's applied index as its node last traced it, by (node, range):
    /// a `RaftApply`'s index, a `RaftRecovered`'s `applied`, a creation's floor. A
    /// `RangeDescriptor` at or below it states a value the replica holds at an index
    /// it did not reach by that apply — a restatement or an install — and one above
    /// it is the apply's own change, traced before the apply's `RaftApply` (§8's fixed
    /// order).
    // D-107
    applied: BTreeMap<(u64, u64), u64>,
    /// The nodes that closed their restatement (`RangesRestated`) since their last
    /// crash: a statement on any other node is a restatement, which only names it.
    // D-107
    restated: BTreeSet<u64>,
    /// Every statement a value is held to, per range: a restatement and an install,
    /// each at its index. Judged when it is traced and again at every later value of
    /// its range, so a value traced after it at or below its index is held to it too.
    // D-107
    statements: BTreeMap<u64, Vec<Statement>>,
    /// How many statements were folded.
    stated: usize,
    violation: Option<String>,
}

/// A descriptor a replica stated at an index without changing the range's: a
/// restatement at its node's start, or an install (SHARD.md §8, check 7).
// D-107
#[derive(Clone, Debug)]
struct Statement {
    index: u64,
    held: Held,
    node: Option<u64>,
    what: &'static str,
}

impl Descriptors {
    /// The descriptor in force before `index` for `range`: the latest value at an index
    /// strictly below it.
    #[must_use]
    pub fn before(&self, range: u64, index: u64) -> Option<&Held> {
        self.by_range
            .get(&range)?
            .range(..index)
            .next_back()
            .map(|(_, held)| held)
    }

    /// The descriptor in force at `index` for `range`: the latest value at or below it.
    #[must_use]
    pub fn at(&self, range: u64, index: u64) -> Option<&Held> {
        self.by_range
            .get(&range)?
            .range(..=index)
            .next_back()
            .map(|(_, held)| held)
    }

    /// Whether any descriptor of any range has been folded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_range.is_empty()
    }

    /// How many statements — restatements and installs — have been folded, the
    /// first value traced at their index among them.
    // D-107
    #[must_use]
    pub fn statements(&self) -> usize {
        self.stated
    }

    /// The first value traced for `range` at `generation`.
    // D-098
    #[must_use]
    pub fn first_at_generation(&self, range: u64, generation: u64) -> Option<&Held> {
        self.by_generation.get(&(range, generation))
    }

    /// The descriptors replicas have stated for `range` at `generation` so far —
    /// restatements and installs, which are never values of the map: what check 16 lets
    /// a meta record wait on when no value of its generation has been traced yet (D-192).
    // D-192
    fn stated_at_generation(&self, range: u64, generation: u64) -> impl Iterator<Item = &Held> {
        self.statements
            .get(&range)
            .into_iter()
            .flatten()
            .map(|statement| &statement.held)
            .filter(move |held| held.generation == generation)
    }

    fn put(&mut self, range: u64, index: u64, held: Held, node: Option<u64>, what: &str) {
        let at = self.by_range.entry(range).or_default();
        match at.get(&index) {
            None => {
                self.by_generation
                    .entry((range, held.generation))
                    .or_insert_with(|| held.clone());
                at.insert(index, held);
                self.judge(range);
            }
            Some(agreed) if *agreed == held => {}
            Some(agreed) => {
                if self.violation.is_none() {
                    self.violation = Some(format!(
                        "descriptor agreement: node {node:?}'s replica of range {range} was \
                         {what} at index {index} with {held:?}, where the range's descriptor \
                         there is {agreed:?}"
                    ));
                }
            }
        }
    }

    /// A value a replica states at `index` without changing the range's: it must
    /// equal the map's latest value at or below `index` (SHARD.md §8, check 7).
    ///
    /// "Latest" is read at whatever point of the trace the two are both traced, in
    /// either order, and a statement is never a value of the map itself. One whose
    /// range holds no value at or below its index yet — a replica whose node crashed
    /// between a split's durable batch and its trace restates the right half before
    /// any replica has traced its creation — waits for one and is judged when it
    /// lands; it stays unjudged while none does. A statement ahead of every value at
    /// or below its index — of a later generation than the latest — waits the same way
    /// for the change it holds, and is a violation as soon as the range takes its
    /// generation past its index. Any other difference is a violation where it is
    /// seen. Until #166's review a statement with no value under it was put as the
    /// value there, judged against nothing, and made the first value of its
    /// generation, which check 16 reads (D-107). Check 16 reads statements too: a
    /// descriptor meta names at a (range, generation) of which no value has been traced
    /// yet, in either case above, waits if a statement there equals it exactly, and is
    /// held to that generation's first value when it lands (D-192).
    // D-107: check 7's restatement clause.
    fn state(&mut self, range: u64, index: u64, held: Held, node: Option<u64>, what: &'static str) {
        self.stated += 1;
        self.statements.entry(range).or_default().push(Statement {
            index,
            held,
            node,
            what,
        });
        self.judge(range);
    }

    /// Judges every statement of `range` against the map as it stands.
    // D-107
    fn judge(&mut self, range: u64) {
        if self.violation.is_some() {
            return;
        }
        let (Some(statements), Some(values)) =
            (self.statements.get(&range), self.by_range.get(&range))
        else {
            return;
        };
        let mut violation = None;
        for statement in statements {
            let Some((_, agreed)) = values.range(..=statement.index).next_back() else {
                continue;
            };
            if *agreed == statement.held {
                continue;
            }
            let (index, held, node, what) = (
                statement.index,
                &statement.held,
                statement.node,
                statement.what,
            );
            if held.generation > agreed.generation {
                if let Some((taken, _)) = values
                    .range((Excluded(index), Unbounded))
                    .find(|(_, value)| value.generation == held.generation)
                {
                    violation = Some(format!(
                        "descriptor agreement: node {node:?}'s replica of range {range} was \
                         {what} at index {index} with {held:?}, a generation the range took \
                         only at index {taken}: a descriptor its applied index cannot hold"
                    ));
                    break;
                }
                continue;
            }
            violation = Some(format!(
                "descriptor agreement: node {node:?}'s replica of range {range} was {what} at \
                 index {index} with {held:?}, where the range's descriptor there is {agreed:?}"
            ));
            break;
        }
        if violation.is_some() {
            self.violation = violation;
        }
    }

    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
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
                if let Some(node) = node {
                    self.applied.insert((node, *range), *floor_index);
                }
                let held = Held {
                    start: start.clone(),
                    end: end.clone(),
                    generation: *generation,
                    voters: voters.clone(),
                    state: RangeState::Live,
                };
                match cause {
                    RangeCause::Bootstrap | RangeCause::Split => {
                        self.put(*range, *floor_index, held, node, "created");
                    }
                    // An install: a statement at its floor.
                    _ => self.state(*range, *floor_index, held, node, "installed"),
                }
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
                let held = Held {
                    start: start.clone(),
                    end: end.clone(),
                    generation: *generation,
                    voters: voters.clone(),
                    state: *state,
                };
                self.stated_voters
                    .entry((*range, *generation))
                    .or_insert_with(|| voters.clone());
                // A statement — the restatement at a node's start, or an install onto
                // an initialised replica — follows the `RaftRecovered` that states the
                // applied index it is read at; an apply's change comes before the
                // apply it belongs to (D-107).
                let stated = node
                    .and_then(|node| self.applied.get(&(node, *range)))
                    .is_some_and(|known| *applied <= *known);
                if stated {
                    let restating = node.is_some_and(|node| !self.restated.contains(&node));
                    let what = if restating { "restated" } else { "installed" };
                    self.state(*range, *applied, held, node, what);
                } else {
                    self.put(*range, *index, held, node, "changed");
                }
            }
            TraceEvent::RaftApply { range, index, .. } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *index);
                }
            }
            TraceEvent::RaftRecovered { range, applied, .. } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *applied);
                }
            }
            TraceEvent::RangesRestated { .. } => {
                if let Some(node) = node {
                    self.restated.insert(node);
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                if let Some(node) = node {
                    self.restated.remove(&node);
                }
            }
            _ => {}
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// What put a range among a node's spans, for check 8's created-twice clause's words:
/// a creation, with its cause and floor index, or a statement of its descriptor at an
/// applied index (a restatement, where the range was not held already).
// D-116
#[derive(Clone, Copy, Debug)]
enum Since {
    Created(RangeCause, u64),
    Stated(u64),
}

impl std::fmt::Display for Since {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Created(cause, floor) => {
                write!(f, "created by a {} at floor index {floor}", cause.as_str())
            }
            Self::Stated(applied) => write!(f, "stated at applied index {applied}"),
        }
    }
}

/// How an installed voter's wait for its right half ended (PROPOSED D-141).
// PROPOSED(D-141)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitEnded {
    /// The node created the right half: by its placeholder's install, or by any creation.
    Created,
    /// The node's restatement held the right half, with no creation of it traced since the
    /// wait opened: a crash cut R's install between its switch and its `RangeCreated`, or
    /// the split became known while the node was down after R was created on it. R is on
    /// its disk and its restart reopened it (PROPOSED D-141, round 3).
    Restated,
    /// The node's store was refused, which ends every obligation the clause puts on it.
    Refused,
}

/// Why a node owes a right half R (PROPOSED D-141), which the right half's clause's words
/// name.
// PROPOSED(D-141)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owes {
    /// Its replica of the parent applied the split: `RangeSplit`, a `RaftApply` of the
    /// split with effect `took`, or a restatement past the split that no install excused.
    Applied,
    /// It is an installed voter of the split and held R: from its creation of R or a
    /// restatement holding R, either of which ends its wait, or from the install itself
    /// where it already held R.
    Installed,
}

/// A voter of P's configuration at a split `s` whose replica of P was installed at or past
/// `s` since its node's last refusal, holding no right half R and having applied no `s`:
/// what the owner's reading R of D-107 gives a check of its own, R created on it within a
/// bound measured on the correct system. That bound fails the correct system on right
/// halves with no possible majority (#220), so the wait is measured and printed and no
/// bound on it is asserted until the owner rules (PROPOSED D-141). The wait opens at the
/// install's switch and ends at the node's creation of R, at a restatement of the node
/// that holds R, or at its refusal; a crash does not end it. From the creation or the
/// restatement that ends it the node owes R as a voter that applied `s` does, kept across
/// its restarts, so a voter given R, however R reached it, and then left without it is the
/// right half's clause's at its next restatement. No wait opens for an R the node removed
/// and has not held since: R moved off the node, and only another move brings it back. A
/// refusal of the node's store in between does not change that.
// PROPOSED(D-141)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstalledVoter {
    /// The node.
    pub node: u64,
    /// The split's parent, P.
    pub parent: u64,
    /// The split's index, `s`.
    pub index: u64,
    /// The right half, R.
    pub right: u64,
    /// The index the install put the node's P at, at or past `s`.
    pub installed_at: u64,
    /// The install's switch.
    pub since: Instant,
    /// Where and how the wait ended, `None` while it is open.
    pub ended: Option<(Instant, WaitEnded)>,
}

/// A restatement of P at or past a split `s` by a voter of P at `s` that had not applied
/// `s` since its last refusal, which the right half's clause did not read as an apply of
/// `s` because an install had put the node's P at or past `s` since that refusal when the
/// restatement stated it (PROPOSED D-141): where reading R and §8's reading differ. It
/// carries whether the node held R when its restatement closed. Where it held none, the
/// shape D-107 found the clause tripping on, §8's reading fails the restatement and
/// reading R does not; where it held R, the two give the same verdict, since the
/// installed voter owes R from the moment it holds it. A voter that applied `s` is never
/// recorded: it owes R from its apply under either reading. Nor is one that restated P
/// without an R it had removed: it owes that R under neither.
// PROPOSED(D-141)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Excused {
    /// The node.
    pub node: u64,
    /// The split's parent, P.
    pub parent: u64,
    /// The split's index, `s`.
    pub index: u64,
    /// The right half, R.
    pub right: u64,
    /// Whether the node held R when the restatement closed.
    pub held: bool,
}

/// Check 8, one owner per key on a node (SHARD.md §8), Stage C's four clauses, an
/// interval map per node folded from `RangeCreated`, `RangeDescriptor`,
/// `RangeRemoved`, `RangesRestated`, `NodeCrashed` and the node's `RaftRefused`.
///
/// **The overlap clause**: per node, the spans of its initialised replicas — every
/// creation, every descriptor applied, installed or restated, until the replica's
/// `RangeRemoved` — and after every event that changes one, taken in §8's fixed
/// orders, no two of a node's spans overlap. A crash forgets the node's spans and its
/// restatement states them again; a `RaftRefused` forgets them for good.
///
/// **The right half's clause**, under the owner's reading R of 2026-11-14 (PROPOSED
/// D-141): a node that is a voter of P's configuration at `s` whose replica of P has
/// applied `s`, traced as `RangeSplit` or as a `RaftApply` of `s` with effect `took`,
/// holds R initialised from then until a `RangeRemoved` of R or a `RaftRefused` on that
/// node, kept across its restarts: at the `RaftApply` of `s` (R's creation precedes it,
/// §8's fixed order) and at every `RangesRestated` after it, R is among the node's
/// spans. A restatement of P at an applied index at or past `s` is read as an apply of
/// `s` only where the node's replica of P had not been installed at or past `s` since the
/// node's last refusal when the restatement stated it: the crash between a split's
/// durable batch and its trace, which the restated form is there for. An install is the
/// switch's `RaftSnapshot { taken: false }` outside a restatement, at its last index, or
/// a switch a crash cut before that read-back (`SpanInstalled` naming P's Raft keys), at
/// the applied index the next restatement states P at. The voter installed past `s`
/// owes no R at its restatement while it has never held R; it is an installed voter
/// instead ([`OneOwnerPerKey::installed_voters`]), whose wait for its right half the
/// simulator measures and does not yet bound. From the moment it holds R — its creation
/// of R or a restatement holding R, either of which ends its wait, or the install itself
/// where R is already among its spans — it owes R as a voter that applied `s` does, kept
/// across its restarts. A split is known from the first replica to trace it — its
/// `RangeSplit` and, after it in the fixed order, its descriptor of P at `s`, which names
/// P's voters, or R's first `RangeCreated { cause: split }`, which names the voters of P's
/// plain configuration at `s`, whichever comes first (check 18 holds the two equal) — so the first voter to
/// apply it is asked at its own apply, R created or not, and a node that restated P at
/// or past `s` before any replica traced the split owes R from the moment one does:
/// one whose restatement closed without R is a violation then, unless it had removed R by
/// then. The clause for a node that is not a voter there, that it traces no creation of R,
/// is Stage D's (SHARD.md §12).
///
/// The obligation ends at R's `RangeRemoved`, and a restatement of P does not open it
/// again: P stays past `s` for good, so every later start states it there, long after a
/// move took R off the node. The restated form therefore stands in for the first apply of
/// `s` alone, one the node's trace does not hold. An apply that is traced always opens the
/// obligation. A node makes a second one after P itself moved off it and came back in a
/// checkpoint from below `s`, and that apply creates R again. P's own `RangeRemoved`
/// forgets what the fold knew of that replica of P, its applies, restatements and
/// installs, so a second apply that a crash cut from the trace is read off its restatement
/// as a first one is.
///
/// One case the clause gets wrong: a crash after a removal of R is durable and before its
/// `RangeRemoved` is traced. The restart rightly states no R, and the clause takes it for
/// lost. Nothing on this tree removes a replica yet. A removal has to be traced at the
/// switch that makes it durable, and the instant between the two is what remains.
///
/// **The install clause** (D-128): the spans an engine's install replaced,
/// from its `SpanInstalled`, overlap no span the node holds of a replica other than the
/// one installed. A descriptor says what a replica claims and a switch what it removes,
/// so the overlap clause, which folds descriptors, holds with every descriptor right and
/// another replica's keys gone: a span-less replica's switch that replaced
/// configuration's span. The replica installed is the one whose Raft interval, or a key
/// of it, is among the spans: the install's own, and a split's non-voter's step
/// (`RaftStore::apply_removing`), which removes the right span with P's own keys and is
/// no other replica's business.
///
/// **The created-twice clause**: a `RangeCreated` of R on a node whose spans already
/// hold R — created there, or restated there since its last crash, with no
/// `RangeRemoved` of R and no `RaftRefused` of the node between — is a violation,
/// whatever made either creation: a split's apply, an install or a bootstrap. It is
/// SHARD.md §5's "the apply asserts" that R is not "already initialised here", which
/// the overlap rule and a fresh right half's id make unreachable, asked of the trace
/// rather than of the node: as a node failure it stopped every voter of a split whose
/// id was taken twice before check 18 could read the reused id (D-109 §2),
/// and a fold stops nothing (D-116). It reads the spans the overlap clause
/// folds, which a crash forgets and the node's restatement states again: what the node
/// holds is what its trace has said since its last start, and a node that restates no R
/// holds none, which for a voter of R's split is the right half's clause's to see.
///
/// Each clause keeps its own verdict ([`OneOwnerPerKey::overlap_verdict`],
/// [`OneOwnerPerKey::right_half_verdict`], [`OneOwnerPerKey::install_verdict`],
/// [`OneOwnerPerKey::created_twice_verdict`]), so a scenario can read them apart.
// D-107: check 8's two Stage C clauses.
// D-128: and what a switch replaced.
// D-116: and the created-twice clause.
// PROPOSED(D-141): the right half's clause under reading R, and the installed voters.
// D-107: an obligation ends at the right half's removal, and a restatement of the parent
// opens it once.
#[derive(Clone, Debug, Default)]
pub struct OneOwnerPerKey {
    /// Per node, the span of every initialised replica it holds.
    spans: BTreeMap<u64, BTreeMap<u64, (Bytes, Bytes)>>,
    /// Per (node, range) in [`OneOwnerPerKey::spans`], what first put it there since the
    /// node's last crash, which the created-twice clause's words name.
    // D-116
    held_since: BTreeMap<(u64, u64), Since>,
    /// The nodes that closed their restatement since their last crash.
    restated: BTreeSet<u64>,
    /// The server each node is, from the `RaftRecovered` its restatement traces.
    servers: BTreeMap<u64, u64>,
    /// Every split that took effect, by (parent, index): the right half and the
    /// voters of the parent's configuration there, from the first replica to trace
    /// it — its descriptor of the parent at the split, or R's first creation.
    splits: BTreeMap<(u64, u64), (u64, Vec<u64>)>,
    /// Per node, the split its last `RangeSplit` named — (parent, index, right) —
    /// until the node's descriptor of the parent at that index, which follows it in
    /// §8's fixed order, says who its voters were.
    splitting: BTreeMap<u64, (u64, u64, u64)>,
    /// Per node, the splits its replica of the parent applied, that replica being the one
    /// it holds: (parent, index).
    applied_splits: BTreeMap<u64, BTreeSet<(u64, u64)>>,
    /// The replicas a node removed and has not held since: (node, range).
    released: BTreeSet<(u64, u64)>,
    /// Per (node, range), the applied index the node's last restatement stated the
    /// range at, since its last refusal: the restated form, read again when a split
    /// of the range becomes known after it. Beside it, the highest index an install had
    /// put the replica at since the node's last refusal when the restatement stated it,
    /// which is what decides whether a split known later reads it as an apply.
    // PROPOSED(D-141): and the install as it stood at the restatement.
    restated_at: BTreeMap<(u64, u64), (u64, Option<u64>)>,
    /// Per node, the ranges it held at its last `RangesRestated`.
    restated_with: BTreeMap<u64, BTreeSet<u64>>,
    /// Per node, the right halves it must hold: right to (parent, index, why).
    // PROPOSED(D-141): and why it owes it.
    owed: BTreeMap<u64, BTreeMap<u64, (u64, u64, Owes)>>,
    /// Installs read off a restatement, a crash having cut their switch before its
    /// read-back, counted over the fold (PROPOSED D-141).
    // PROPOSED(D-141)
    crash_cut_installs: usize,
    /// Per (node, range), the highest index an install put the node's replica of the
    /// range at since the node's last refusal, and the instant of that install's switch.
    // PROPOSED(D-141)
    installed: BTreeMap<(u64, u64), (u64, Instant)>,
    /// Per (node, range), an install whose switch the node traced (`SpanInstalled`) and
    /// whose read-back (`RaftSnapshot { taken: false }`) it has not traced yet: the
    /// switch's instant.
    // PROPOSED(D-141)
    switching: BTreeMap<(u64, u64), Instant>,
    /// Per (node, range), a switch a crash cut before its read-back: its index is the
    /// applied index the node's next restatement states the range at.
    // PROPOSED(D-141)
    switched_unread: BTreeMap<(u64, u64), Instant>,
    /// Installs read off a restatement — (node, range, applied, the switch's instant) —
    /// whose installed voters are opened when the restatement closes, the node's spans
    /// then complete.
    // PROPOSED(D-141)
    restated_installs: Vec<(u64, u64, u64, Instant)>,
    /// Every installed voter, in the order its wait opened.
    // PROPOSED(D-141)
    installed_voters: Vec<InstalledVoter>,
    /// Per node, the splits whose restated form an install since the node's last refusal
    /// excused in its open restatement: (parent, index, right).
    // PROPOSED(D-141)
    excusing: BTreeMap<u64, Vec<(u64, u64, u64)>>,
    /// Every restatement of a voter's P past a split it had not applied, which the
    /// restated form did not read as an apply, P having been installed at or past the
    /// split since the node's last refusal ([`Excused`]).
    // PROPOSED(D-141)
    excused: Vec<Excused>,
    overlap: Option<String>,
    right_half: Option<String>,
    // D-128
    install: Option<String>,
    // D-116
    created_twice: Option<String>,
}

/// The group whose Raft state `key` is, by the layout of `KeyPrefix::group`: `None` for a
/// key of any other tenant.
// D-128
fn raft_group_of(key: &[u8]) -> Option<u64> {
    let (tenant, rest) = key.split_first_chunk::<8>()?;
    if u64::from_be_bytes(*tenant) != RAFT_TENANT {
        return None;
    }
    let (group, _) = rest.split_first_chunk::<8>()?;
    Some(u64::from_be_bytes(*group))
}

impl OneOwnerPerKey {
    fn server_of(&self, node: u64) -> u64 {
        self.servers.get(&node).copied().unwrap_or(node)
    }

    /// Records that `node`'s replica of `parent` applied the split at `index`, and
    /// what it then owes, where the split is known.
    fn applied_split(&mut self, node: u64, parent: u64, index: u64) {
        self.applied_splits
            .entry(node)
            .or_default()
            .insert((parent, index));
        self.owe(node, parent, index);
    }

    /// Records that `node` stated its replica of `parent` at or past the split at `index`,
    /// with no install past it: the restated form of an apply a crash cut from the trace.
    /// A split the replica is known to have applied is none of those. What the node owed
    /// for it ended at the right half's removal, if it has ended.
    fn restated_split(&mut self, node: u64, parent: u64, index: u64) {
        let known = self
            .applied_splits
            .get(&node)
            .is_some_and(|applied| applied.contains(&(parent, index)));
        if !known {
            self.applied_split(node, parent, index);
        }
    }

    /// `node` removed its replica of `range`: what that replica applied, restated and had
    /// installed goes with it. A replica a later move puts there starts from its own
    /// install, and owes for what it applies itself.
    fn forget_parent(&mut self, node: u64, range: u64) {
        let replica = (node, range);
        if let Some(applied) = self.applied_splits.get_mut(&node) {
            applied.retain(|(parent, _)| *parent != range);
        }
        if self
            .splitting
            .get(&node)
            .is_some_and(|(parent, ..)| *parent == range)
        {
            self.splitting.remove(&node);
        }
        self.restated_at.remove(&replica);
        self.installed.remove(&replica);
        // The removal's own switch names the range's Raft keys, as an install's does.
        self.switching.remove(&replica);
        self.switched_unread.remove(&replica);
        self.restated_installs
            .retain(|(of, parent, ..)| (*of, *parent) != replica);
        if let Some(excusing) = self.excusing.get_mut(&node) {
            excusing.retain(|(parent, ..)| *parent != range);
        }
    }

    fn owe(&mut self, node: u64, parent: u64, index: u64) {
        let server = self.server_of(node);
        if let Some((right, voters)) = self.splits.get(&(parent, index))
            && voters.contains(&server)
        {
            self.owed
                .entry(node)
                .or_default()
                .insert(*right, (parent, index, Owes::Applied));
        }
    }

    /// `node`, an installed voter of the split of `parent` at `index`, holds `right` from
    /// here: it owes it from now on, across its restarts, as a voter that applied the split
    /// does, unless it already owes it from an apply (PROPOSED D-141).
    // PROPOSED(D-141)
    fn owe_installed(&mut self, node: u64, parent: u64, index: u64, right: u64) {
        self.owed
            .entry(node)
            .or_default()
            .entry(right)
            .or_insert((parent, index, Owes::Installed));
    }

    /// The split of `parent` at `index` into `right` is known from here, with the
    /// voters of the parent's configuration at it: every node whose replica of the
    /// parent applied it, or restated the parent at or past it since its last refusal
    /// with no install at or past it then, owes the right half, and one whose
    /// restatement has already closed without it is a violation now. A node that restated
    /// the parent and has removed the right half since owes nothing.
    fn register(&mut self, parent: u64, index: u64, right: u64, voters: &[u64]) {
        if self.splits.contains_key(&(parent, index)) {
            return;
        }
        self.splits
            .insert((parent, index), (right, voters.to_vec()));
        let applied: Vec<u64> = self
            .applied_splits
            .iter()
            .filter(|(_, splits)| splits.contains(&(parent, index)))
            .map(|(node, _)| *node)
            .collect();
        for node in applied {
            self.owe(node, parent, index);
        }
        // PROPOSED(D-141): the restated form is read as an apply only where no install had
        // put the node's P at or past the split when the restatement stated it; an install
        // after the restatement excuses nothing in it.
        let restated: Vec<(u64, bool)> = self
            .restated_at
            .iter()
            .filter(|((_, range), (applied, _))| *range == parent && *applied >= index)
            .map(|((node, _), (_, installed))| {
                (*node, installed.is_some_and(|installed| installed >= index))
            })
            .collect();
        for (node, installed_then) in restated {
            if installed_then {
                let held = self
                    .restated_with
                    .get(&node)
                    .is_some_and(|held| held.contains(&right));
                if self.restated.contains(&node) {
                    self.excuse(node, parent, index, right, held);
                } else {
                    self.excusing
                        .entry(node)
                        .or_default()
                        .push((parent, index, right));
                }
                continue;
            }
            if self.released.contains(&(node, right)) {
                // It applied the split, and its debt ended at that removal, before the
                // split was known. Its next restatement must not open it.
                self.applied_splits
                    .entry(node)
                    .or_default()
                    .insert((parent, index));
                continue;
            }
            self.restated_split(node, parent, index);
            let owed = self
                .owed
                .get(&node)
                .is_some_and(|owed| owed.contains_key(&right));
            let held = self
                .restated_with
                .get(&node)
                .is_some_and(|held| held.contains(&right));
            if self.right_half.is_none() && owed && self.restated.contains(&node) && !held {
                self.right_half = Some(Self::missing(
                    node,
                    parent,
                    index,
                    right,
                    Owes::Applied,
                    "at its restatement",
                ));
            }
        }
        // PROPOSED(D-141): a node whose P an install put at or past the split, and which
        // has not applied it (above, its restated form included), is an installed voter
        // from that install, or owes R from it where it already holds R.
        let installed: Vec<(u64, u64, Instant)> = self
            .installed
            .iter()
            .filter(|((_, range), (at, _))| *range == parent && *at >= index)
            .map(|((node, _), (at, since))| (*node, *at, *since))
            .collect();
        for (node, at, since) in installed {
            self.open_installed_voters(node, parent, at, since);
        }
    }

    /// Whether an install put `node`'s replica of `parent` at or past `index` since the
    /// node's last refusal (PROPOSED D-141).
    // PROPOSED(D-141)
    fn installed_past(&self, node: u64, parent: u64, index: u64) -> bool {
        self.installed
            .get(&(node, parent))
            .is_some_and(|(at, _)| *at >= index)
    }

    /// Records the restated form excused for `node`'s split of `parent` at `index`, with
    /// whether it held `right` when its restatement closed, where the node is a voter there
    /// and has not applied the split since its last refusal ([`Excused`]), and lacks no
    /// `right` it had removed.
    // PROPOSED(D-141)
    fn excuse(&mut self, node: u64, parent: u64, index: u64, right: u64, held: bool) {
        let server = self.server_of(node);
        let applied = self
            .applied_splits
            .get(&node)
            .is_some_and(|applied| applied.contains(&(parent, index)));
        let released = !held && self.released.contains(&(node, right));
        if !applied
            && !released
            && self
                .splits
                .get(&(parent, index))
                .is_some_and(|(_, voters)| voters.contains(&server))
        {
            self.excused.push(Excused {
                node,
                parent,
                index,
                right,
                held,
            });
        }
    }

    /// An install put `node`'s replica of `range` at `index`, its switch at `since`: the
    /// highest index since the node's last refusal is kept (PROPOSED D-141).
    // PROPOSED(D-141)
    fn record_install(&mut self, node: u64, range: u64, index: u64, since: Instant) {
        let entry = self
            .installed
            .entry((node, range))
            .or_insert((index, since));
        if index > entry.0 {
            *entry = (index, since);
        }
    }

    /// For every split of `range` at or below `at` that is known, of whose parent's
    /// configuration `node` is a voter there, and that the node has not applied: where the
    /// node holds the right half, it owes it from here (`owe_installed`); where it does
    /// not, a wait opens, unless one is already open for it or the node removed it
    /// (PROPOSED D-141).
    // PROPOSED(D-141)
    fn open_installed_voters(&mut self, node: u64, range: u64, at: u64, since: Instant) {
        let server = self.server_of(node);
        let held = self.spans.get(&node);
        let applied = self.applied_splits.get(&node);
        let mut holding = Vec::new();
        let mut opened = Vec::new();
        for ((_, index), (right, voters)) in self.splits.range((range, 0)..=(range, at)) {
            if !voters.contains(&server)
                || applied.is_some_and(|applied| applied.contains(&(range, *index)))
            {
                continue;
            }
            if held.is_some_and(|held| held.contains_key(right)) {
                holding.push((*index, *right));
            } else if !self.released.contains(&(node, *right))
                && !self
                    .installed_voters
                    .iter()
                    .any(|wait| wait.node == node && wait.right == *right && wait.ended.is_none())
            {
                opened.push(InstalledVoter {
                    node,
                    parent: range,
                    index: *index,
                    right: *right,
                    installed_at: at,
                    since,
                    ended: None,
                });
            }
        }
        self.installed_voters.extend(opened);
        for (index, right) in holding {
            self.owe_installed(node, range, index, right);
        }
    }

    /// Ends `node`'s open waits for `right`, or for every right half where `right` is
    /// `None`, at `at`. A wait the node's creation of its right half ends, or its
    /// restatement holding it, leaves the node owing that right half from here
    /// (`owe_installed`) (PROPOSED D-141).
    // PROPOSED(D-141)
    fn end_installed_voters(&mut self, node: u64, right: Option<u64>, at: Instant, how: WaitEnded) {
        let mut given = Vec::new();
        for wait in &mut self.installed_voters {
            if wait.node == node
                && wait.ended.is_none()
                && right.is_none_or(|right| wait.right == right)
            {
                wait.ended = Some((at, how));
                if how != WaitEnded::Refused {
                    given.push((wait.parent, wait.index, wait.right));
                }
            }
        }
        for (parent, index, right) in given {
            self.owe_installed(node, parent, index, right);
        }
    }

    /// `node` holds `right` again after it removed it: it owes it from here, as it did before.
    fn owe_again(&mut self, node: u64, right: u64) {
        let server = self.server_of(node);
        let split = self
            .splits
            .iter()
            .find(|(_, (half, _))| *half == right)
            .map(|(&(parent, index), (_, voters))| (parent, index, voters.contains(&server)));
        let Some((parent, index, true)) = split else {
            return;
        };
        let applied = self
            .applied_splits
            .get(&node)
            .is_some_and(|applied| applied.contains(&(parent, index)));
        if applied {
            self.owe(node, parent, index);
        } else if self.installed_past(node, parent, index) {
            self.owe_installed(node, parent, index, right);
        }
    }

    /// The right half's clause's words for `node` lacking `right`, owed for `why`.
    fn missing(node: u64, parent: u64, index: u64, right: u64, why: Owes, at: &str) -> String {
        let owes = match why {
            Owes::Applied => format!("its replica of range {parent} has applied it"),
            // PROPOSED(D-141)
            Owes::Installed => format!(
                "an install put its replica of range {parent} at or past it, after which the \
                 node held the right half"
            ),
        };
        format!(
            "one owner per key: node {node} is a voter of range {parent}'s configuration at \
             its split at index {index}, {owes}, and {at} it holds no replica of the right \
             half {right} (SHARD.md §8, check 8)"
        )
    }

    /// `node` holds `range` over `[start, end)` from here: no other of its spans may
    /// overlap it. `since` is the record that put it there, where it was not already.
    fn hold(&mut self, node: u64, range: u64, start: &Bytes, end: &Bytes, since: Since) {
        self.held_since.entry((node, range)).or_insert(since);
        if self.released.remove(&(node, range)) {
            self.owe_again(node, range);
        }
        let held = self.spans.entry(node).or_default();
        held.insert(range, (start.clone(), end.clone()));
        if self.overlap.is_some() {
            return;
        }
        if let Some((other, (from, to))) = held
            .iter()
            .find(|(other, (from, to))| **other != range && from < end && start < to)
        {
            self.overlap = Some(format!(
                "one owner per key: node {node}'s replica of range {range} over [{start:?}, \
                 {end:?}) overlaps its replica of range {other} over [{from:?}, {to:?}) \
                 (SHARD.md §5, §8: no two of a node's spans overlap)"
            ));
        }
    }

    /// An install on `node` replaced `spans`: none of its keyspace spans may overlap a
    /// span the node holds of a replica other than the one installed. The replica is
    /// named by the Raft keys among the spans (`raft_group_of`).
    // D-128
    fn replaced(&mut self, node: u64, spans: &[(Bytes, Bytes)]) {
        if self.install.is_some() {
            return;
        }
        let Some(held) = self.spans.get(&node) else {
            return;
        };
        let installed: BTreeSet<u64> = spans
            .iter()
            .filter_map(|(start, _)| raft_group_of(start))
            .collect();
        self.install = spans
            .iter()
            .filter(|(start, _)| raft_group_of(start).is_none())
            .find_map(|(start, end)| {
                held.iter()
                    .find(|(other, (from, to))| {
                        !installed.contains(other) && from < end && start < to
                    })
                    .map(|(other, (from, to))| {
                        let of = installed.first().map_or_else(
                            || "no range".to_owned(),
                            |range| format!("range {range}"),
                        );
                        format!(
                            "one owner per key: an install of {of} on node {node} replaced \
                             [{start:?}, {end:?}), which overlaps its replica of range {other} \
                             over [{from:?}, {to:?}) and removes that replica's keys (SHARD.md \
                             §5, §8; §11, storage 5: an install replaces its own span's keys)"
                        )
                    })
            });
    }

    /// The first right half `node` owes and does not hold, as a violation.
    fn owed_and_missing(&self, node: u64, at: &str) -> Option<String> {
        let held = self.spans.get(&node);
        self.owed
            .get(&node)?
            .iter()
            .find_map(|(right, (parent, index, why))| {
                (!held.is_some_and(|held| held.contains_key(right)))
                    .then(|| Self::missing(node, *parent, *index, *right, *why, at))
            })
    }

    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RaftRecovered { server, .. } => {
                self.servers.insert(node, *server);
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                start,
                end,
                voters,
                floor_index,
                ..
            } => {
                // D-116: the created-twice clause, asked before the creation
                // is held.
                if self.created_twice.is_none()
                    && let Some(since) = self.held_since.get(&(node, *range))
                {
                    self.created_twice = Some(format!(
                        "one owner per key: node {node} traced a `RangeCreated {{ cause: {} }}` \
                         of range {range} at floor index {floor_index} while it holds range \
                         {range} initialised, {since}, with no `RangeRemoved` of it, crash or \
                         refusal of the node between: a replica created twice on one node \
                         (SHARD.md §5, the apply's \"R already initialised here\"; §8, check 8)",
                        cause.as_str()
                    ));
                }
                self.hold(
                    node,
                    *range,
                    start,
                    end,
                    Since::Created(*cause, *floor_index),
                );
                // PROPOSED(D-141): an installed voter's wait ends at its node's creation
                // of the right half, whatever makes it.
                self.end_installed_voters(node, Some(*range), record.at, WaitEnded::Created);
                if *cause == RangeCause::Split
                    && let Some(parent) = parent
                {
                    self.register(*parent, *floor_index, *range, voters);
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied,
                start,
                end,
                voters,
                ..
            } => {
                self.hold(node, *range, start, end, Since::Stated(*applied));
                // A split's own change of P, after its `RangeSplit`: the split is
                // known from here, with P's voters at it, whether or not R is
                // created after (D-107, #166's review).
                if let Some(&(parent, at, right)) = self.splitting.get(&node)
                    && (parent, at) == (*range, *index)
                {
                    self.splitting.remove(&node);
                    self.register(parent, at, right, voters);
                }
                // A restatement of P at an applied index at or past a split of P: the
                // splits known now, and any that becomes known later (`register`).
                if !self.restated.contains(&node) {
                    // PROPOSED(D-141): a switch a crash cut before its read-back put P
                    // where this restatement states it.
                    if let Some(since) = self.switched_unread.remove(&(node, *range)) {
                        self.record_install(node, *range, *applied, since);
                        self.restated_installs.push((node, *range, *applied, since));
                        self.crash_cut_installs += 1;
                    }
                    let installed = self.installed.get(&(node, *range)).map(|(at, _)| *at);
                    self.restated_at
                        .insert((node, *range), (*applied, installed));
                    let splits: Vec<(u64, u64)> = self
                        .splits
                        .range((*range, 0)..=(*range, *applied))
                        .map(|((_, index), (right, _))| (*index, *right))
                        .collect();
                    for (index, right) in splits {
                        // PROPOSED(D-141): reading R. P installed at or past the split
                        // since the node's last refusal is no apply of it.
                        if self.installed_past(node, *range, index) {
                            self.excusing
                                .entry(node)
                                .or_default()
                                .push((*range, index, right));
                        } else {
                            self.restated_split(node, *range, index);
                        }
                    }
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                self.applied_split(node, *range, *index);
                self.splitting.insert(node, (*range, *index, *right));
                // PROPOSED(D-141): a non-voter's step switches P's keys with the right
                // span's, and is no install.
                self.switching.remove(&(node, *range));
            }
            // PROPOSED(D-141): an install's read-back, outside a restatement, which
            // states the store's snapshot with the same event.
            TraceEvent::RaftSnapshot {
                range,
                last_index,
                taken: false,
                ..
            } if self.restated.contains(&node) => {
                let since = self.switching.remove(&(node, *range)).unwrap_or(record.at);
                self.record_install(node, *range, *last_index, since);
                self.open_installed_voters(node, *range, *last_index, since);
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: ApplyEffect::Took,
                ..
            } if self.splits.contains_key(&(*range, *index)) => {
                self.applied_split(node, *range, *index);
                if self.right_half.is_none() {
                    self.right_half =
                        self.owed_and_missing(node, &format!("at its apply of {index}"));
                }
            }
            // D-128
            TraceEvent::SpanInstalled { spans, .. } => {
                self.replaced(node, spans);
                // PROPOSED(D-141): the switch of an install of each range whose Raft
                // keys it names, read back at its `RaftSnapshot` unless a crash cuts it.
                if self.restated.contains(&node) {
                    for range in spans.iter().filter_map(|(start, _)| raft_group_of(start)) {
                        self.switching.entry((node, range)).or_insert(record.at);
                    }
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(held) = self.spans.get_mut(&node) {
                    held.remove(range);
                }
                self.held_since.remove(&(node, *range));
                if let Some(owed) = self.owed.get_mut(&node) {
                    owed.remove(range);
                }
                self.released.insert((node, *range));
                self.forget_parent(node, *range);
            }
            TraceEvent::NodeCrashed { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.restated.remove(&node);
                self.splitting.remove(&node);
                // PROPOSED(D-141): a switch with no read-back yet is read off the next
                // restatement, and so is one a restatement the crash cut had read.
                let cut: Vec<((u64, u64), Instant)> = self
                    .switching
                    .iter()
                    .filter(|((of, _), _)| *of == node)
                    .map(|(key, at)| (*key, *at))
                    .collect();
                for (key, at) in cut {
                    self.switching.remove(&key);
                    self.switched_unread.entry(key).or_insert(at);
                }
                for (of, range, _, at) in &self.restated_installs {
                    if *of == node {
                        self.switched_unread.entry((node, *range)).or_insert(*at);
                    }
                }
                self.restated_installs.retain(|(of, ..)| *of != node);
                self.excusing.remove(&node);
            }
            TraceEvent::RaftRefused { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.owed.remove(&node);
                self.applied_splits.remove(&node);
                self.splitting.remove(&node);
                self.restated_at.retain(|(of, _), _| *of != node);
                self.restated_with.remove(&node);
                // PROPOSED(D-141): installs count since the last refusal, and a refusal
                // ends every wait.
                self.installed.retain(|(of, _), _| *of != node);
                self.switching.retain(|(of, _), _| *of != node);
                self.switched_unread.retain(|(of, _), _| *of != node);
                self.restated_installs.retain(|(of, ..)| *of != node);
                self.excusing.remove(&node);
                self.end_installed_voters(node, None, record.at, WaitEnded::Refused);
            }
            TraceEvent::RangesRestated { .. } => {
                self.restated.insert(node);
                let held: BTreeSet<u64> = self
                    .spans
                    .get(&node)
                    .map(|held| held.keys().copied().collect())
                    .unwrap_or_default();
                self.restated_with.insert(node, held);
                if self.right_half.is_none() {
                    self.right_half = self.owed_and_missing(node, "at its restatement");
                }
                // PROPOSED(D-141): what reading R excused in this restatement, and the
                // installed voters a crash-cut switch makes, now the spans are complete.
                for (parent, index, right) in self.excusing.remove(&node).unwrap_or_default() {
                    let held = self
                        .spans
                        .get(&node)
                        .is_some_and(|held| held.contains_key(&right));
                    self.excuse(node, parent, index, right, held);
                }
                let installs: Vec<(u64, u64, u64, Instant)> = self
                    .restated_installs
                    .iter()
                    .filter(|(of, ..)| *of == node)
                    .copied()
                    .collect();
                self.restated_installs.retain(|(of, ..)| *of != node);
                for (_, range, applied, since) in installs {
                    self.open_installed_voters(node, range, applied, since);
                }
                self.switched_unread.retain(|(of, _), _| *of != node);
                // PROPOSED(D-141), round 3: a wait whose right half this restatement holds
                // ends here, and the node owes R from here, however R reached it: a crash
                // that cut R's install between its switch and its `RangeCreated`, or a
                // split that became known while the node was down after R's creation.
                let given: Vec<u64> = self
                    .installed_voters
                    .iter()
                    .filter(|wait| wait.node == node && wait.ended.is_none())
                    .map(|wait| wait.right)
                    .filter(|right| {
                        self.spans
                            .get(&node)
                            .is_some_and(|held| held.contains_key(right))
                    })
                    .collect();
                for right in given {
                    self.end_installed_voters(node, Some(right), record.at, WaitEnded::Restated);
                }
            }
            _ => {}
        }
    }

    /// Every installed voter the fold has seen, in the order its wait opened (PROPOSED
    /// D-141): what the simulator measures of the right half's arrival, which no test
    /// asserts a bound on until the owner rules.
    // PROPOSED(D-141)
    #[must_use]
    pub fn installed_voters(&self) -> &[InstalledVoter] {
        &self.installed_voters
    }

    /// Every restatement past a split by a voter that had not applied it, which the right
    /// half's clause excused because an install had put the voter's P at or past it since
    /// its last refusal ([`Excused`], PROPOSED D-141).
    // PROPOSED(D-141)
    #[must_use]
    pub fn excused(&self) -> &[Excused] {
        &self.excused
    }

    /// How many installs the fold read off a restatement, a crash having cut the switch
    /// before its read-back (PROPOSED D-141). A split's non-voter step, whose
    /// `SpanInstalled` names P's Raft keys, is read so too where a crash falls between it
    /// and its `RangeSplit`: as an install of P at that split, of which the node is no
    /// voter, so it excuses nothing there and opens no wait for it, and it is below every
    /// later split of P.
    // PROPOSED(D-141)
    #[must_use]
    pub fn crash_cut_installs(&self) -> usize {
        self.crash_cut_installs
    }

    /// The overlap clause's first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn overlap_verdict(&self) -> Result<(), String> {
        self.overlap.clone().map_or(Ok(()), Err)
    }

    /// The right half's clause's first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn right_half_verdict(&self) -> Result<(), String> {
        self.right_half.clone().map_or(Ok(()), Err)
    }

    /// The install clause's first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-128
    pub fn install_verdict(&self) -> Result<(), String> {
        self.install.clone().map_or(Ok(()), Err)
    }

    /// The created-twice clause's first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-116
    pub fn created_twice_verdict(&self) -> Result<(), String> {
        self.created_twice.clone().map_or(Ok(()), Err)
    }

    /// Every clause's first violation, the overlap clause's first, then the install
    /// clause's, then the created-twice clause's, then the right half's.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.overlap_verdict()?;
        self.install_verdict()?;
        self.created_twice_verdict()?;
        self.right_half_verdict()
    }
}

/// Check 9, serving within span, over check 7's map.
#[derive(Clone, Debug, Default)]
pub struct ServingWithinSpan {
    violation: Option<String>,
}

impl ServingWithinSpan {
    /// Folds one record against `descriptors` as they stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        match &record.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                key: Some(key),
                effect,
                ..
            } => {
                let encoded = user_key(key);
                let Some(held) = descriptors.before(*range, *index) else {
                    self.violation = Some(format!(
                        "serving within span: server {server} applied index {index} of range \
                         {range} for key {key:?} with no descriptor in force before it"
                    ));
                    return;
                };
                match effect {
                    ApplyEffect::Applied if !held.serves(&encoded) => {
                        self.violation = Some(format!(
                            "serving within span: server {server} applied index {index} of \
                             range {range} for key {key:?}, which its descriptor in force \
                             there ({held:?}) does not serve (SHARD.md §3, at apply)"
                        ));
                    }
                    ApplyEffect::OutOfSpan if held.serves(&encoded) => {
                        self.violation = Some(format!(
                            "serving within span: server {server} refused index {index} of \
                             range {range} for key {key:?} as out of span, which its \
                             descriptor in force there ({held:?}) serves"
                        ));
                    }
                    _ => {}
                }
            }
            // A read served by the root or the meta range is a lookup, which any key
            // may ask (SHARD.md §1, §3; Q36): check 16 holds meta to account.
            // D-098
            TraceEvent::RaftRead { range, .. } if RangeId(*range).is_system() => {}
            TraceEvent::RaftRead {
                server,
                range,
                key,
                applied,
                ..
            } => {
                let encoded = user_key(key);
                match descriptors.at(*range, *applied) {
                    Some(held) if held.serves(&encoded) => {}
                    held => {
                        self.violation = Some(format!(
                            "serving within span: server {server} served a read of {key:?} \
                             from range {range} at applied index {applied}, whose descriptor \
                             there ({held:?}) does not serve it (SHARD.md §3, at serving)"
                        ));
                    }
                }
            }
            _ => {}
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 10, owners' generations rise, over check 7's map.
#[derive(Clone, Debug, Default)]
pub struct GenerationsRise {
    /// Each (range, index) whose first applied write has been folded.
    seen: BTreeMap<(u64, u64), ()>,
    /// Per key, the (generation, range) that last wrote it.
    last: BTreeMap<Bytes, (u64, u64)>,
    violation: Option<String>,
}

impl GenerationsRise {
    /// Folds one record against `descriptors` as they stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let TraceEvent::RaftApply {
            range,
            index,
            key: Some(key),
            effect: ApplyEffect::Applied,
            ..
        } = &record.event
        else {
            return;
        };
        if self.seen.insert((*range, *index), ()).is_some() {
            return;
        }
        let Some(held) = descriptors.before(*range, *index) else {
            self.violation = Some(format!(
                "owners' generations: index {index} of range {range} wrote {key:?} with no \
                 descriptor in force before it"
            ));
            return;
        };
        let generation = held.generation;
        match self.last.get(key) {
            Some(&(last, by)) if generation < last || (by != *range && generation <= last) => {
                self.violation = Some(format!(
                    "owners' generations: range {range} wrote {key:?} at index {index} at \
                     generation {generation}, after range {by} wrote it at generation {last}: \
                     along the ownership of a key generations strictly rise (SHARD.md §1)"
                ));
            }
            _ => {
                self.last.insert(key.clone(), (generation, *range));
            }
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 18's range-id clause, the part that needs no split (SHARD.md §8; §5, Q17):
/// folding `RangeIdsLeased` by the first apply of each of range 0's indices, no two
/// grants share an id, and every replica's apply of an index grants what its first
/// apply did. The clause's other half — the right half of a split lies in a block
/// granted before it to the run of the node that led the parent — is [`SplitLineage`]'s,
/// which reads which node's run holds an id off this fold's grants
/// ([`IdsUnique::holders_of`], PROPOSED D-137).
///
/// **The grants are folded after the clause's own violation too**, and only the
/// violation's message is latched: the split clause reads them, and its verdict is its
/// own whatever this clause found ([`Checker::verdict_of`]). A fold that stopped at its
/// violation would freeze the grants the split clause reads, and every split whose right
/// half lies in a block granted after it would read "lies in no block" (D-106,
/// #163's review). The checker's one verdict is unchanged by it: this clause is asked
/// before the split clause.
// D-099
// D-106: the grants folded after the clause's violation.
#[derive(Clone, Debug, Default)]
pub struct IdsUnique {
    /// The grant at each index of range 0 by its first apply: node, run, first, last.
    granted: BTreeMap<u64, (u64, u64, u64, u64)>,
    /// Every non-empty block granted by the first apply of its index: its first id to
    /// its last, the node it went to and the run its refill carried, for each block that
    /// starts there. The blocks are disjoint while the clause holds, one to a first id; a
    /// block granted over another's ids is kept beside it, since it was granted all the
    /// same.
    // PROPOSED(D-137): each block kept with its run.
    blocks: BTreeMap<u64, Vec<(u64, u64, u64)>>,
    violation: Option<String>,
}

impl IdsUnique {
    fn fail(&mut self, what: String) {
        if self.violation.is_none() {
            self.violation = Some(what);
        }
    }

    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let TraceEvent::RangeIdsLeased {
            node,
            run,
            first,
            last,
            index,
        } = &record.event
        else {
            return;
        };
        let on = record.node.map(|node| u64::from(node.get()));
        let grant = (*node, *run, *first, *last);
        if let Some(seen) = self.granted.get(index) {
            // The first apply's grant is the index's; another replica's is no grant.
            if *seen != grant {
                let seen = *seen;
                self.fail(format!(
                    "range ids: index {index} of range 0 granted node {}'s run {} the block \
                     {}..={} at its first apply and node {node}'s run {run} the block \
                     {first}..={last} on {on:?}",
                    seen.0, seen.1, seen.2, seen.3
                ));
            }
            return;
        }
        self.granted.insert(*index, grant);
        if first > last {
            self.fail(format!(
                "range ids: index {index} of range 0 granted node {node} an empty block \
                 {first}..={last}"
            ));
            return;
        }
        // While the blocks are disjoint, one per first id and in order, a block that
        // shares an id with any of them shares one with the last that starts at or below
        // its own last id.
        if let Some((held_first, held)) = self.blocks.range(..=*last).next_back()
            && let Some(&(held_last, _, _)) =
                held.iter().find(|(held_last, _, _)| *held_last >= *first)
        {
            let held_first = *held_first;
            self.fail(format!(
                "range ids: the block {first}..={last} granted to node {node} at index {index} \
                 of range 0 shares ids with the block {held_first}..={held_last} granted before \
                 it (SHARD.md §5: blocks are disjoint)"
            ));
        }
        self.blocks
            .entry(*first)
            .or_default()
            .push((*last, *node, *run));
    }

    /// The blocks granted so far by the first apply of each index, as first id to the
    /// last id, the node and the run of each block that starts there.
    // D-106: the grants folded after the clause's violation.
    // PROPOSED(D-137): each block kept with its run.
    #[must_use]
    pub fn blocks(&self) -> &BTreeMap<u64, Vec<(u64, u64, u64)>> {
        &self.blocks
    }

    /// The holders of `id`: each block holding it as the node it was granted to and the
    /// run nonce its refill carried, in the order of the blocks' first ids — one at most
    /// while the blocks are disjoint, none if no block holds it.
    // D-106: the grants folded after the clause's violation.
    // PROPOSED(D-137): a holder is a node's run, not the node.
    #[must_use]
    pub fn holders_of(&self, id: u64) -> Vec<(u64, u64)> {
        self.blocks
            .range(..=id)
            .flat_map(|(_, held)| held.iter())
            .filter(|(last, _, _)| *last >= id)
            .map(|(_, node, run)| (*node, *run))
            .collect()
    }

    /// The first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// One configuration a range may have had in force from an index, as check 18's
/// history holds it (SHARD.md §8, check 11's history, which check 18 folds).
// D-106: check 18's configuration history keyed on the configuration in force.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Candidate {
    /// The configuration entry's term and payload hash, as the `RaftAppend` that put it
    /// in the log traced them; `None` for a configuration in force by construction, a
    /// range's creation at its floor, which no entry carries.
    entry: Option<(u64, u64)>,
    /// Whether it is joint.
    joint: bool,
    /// The voters, or the old voters while joint.
    voters: Vec<u64>,
}

/// Check 18's split clause (SHARD.md §8; §5), at the first apply of each split: with
/// P's descriptor before `s` `[x, y)` at g, P's value at `s` is `[x, k)` at g + 1 with
/// P's voters; R's `RangeCreated { cause: split }` is `[k, y)` at g + 1 with the voters
/// of P's plain configuration in force at `s`, floor index `s` and floor term 1 (Q20);
/// R is fresh — no `RangeCreated` of R and no `RangeSplit` naming R before that split's
/// first `RangeSplit` — and R lies in a block a `RangeIdsLeased` traced before it
/// granted to the node that led P in the split entry's term, under the run that node was
/// in when it took office (Q17). Every replica's `RangeSplit` of (P, `s`) names the same
/// right half and key.
///
/// **The run is compared, not only the node** (PROPOSED D-137, issue #222). §5's second
/// rule has a node take ids only from a block granted to its current run, and a node's
/// run is the nonce its start drew, which its `RangesRestated` states; a `NodeCrashed`
/// ends it. The leader of a term is one run of one node, since a restarted node takes
/// office again only in a later term, so the run is read where the leader traced
/// `RaftLeader` and held with that term. A split proposed before its node's restart and
/// first applied after it is read against the run that proposed it. Compared by the node
/// alone, a split out of a block of that node's earlier run passed unless an id was then
/// taken twice.
///
/// **The configuration in force at `s`** is the one the committed log puts there: the
/// latest configuration at or below `s` that the range committed. The core traces a
/// `RaftConfig` when it *appends* a configuration entry (`Raft::adopt`, RAFT.md §1), so
/// an entry that is later truncated and replaced at the same index was traced too, and
/// the first `RaftConfig` traced at an index is not the one in force (issue #138). So a
/// configuration is held with the entry that carried it — the term and hash of the
/// `RaftAppend` its own server traced just before it — and counts at an index only when
/// the range's first `RaftApply` there applied that entry. A `RaftConfig` traced with no
/// such append adds nothing. It can restate the configuration at startup, after
/// truncation, or after an install. An install replaces the replica's log and
/// ends any pairing with its previous append. On the correct node the install hold
/// prevents the old core from appending between snapshot read-back and recovery.
/// A snapshot take replaces no entry, so the pairing survives it. The configurations
/// no entry carries are a creation's: a
/// bootstrap's at index 0 and a right half's at its floor `s`, where its core starts from
/// P's configuration and traces none (`restore_compacted`), so a split of a right half
/// reads the configuration its creation names (issue #138).
// D-100
// D-106: check 18's configuration history keyed on the configuration in force.
#[derive(Clone, Debug, Default)]
pub struct SplitLineage {
    /// Each range's configurations by the index they are in force from, every one
    /// traced there, with the entry that carried it.
    configs: BTreeMap<u64, BTreeMap<u64, Vec<Candidate>>>,
    /// The entry each (range, server)'s last `RaftAppend` traced, until its next
    /// record of that replica's log or configuration: index, term and hash.
    appended: BTreeMap<(u64, u64), (u64, u64, u64)>,
    /// The entry each (range, index) holding a configuration was first applied as:
    /// its term and hash, the committed entry there (check 4).
    committed: BTreeMap<(u64, u64), (u64, u64)>,
    /// The leader of each (range, term), and the run it was in when it took office, as
    /// its node's last `RangesRestated` stated it; `None` where no start of that node had
    /// stated one.
    // PROPOSED(D-137): the run that led the term.
    leaders: BTreeMap<(u64, u64), (u64, Option<u64>)>,
    /// Each node's run, as its last `RangesRestated` stated it, until its `NodeCrashed`.
    // PROPOSED(D-137): the run stated at the node's start.
    runs: BTreeMap<u64, u64>,
    /// Ranges a `RangeCreated` or a `RangeSplit` has named.
    named: BTreeSet<u64>,
    /// The first `RangeSplit` of each (parent, index): the right half and the key.
    splits: BTreeMap<(u64, u64), (u64, Bytes)>,
    /// Splits whose values await the first `RaftApply` of (parent, index), which
    /// carries the split entry's term: (parent, index) to the right half.
    pending: BTreeMap<(u64, u64), u64>,
    /// The right halves' creations seen: right to (parent, floor index, floor term).
    creations: BTreeMap<u64, (Option<u64>, u64, u64)>,
    violation: Option<String>,
}

impl SplitLineage {
    fn fail(&mut self, what: String) {
        if self.violation.is_none() {
            self.violation = Some(format!("descriptor lineage: {what}"));
        }
    }

    /// The voters of `range`'s configuration in force at `index`, and whether it is
    /// joint: the latest at or below it that the range committed — carried by the entry
    /// the range first applied at its index, or in force by a creation.
    // D-106: check 18's configuration history keyed on the configuration in force.
    fn config_at(&self, range: u64, index: u64) -> Option<(bool, Vec<u64>)> {
        self.configs
            .get(&range)?
            .range(..=index)
            .rev()
            .find_map(|(at, candidates)| {
                let committed = self.committed.get(&(range, *at));
                candidates
                    .iter()
                    .find(|candidate| {
                        candidate.entry.is_none() || candidate.entry.as_ref() == committed
                    })
                    .map(|candidate| (candidate.joint, candidate.voters.clone()))
            })
    }

    /// Q6: a final plain configuration changes only the generation and voters.
    /// The entry's term and hash must be those of the apply: a candidate may
    /// have been overwritten at the same index before it committed.
    fn check_configuration(
        &mut self,
        range: u64,
        index: u64,
        configuration: &Candidate,
        descriptors: &Descriptors,
    ) {
        if RangeId(range).is_system() {
            return;
        }
        let previous = descriptors.before(range, index);
        let at = descriptors.at(range, index);
        let follows_joint = !configuration.joint
            && index
                .checked_sub(1)
                .and_then(|prior| self.config_at(range, prior))
                .is_some_and(|(joint, _)| joint);
        if !follows_joint {
            if at != previous {
                self.fail(format!("range {range}'s configuration at index {index} changed its descriptor before the final plain configuration"));
            }
            return;
        }
        let Some(mut expected) = previous.cloned() else {
            self.fail(format!(
                "range {range}'s final configuration at index {index} has no previous descriptor"
            ));
            return;
        };
        let Some(generation) = expected.generation.checked_add(1) else {
            self.fail(format!(
                "range {range}'s generation exhausted at index {index}"
            ));
            return;
        };
        expected.generation = generation;
        expected.voters.clone_from(&configuration.voters);
        if at != Some(&expected) {
            self.fail(format!("range {range}'s final configuration at index {index} left {at:?}, expected {expected:?}"));
        }
    }

    /// Holds `candidate` as one of `range`'s configurations from `index`.
    fn hold(&mut self, range: u64, index: u64, candidate: Candidate) {
        let held = self
            .configs
            .entry(range)
            .or_default()
            .entry(index)
            .or_default();
        if !held.contains(&candidate) {
            held.push(candidate);
        }
    }

    /// Folds one record against check 7's map and check 18's range-id clause as they
    /// stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors, ids: &IdsUnique) {
        if self.violation.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            // D-106: the configuration history keyed on the configuration in
            // force — each configuration held with the entry its own append traced.
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            } => {
                self.appended
                    .insert((*range, *server), (*index, *entry_term, *hash));
            }
            TraceEvent::RaftTruncate { server, range, .. }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                self.appended.remove(&(*range, *server));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                joint,
                ..
            } => {
                if let Some((appended, term, hash)) = self.appended.remove(&(*range, *server))
                    && appended == *index
                {
                    self.hold(
                        *range,
                        *index,
                        Candidate {
                            entry: Some((term, hash)),
                            joint: *joint,
                            voters: old.clone(),
                        },
                    );
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                // PROPOSED(D-137): the run that led the term.
                let run = self.runs.get(server).copied();
                self.leaders
                    .entry((*range, *term))
                    .or_insert((*server, run));
            }
            // PROPOSED(D-137): a node's run, from the start that stated it to its crash.
            TraceEvent::RangesRestated { run, .. } => {
                if let Some(node) = node {
                    self.runs.insert(node, *run);
                }
            }
            TraceEvent::NodeCrashed { node: crashed } => {
                self.runs.remove(&u64::from(crashed.get()));
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                voters,
                floor_index,
                floor_term,
                ..
            } => {
                if *cause == RangeCause::Split {
                    self.creations
                        .entry(*range)
                        .or_insert((*parent, *floor_index, *floor_term));
                } else {
                    self.named.insert(*range);
                }
                // A bootstrap's configuration at index 0 and a right half's at its
                // floor are in force by the creation, and no entry carries them; an
                // install's is its snapshot's, whose entries their own appends traced,
                // and a creation names no joint configuration's other half.
                // D-106: a right half's history seeded from its creation.
                if matches!(cause, RangeCause::Bootstrap | RangeCause::Split) {
                    self.hold(
                        *range,
                        *floor_index,
                        Candidate {
                            entry: None,
                            joint: false,
                            voters: voters.clone(),
                        },
                    );
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                key,
                index,
            } => {
                if let Some((agreed_right, agreed_key)) = self.splits.get(&(*range, *index)) {
                    if (*agreed_right, agreed_key) != (*right, key) {
                        self.fail(format!(
                            "node {node:?}'s replica of range {range} split at index {index} \
                             with right half {right} at {key:?}, where the first apply of that \
                             split had right half {agreed_right} at {agreed_key:?}"
                        ));
                    }
                    return;
                }
                if self.named.contains(right) {
                    self.fail(format!(
                        "range {range}'s split at index {index} names right half {right}, \
                         which a creation or a split had named before it (SHARD.md §5, Q17: \
                         the right half's id is fresh)"
                    ));
                    return;
                }
                self.named.insert(*range);
                self.named.insert(*right);
                self.splits.insert((*range, *index), (*right, key.clone()));
                self.pending.insert((*range, *index), *right);
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                hash,
                effect,
                ..
            } => {
                // The entry a range first applied at an index holding a configuration
                // is the committed one there (check 4 holds every later apply to it).
                // D-106: the configuration history keyed on the one in force.
                if let Some(candidates) = self
                    .configs
                    .get(range)
                    .and_then(|history| history.get(index))
                    && let std::collections::btree_map::Entry::Vacant(slot) =
                        self.committed.entry((*range, *index))
                {
                    slot.insert((*entry_term, *hash));
                    if let Some(configuration) = candidates
                        .iter()
                        .find(|candidate| candidate.entry == Some((*entry_term, *hash)))
                        .cloned()
                    {
                        self.check_configuration(*range, *index, &configuration, descriptors);
                    }
                }
                let Some(right) = self.pending.remove(&(*range, *index)) else {
                    return;
                };
                if *effect != ApplyEffect::Took {
                    self.fail(format!(
                        "range {range}'s split at index {index} was traced and its apply's \
                         effect is {effect:?}, not `took`"
                    ));
                    return;
                }
                let Some((_, key)) = self.splits.get(&(*range, *index)) else {
                    return;
                };
                let key = key.clone();
                self.check_values(*range, *index, right, &key, *entry_term, descriptors, ids);
            }
            _ => {}
        }
    }

    /// The values a split leaves, checked at its first apply (SHARD.md §8, check 18).
    #[allow(clippy::too_many_arguments)]
    fn check_values(
        &mut self,
        parent: u64,
        index: u64,
        right: u64,
        key: &Bytes,
        term: u64,
        descriptors: &Descriptors,
        ids: &IdsUnique,
    ) {
        let Some(before) = descriptors.before(parent, index).cloned() else {
            self.fail(format!(
                "range {parent} split at index {index} with no descriptor in force before it"
            ));
            return;
        };
        let Some(left) = descriptors.at(parent, index).cloned() else {
            self.fail(format!(
                "range {parent} split at index {index} and traced no descriptor of its own \
                 at that index"
            ));
            return;
        };
        let expected_left = Held {
            start: before.start.clone(),
            end: key.clone(),
            generation: before.generation + 1,
            voters: before.voters.clone(),
            state: before.state,
        };
        if left != expected_left {
            self.fail(format!(
                "range {parent}'s value at its split's index {index} is {left:?}, where \
                 {expected_left:?} is what the split leaves (SHARD.md §5)"
            ));
            return;
        }
        let Some((plain, voters)) = self
            .config_at(parent, index)
            .filter(|(joint, _)| !joint)
            .map(|(joint, voters)| (!joint, voters))
        else {
            self.fail(format!(
                "range {parent}'s split at index {index} took effect with no plain \
                 configuration in force at or below it (Q23)"
            ));
            return;
        };
        debug_assert!(plain);
        let Some(created) = descriptors.at(right, index).cloned() else {
            self.fail(format!(
                "range {parent}'s split at index {index} traced no creation of its right \
                 half {right} at that index"
            ));
            return;
        };
        let expected_right = Held {
            start: key.clone(),
            end: before.end.clone(),
            generation: before.generation + 1,
            voters,
            state: RangeState::Live,
        };
        if created != expected_right {
            self.fail(format!(
                "right half {right}'s creation at index {index} is {created:?}, where \
                 {expected_right:?} is what range {parent}'s split leaves (SHARD.md §5)"
            ));
            return;
        }
        match self.creations.get(&right) {
            Some((parent_named, floor_index, floor_term))
                if *parent_named == Some(parent) && *floor_index == index && *floor_term == 1 => {}
            Some((parent_named, floor_index, floor_term)) => {
                self.fail(format!(
                    "right half {right}'s creation names parent {parent_named:?} and floor \
                     ({floor_index}, {floor_term}), where the split of range {parent} at \
                     index {index} leaves ({index}, 1) (Q20)"
                ));
                return;
            }
            None => {
                self.fail(format!(
                    "right half {right} of range {parent}'s split at index {index} traced no \
                     `RangeCreated`"
                ));
                return;
            }
        }
        let Some((leader, run)) = self.leaders.get(&(parent, term)).copied() else {
            self.fail(format!(
                "range {parent}'s split at index {index} was proposed in term {term}, whose \
                 leader traced no `RaftLeader`"
            ));
            return;
        };
        // PROPOSED(D-137): the block's run compared with the run that led the term.
        let Some(run) = run else {
            self.fail(format!(
                "range {parent}'s split at index {index} was proposed in term {term}, which \
                 node {leader} took office in with no run stated: no `RangesRestated` of \
                 that node since its last crash (SHARD.md §5, Q17)"
            ));
            return;
        };
        let holders = ids.holders_of(right);
        if holders.contains(&(leader, run)) {
            return;
        }
        if let Some((_, other)) = holders.iter().find(|(node, _)| *node == leader) {
            self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in a \
                 block granted to node {leader}'s run {other}, where node {leader} led range \
                 {parent} in the split entry's term {term} in its run {run} (SHARD.md §5's \
                 second rule, Q17: a node takes ids only from a block of its current run)"
            ));
            return;
        }
        match holders.first() {
            Some((holder, _)) => self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in a \
                 block granted to node {holder}, where node {leader} led range {parent} in \
                 the split entry's term {term} (SHARD.md §5, Q17)"
            )),
            None => self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in no \
                 block a `RangeIdsLeased` granted before it (SHARD.md §5, Q17)"
            )),
        }
    }

    /// The first violation.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 16, the meta range never goes back and names only real descriptors, over
/// check 7's map.
// D-098
#[derive(Clone, Debug, Default)]
pub struct MetaNeverGoesBack {
    /// What meta names, as the sub-intervals its applies won: keyed by end, with the
    /// start, the generation and the meta index of the apply that named it.
    ///
    /// The index is what makes "from one meta index to the next" exact whatever order
    /// the replicas trace their applies in: a replica that applies an index below one
    /// already folded — a lagging follower, or a re-seeded replica of the meta range,
    /// whose state starts again at the bootstrap's index 0 (D-098) — is compared with
    /// the later index as an earlier one, and does not replace what it named
    /// (D-109).
    named: BTreeMap<Bytes, (Bytes, u64, u64)>,
    /// The descriptors meta named before check 7 traced any value of their (range,
    /// generation), each equal to a statement a replica had traced before the meta apply:
    /// waiting for that first value, and judged against it on the record that puts it
    /// (D-192). A crash between a durable apply and its trace leaves the restatement as
    /// the only record of a descriptor its holder may send (SHARD.md §1, §5).
    // D-192
    waiting: BTreeMap<(u64, u64), Vec<Waiting>>,
    /// How many named descriptors have waited, and how many of those the first value of
    /// their generation found equal.
    // D-192
    waited: usize,
    // D-192
    agreed: usize,
    violation: Option<String>,
}

/// A descriptor meta named that waits for check 7's first value of its generation.
// D-192
#[derive(Clone, Debug)]
struct Waiting {
    /// Its place among the descriptors that waited, in trace order.
    seq: usize,
    node: Option<u64>,
    index: u64,
    start: Bytes,
    end: Bytes,
    voters: Vec<u64>,
}

impl MetaNeverGoesBack {
    /// Folds one record against `descriptors` as they stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let (index, named) = match &record.event {
            TraceEvent::MetaApplied {
                index,
                descriptors: named,
            } => (index, named),
            // The records that can put a value at a (range, generation): the first one
            // judges what waited for it (D-192).
            TraceEvent::RangeCreated {
                range, generation, ..
            }
            | TraceEvent::RangeDescriptor {
                range, generation, ..
            } => {
                self.judge_waiting(*range, *generation, descriptors);
                return;
            }
            _ => return,
        };
        let node = record.node.map(|node| u64::from(node.get()));
        for meta in named {
            match descriptors.first_at_generation(meta.range, meta.generation) {
                // D-192: no value yet, but a replica stated exactly this descriptor
                // before the meta apply. The record waits for the value and is held to
                // it; the statement only lets it wait.
                None if descriptors
                    .stated_at_generation(meta.range, meta.generation)
                    .any(|held| {
                        held.start == meta.start
                            && held.end == meta.end
                            && held.voters == meta.voters
                    }) =>
                {
                    self.waiting
                        .entry((meta.range, meta.generation))
                        .or_default()
                        .push(Waiting {
                            seq: self.waited,
                            node,
                            index: *index,
                            start: meta.start.clone(),
                            end: meta.end.clone(),
                            voters: meta.voters.clone(),
                        });
                    self.waited += 1;
                }
                None => {
                    self.violation = Some(format!(
                        "meta never goes back: node {node:?}'s meta apply of {index} names \
                         range {} at generation {} as [{:?}, {:?}) with voters {:?}, which \
                         check 7 had not traced before it and no replica had stated exactly \
                         (SHARD.md §8, check 16)",
                        meta.range, meta.generation, meta.start, meta.end, meta.voters
                    ));
                    return;
                }
                Some(held)
                    if held.start != meta.start
                        || held.end != meta.end
                        || held.voters != meta.voters =>
                {
                    self.violation = Some(format!(
                        "meta never goes back: node {node:?}'s meta apply of {index} names \
                         range {} at generation {} as [{:?}, {:?}) with voters {:?}, where \
                         check 7 holds [{:?}, {:?}) with voters {:?}",
                        meta.range,
                        meta.generation,
                        meta.start,
                        meta.end,
                        meta.voters,
                        held.start,
                        held.end,
                        held.voters
                    ));
                    return;
                }
                Some(_) => {}
            }
            for (start, end) in &meta.won {
                if start >= end {
                    continue;
                }
                let overlapping: Vec<Bytes> = self
                    .named
                    .range::<[u8], _>((Excluded(&start[..]), Unbounded))
                    .take_while(|(_, (from, ..))| from < end)
                    .map(|(key, _)| key.clone())
                    .collect();
                // What a later (or the same) index named inside the won span, which this
                // apply does not replace: clipped to the span, in key order.
                let mut kept: Vec<(Bytes, Bytes, u64, u64)> = Vec::new();
                for key in overlapping {
                    let (from, generation, at) = self.named.remove(&key).expect("listed");
                    if at < *index && generation > meta.generation {
                        self.violation = Some(format!(
                            "meta never goes back: node {node:?}'s meta apply of {index} names \
                             [{start:?}, {end:?}) for range {} at generation {}, where meta \
                             named [{from:?}, {key:?}) at generation {generation} before it: \
                             the generation meta names never falls (SHARD.md §1, §8)",
                            meta.range, meta.generation
                        ));
                        return;
                    }
                    if at >= *index && generation < meta.generation {
                        self.violation = Some(format!(
                            "meta never goes back: node {node:?}'s meta apply of {index} names \
                             [{start:?}, {end:?}) for range {} at generation {}, where meta's \
                             apply of {at} named [{from:?}, {key:?}) at generation \
                             {generation}: the generation meta names never falls from one \
                             meta index to the next (SHARD.md §1, §8)",
                            meta.range, meta.generation
                        ));
                        return;
                    }
                    if from < *start {
                        self.named
                            .insert(start.clone(), (from.clone(), generation, at));
                    }
                    if key > *end {
                        self.named
                            .insert(key.clone(), (end.clone(), generation, at));
                    }
                    if at >= *index {
                        let from = if from < *start { start.clone() } else { from };
                        let to = if key > *end { end.clone() } else { key };
                        kept.push((from, to, generation, at));
                    }
                }
                // The won span, less what a later index named, is this apply's.
                let mut cursor = start.clone();
                for (from, to, generation, at) in kept {
                    if cursor < from {
                        self.named
                            .insert(from.clone(), (cursor.clone(), meta.generation, *index));
                    }
                    self.named.insert(to.clone(), (from, generation, at));
                    cursor = to;
                }
                if cursor < *end {
                    self.named
                        .insert(end.clone(), (cursor, meta.generation, *index));
                }
            }
        }
    }

    /// Judges what waited for check 7's first value of (`range`, `generation`), once a
    /// record has put it: each named descriptor must equal it, as one named after the
    /// value is judged at once (D-192).
    // D-192
    fn judge_waiting(&mut self, range: u64, generation: u64, descriptors: &Descriptors) {
        if !self.waiting.contains_key(&(range, generation)) {
            return;
        }
        let Some(held) = descriptors.first_at_generation(range, generation) else {
            return;
        };
        let Some(waiting) = self.waiting.remove(&(range, generation)) else {
            return;
        };
        for named in waiting {
            if held.start != named.start || held.end != named.end || held.voters != named.voters {
                self.violation = Some(format!(
                    "meta never goes back: node {:?}'s meta apply of {} names range {range} \
                     at generation {generation} as [{:?}, {:?}) with voters {:?}, where \
                     check 7 holds [{:?}, {:?}) with voters {:?}, first traced after the meta \
                     apply, which had named it on a replica's statement (SHARD.md §8, check 16)",
                    named.node,
                    named.index,
                    named.start,
                    named.end,
                    named.voters,
                    held.start,
                    held.end,
                    held.voters
                ));
                return;
            }
            self.agreed += 1;
        }
    }

    /// How many named descriptors waited for the first value of their generation
    /// (D-192).
    // D-192
    #[must_use]
    pub const fn waited(&self) -> usize {
        self.waited
    }

    /// How many of those the first value of their generation found equal (D-192).
    // D-192
    #[must_use]
    pub const fn agreed(&self) -> usize {
        self.agreed
    }

    /// How many named descriptors are still waiting (D-192).
    // D-192
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.values().map(Vec::len).sum()
    }

    /// Check 16's verdict on a whole run: [`MetaNeverGoesBack::verdict`], then its clause
    /// for a run's end — a named descriptor still waiting where the run ends, no value of
    /// its (range, generation) traced by then, is a violation there (D-192). The clause
    /// is asked of a whole run that was not stopped, never of a prefix: a prefix that ends
    /// before the value lands is no evidence either way. So it is in [`all`] and in
    /// [`Checker::ended`], and not in [`Checker::verdict`] or any fold's own verdict,
    /// which D-106's prefix equivalence compares. Every run that passed check 16 before
    /// D-192 has no waiting record: one waits only where that check failed at once.
    ///
    /// # Errors
    ///
    /// The fold's violation, or else the first meta apply still waiting, in trace
    /// order, in words naming it.
    // D-192
    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let Some((range, generation, named)) = self
            .waiting
            .iter()
            .flat_map(|((range, generation), waiting)| {
                waiting
                    .iter()
                    .map(move |named| (*range, *generation, named))
            })
            .min_by_key(|(_, _, named)| named.seq)
        else {
            return Ok(());
        };
        Err(format!(
            "meta never goes back: node {:?}'s meta apply of {} names range {range} at \
             generation {generation}, which no apply traced by the run's end; only a \
             statement held it (SHARD.md §8, check 16)",
            named.node, named.index
        ))
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 17, a client refreshes on a mismatch.
#[derive(Clone, Debug, Default)]
pub struct ClientRefreshes {
    /// Each operation's key, by (client, invoked).
    keys: BTreeMap<(u64, u64), Bytes>,
    /// Each send's operation, by (client, seq).
    sends: BTreeMap<(u64, u64), u64>,
    /// The highest generation a mismatch named for an operation's key, by (client,
    /// invoked).
    demanded: BTreeMap<(u64, u64), u64>,
    violation: Option<String>,
}

impl ClientRefreshes {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op } => {
                let key = match op {
                    ClientOp::Put { key, .. }
                    | ClientOp::Get { key }
                    | ClientOp::Delete { key }
                    | ClientOp::Cas { key, .. } => key.clone(),
                };
                self.keys.insert((*client, *seq), key);
            }
            TraceEvent::ClientSend {
                client,
                seq,
                range,
                generation,
                invoked,
                ..
            } => {
                self.sends.insert((*client, *seq), *invoked);
                if let Some(&demanded) = self.demanded.get(&(*client, *invoked))
                    && *generation < demanded
                {
                    self.violation = Some(format!(
                        "client refreshes: client {client} sent operation {invoked} again as \
                         {seq} to range {range} at generation {generation}, after a mismatch \
                         named its key's owner at generation {demanded} (SHARD.md §3)"
                    ));
                }
            }
            TraceEvent::ClientMismatch {
                client,
                seq,
                descriptors,
            } => {
                let Some(&invoked) = self.sends.get(&(*client, *seq)) else {
                    return;
                };
                let Some(key) = self.keys.get(&(*client, invoked)) else {
                    return;
                };
                let encoded = user_key(key);
                let named = descriptors
                    .iter()
                    .filter(|(_, _, start, end)| start[..] <= encoded[..] && encoded[..] < end[..])
                    .map(|(_, generation, _, _)| *generation)
                    .max();
                if let Some(named) = named {
                    let demanded = self.demanded.entry((*client, invoked)).or_default();
                    *demanded = (*demanded).max(named);
                }
            }
            _ => {}
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 20, a placeholder grants nothing (SHARD.md §8, Q22): a `RaftVote` granted,
/// vote or pre-vote, of range R on node `n` when `n` has traced neither a `RangeCreated`
/// of R nor a `RangesRestated` naming R since its last `RangeRemoved` of R or its last
/// `RaftRefused`, whichever came later, is a violation. A replica outlives its node's
/// crash, so a crash ends nothing here; a placeholder is what a node keeps for a range
/// it holds no replica of, and the only thing on a node that could grant for such a
/// range. `RangeReplicaCreated` is folded for the words: a grant that follows one is
/// named a placeholder's.
///
/// A restatement is evidence of its own, because a creation can be durable and never
/// traced. A node crashed with a split's batch durable and its `RangeSplit` and
/// `RangeCreated` not yet traced restates the right half at its next start, a replica
/// with a descriptor, a log and a core, and goes on to grant for it with no creation in
/// the trace at all: seed 3291 of the sharded sweep, the window seed 88 showed the
/// payload oracle (D-113 §5). `RangesRestated` names the initialised replicas
/// only and no placeholder survives a restart, so the restatement itself names nothing a
/// placeholder could grant for at the time it is traced.
///
/// A refusal ends every replica its node held, created or restated (RAFT.md §3, Q15):
/// the node's state is lost, its replicas are re-seeded empty in a fresh engine, and
/// a re-seeded user range has no descriptor until its install, which traces its
/// `RangeCreated` anew. So a range held before the node's `RaftRefused` is not held
/// after it. A refused node can host a placeholder of a range it restated or created
/// before its loss, and until PROPOSED D-136 that placeholder's grants went unseen
/// here: 1 064 of `UninitialisedReplicaVotes`'s 10 427 placeholders' grants over 1 000
/// sharded seeds, every one on a refused node (issue #221). The re-seed's own start
/// traces its `RangesRestated` after its `RaftRefused`, so the system ranges the re-seed
/// writes a descriptor for are held again from there.
///
/// Since PROPOSED D-138, which landed beside D-136 at the Stage C integration, a re-seeded
/// user range whose log brought it back can hold a descriptor with no install: its split's
/// apply writes the parent's left half from the descriptor configuration names, and traces
/// no `RangeCreated` of the parent. This fold leaves the parent unheld on that node. That is
/// right only because such a replica is quarantined, and the quarantine refuses every vote it
/// could grant (`quarantine_refuses_votes` in `ananke-raft`'s core). A change that lifts the
/// quarantine has to revisit this check.
// D-109
// PROPOSED(D-136): a refusal ends what the node held.
#[derive(Clone, Debug, Default)]
pub struct PlaceholderGrantsNothing {
    /// The replicas each node holds: (node, range), from its `RangeCreated` of the range
    /// or a `RangesRestated` naming it, to its `RangeRemoved` of it or its node's
    /// `RaftRefused`.
    held: BTreeSet<(u64, u64)>,
    /// The placeholders each node has made: (node, range), from its
    /// `RangeReplicaCreated` to the range's creation there.
    placeholders: BTreeSet<(u64, u64)>,
    violation: Option<String>,
}

impl PlaceholderGrantsNothing {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => {
                self.held.insert((node, *range));
                self.placeholders.remove(&(node, *range));
            }
            // D-113: a replica durable before its creation was traced.
            TraceEvent::RangesRestated { ranges, .. } => {
                for range in ranges {
                    self.held.insert((node, *range));
                    self.placeholders.remove(&(node, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.held.remove(&(node, *range));
            }
            // PROPOSED(D-136): the node's loss is every replica's; what it holds after
            // is what its re-seed restates or an install creates.
            TraceEvent::RaftRefused { .. } => {
                self.held.retain(|(of, _)| *of != node);
            }
            TraceEvent::RangeReplicaCreated { range } => {
                self.placeholders.insert((node, *range));
            }
            TraceEvent::RaftVote {
                range,
                term,
                candidate,
                granted: true,
                pre,
                ..
            } if !self.held.contains(&(node, *range)) => {
                let what = if *pre { "pre-vote" } else { "vote" };
                let whose = if self.placeholders.contains(&(node, *range)) {
                    "its placeholder"
                } else {
                    "a node that holds no replica of it"
                };
                self.violation = Some(format!(
                    "placeholder grants nothing: node {node} granted range {range}'s {what} \
                     in term {term} to node {candidate} from {whose}, having traced no \
                     `RangeCreated` of range {range} and no `RangesRestated` naming it since \
                     its last `RangeRemoved` of it or its last `RaftRefused` \
                     (SHARD.md §5, §8, check 20; Q22)"
                ));
            }
            _ => {}
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// Check 19, the ranges tile the keyspace (SHARD.md §8), over check 7's map: the latest
/// value of every range — the value at the highest index the map holds for it — with a
/// range dropped at the first `RangeMerged` that names it as `right` until a value of it
/// above the merge is traced. After every record no two of those spans overlap, and after
/// every `RaftApply` of a range command — an apply whose effect is `took`, `aborted` or
/// `refused`, the effects §8 gives a range command — they cover the keyspace with no gap.
/// Where check 8 is one node, this is the cluster: the descriptors every replica agrees
/// on (check 7) and every node keeps disjoint (check 8) must also add up to the keyspace.
///
/// **The keyspace** is what the bootstrap made addressable: the union of the spans its
/// creations name, `RangeCreated { cause: bootstrap }`, each range's as check 7's map
/// holds it at its floor. SHARD.md §1 has range 2 hold "the rest of the keyspace", and
/// there the union is the whole of it; a configuration that gives its user ranges a
/// bounded span, as every scenario of `sim/` does, makes only that span addressable,
/// and a gap between it and the system tenant is no range's to cover.
///
/// **Latest** is the highest index and not the last record: a value check 7's map takes
/// late at a lower index — a replica tracing its first apply of an entry its peers
/// installed past — is not the range's descriptor now, and its span would put an old
/// shape back beside the halves that replaced it. The two agree wherever every value is
/// traced by a replica that applied every entry below it.
///
/// A split's apply on a voter of P's configuration at the split traces P's shrunk
/// descriptor before R's creation and its `RaftApply` after both, so the overlap clause
/// never sees R beside the parent it came from, and the gap clause, asked at the apply,
/// never sees P shrunk without R. A replica that is not such a voter traces P's shrunk
/// descriptor and the `RaftApply` with no creation of R (`ServerApplier::split`), and
/// where it applies the split before any voter has traced R, the gap clause sees R's
/// span as a gap there on the correct system. Only a learner replaying the split takes
/// that path (D-107), and no scenario of Stage C drives splits with learners; how
/// Stage D's non-voters are read is a question for the owner (PROPOSED D-140).
/// Incremental: the latest spans by range, recomputed against the keyspace only where
/// one changes.
// PROPOSED(D-140): check 19 (the owner's ruling on D-093).
#[derive(Clone, Debug, Default)]
pub struct Tiling {
    /// The keyspace, as disjoint and non-adjacent intervals keyed by start.
    keyspace: BTreeMap<Bytes, Bytes>,
    /// The ranges whose bootstrap creation has added its span to the keyspace.
    bootstrapped: BTreeSet<u64>,
    /// Each range's latest value as last folded: its index in check 7's map and its span.
    latest: BTreeMap<u64, Tile>,
    /// The ranges a `RangeMerged` has named as `right`, each dropped at the first.
    merged: BTreeSet<u64>,
    /// The ranges dropped, each with the index a value of it must lie above to bring it
    /// back: the `Subsume` index the `RangeMerged` names, or the highest index check 7's
    /// map held for it at the drop where that is higher. A value at or below it is one
    /// traced late for an index below the merge, which is not the range's descriptor now
    /// and moves no latest span, as in a split's parent.
    dropped: BTreeMap<u64, u64>,
    /// The first part of the keyspace no latest span holds, as the spans stand.
    gap: Option<(Bytes, Bytes)>,
    violation: Option<String>,
}

/// One range's latest value as check 19 holds it.
// PROPOSED(D-140)
#[derive(Clone, Debug, PartialEq, Eq)]
struct Tile {
    index: u64,
    start: Bytes,
    end: Bytes,
}

impl Tiling {
    /// Folds one record against check 7's map as it stands.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                floor_index,
                ..
            } => {
                let mut widened = false;
                if *cause == RangeCause::Bootstrap
                    && !self.bootstrapped.contains(range)
                    && let Some(held) = descriptors.at(*range, *floor_index)
                {
                    self.bootstrapped.insert(*range);
                    self.widen(held.start.clone(), held.end.clone());
                    widened = true;
                }
                self.refresh(*range, descriptors, node, "creation", widened);
            }
            TraceEvent::RangeDescriptor { range, .. } => {
                self.refresh(*range, descriptors, node, "descriptor", false);
            }
            TraceEvent::RangeMerged {
                right, right_index, ..
            } => {
                if self.merged.insert(*right) {
                    let highest = descriptors
                        .by_range
                        .get(right)
                        .and_then(BTreeMap::last_key_value)
                        .map_or(0, |(index, _)| *index);
                    self.dropped.insert(*right, highest.max(*right_index));
                    self.gap = self.first_gap();
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: effect @ (ApplyEffect::Took | ApplyEffect::Aborted | ApplyEffect::Refused),
                ..
            } => {
                if let Some((start, end)) = &self.gap {
                    self.violation = Some(format!(
                        "ranges tile the keyspace: after node {node:?}'s apply of range \
                         {range}'s index {index}, a range command that applied as {}, no \
                         range's latest span holds {start:?}..{end:?} of the keyspace the \
                         bootstrap made addressable (SHARD.md §1, §8, check 19)",
                        effect.as_str()
                    ));
                }
            }
            _ => {}
        }
    }

    /// Adds `start..end` to the keyspace, joined with every interval it meets.
    fn widen(&mut self, start: Bytes, end: Bytes) {
        if start >= end {
            return;
        }
        let (mut low, mut high) = (start, end);
        let met: Vec<Bytes> = self
            .keyspace
            .range(..=high.clone())
            .filter(|(_, until)| **until >= low)
            .map(|(from, _)| from.clone())
            .collect();
        for from in met {
            if let Some(until) = self.keyspace.remove(&from) {
                low = low.min(from);
                high = high.max(until);
            }
        }
        self.keyspace.insert(low, high);
    }

    /// Takes `range`'s latest value from check 7's map, and where it changed — or the
    /// range came back from a drop, or the keyspace widened — asks the overlap clause of
    /// it and recomputes the gap.
    fn refresh(
        &mut self,
        range: u64,
        descriptors: &Descriptors,
        node: Option<u64>,
        what: &str,
        widened: bool,
    ) {
        let Some(values) = descriptors.by_range.get(&range) else {
            if widened {
                self.gap = self.first_gap();
            }
            return;
        };
        let Some((index, held)) = values.last_key_value() else {
            return;
        };
        let back = self.dropped.get(&range).is_some_and(|above| index > above);
        if back {
            self.dropped.remove(&range);
        }
        let tile = Tile {
            index: *index,
            start: held.start.clone(),
            end: held.end.clone(),
        };
        let changed = self.latest.get(&range) != Some(&tile);
        if changed {
            self.latest.insert(range, tile.clone());
        }
        if !(changed || back || widened) {
            return;
        }
        if (changed || back) && !self.dropped.contains_key(&range) {
            let overlapped = self.latest.iter().find(|(other, held)| {
                **other != range
                    && !self.dropped.contains_key(other)
                    && held.start < tile.end
                    && tile.start < held.end
            });
            if let Some((other, held)) = overlapped {
                self.violation = Some(format!(
                    "ranges tile the keyspace: range {range}'s latest span {:?}..{:?}, its \
                     value at index {}, overlaps range {other}'s, {:?}..{:?} at index {}, at \
                     node {node:?}'s {what} (SHARD.md §8, check 19)",
                    tile.start, tile.end, tile.index, held.start, held.end, held.index
                ));
                return;
            }
        }
        self.gap = self.first_gap();
    }

    /// The first part of the keyspace that no latest span of a range not dropped holds.
    fn first_gap(&self) -> Option<(Bytes, Bytes)> {
        let mut spans: Vec<(&Bytes, &Bytes)> = self
            .latest
            .iter()
            .filter(|(range, _)| !self.dropped.contains_key(range))
            .map(|(_, tile)| (&tile.start, &tile.end))
            .collect();
        spans.sort();
        for (from, until) in &self.keyspace {
            let mut covered = from;
            for (start, end) in &spans {
                if covered >= until {
                    break;
                }
                if *end <= covered {
                    continue;
                }
                if *start > covered {
                    return Some((covered.clone(), (*start).min(until).clone()));
                }
                covered = (*end).max(covered);
            }
            if covered < until {
                return Some((covered.clone(), until.clone()));
            }
        }
        None
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// The leader's term, its inherited log boundary and the first apply observed in that term.
#[derive(Clone, Debug)]
struct ElectedLeader {
    term: u64,
    last_before_election: u64,
    first_apply: Option<u64>,
}

/// Check 22, first-entry clause (SHARD.md §8). The acceptance carries the core's
/// applied index. The apply record supplies independent evidence from the apply task.
#[derive(Clone, Debug, Default)]
struct ChangeAfterFirstApply {
    leaders: BTreeMap<(u64, u64), ElectedLeader>,
    violation: Option<String>,
}

impl ChangeAfterFirstApply {
    fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        match &record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                last_index,
            } => {
                self.leaders.insert(
                    (*server, *range),
                    ElectedLeader {
                        term: *term,
                        last_before_election: *last_index,
                        first_apply: None,
                    },
                );
            }
            TraceEvent::RaftTerm { server, range, .. }
            | TraceEvent::RaftRecovered { server, range, .. } => {
                self.leaders.remove(&(*server, *range));
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                ..
            } => {
                if let Some(leader) = self.leaders.get_mut(&(*server, *range))
                    && leader.term == *entry_term
                    && *index > leader.last_before_election
                {
                    leader.first_apply.get_or_insert(*index);
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                term,
                applied,
                ..
            } => {
                let server = record.node.map(|node| u64::from(node.get()));
                let first = server
                    .and_then(|id| self.leaders.get(&(id, *range)))
                    .filter(|leader| leader.term == *term)
                    .and_then(|leader| leader.first_apply);
                if first.is_none_or(|index| index > *applied) {
                    self.violation = Some(format!(
                        "membership change before first apply: server {server:?} accepted a change \
                         of range {range} in term {term} at applied index {applied}. Its first \
                         observed apply in that term was {first:?}"
                    ));
                }
            }
            _ => {}
        }
    }
}

/// SHARD.md §8, checks 14 and 21. A removal stays in force across crashes until
/// the trace records a fresh creation of that range on that node.
#[derive(Clone, Debug, Default)]
struct Removals {
    removed: BTreeSet<(u64, u64)>,
    merged_right: BTreeMap<u64, u64>,
    proof_error: Option<String>,
    durable_error: Option<String>,
}

impl Removals {
    fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        use ananke_env::RangeRemovedCause;
        let node = record.node.map(|node| u64::from(node.get()));
        // In the merge path the two records are consecutive on this node.
        let preceding_merge = if self.merged_right.is_empty() {
            None
        } else {
            node.and_then(|id| self.merged_right.remove(&id))
        };
        match &record.event {
            TraceEvent::RangeMerged { right, .. } => {
                if let Some(node) = node {
                    self.merged_right.insert(node, *right);
                }
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause,
                ..
            } => {
                let Some(node) = node else {
                    self.proof_error.get_or_insert_with(|| {
                        format!("removal proof: range {range} removed without a node")
                    });
                    return;
                };
                self.removed.insert((node, *range));
                if self.proof_error.is_some() {
                    return;
                }
                let proven = match cause {
                    RangeRemovedCause::Collected => descriptors
                        .stated_voters
                        .range((
                            Excluded((*range, *generation)),
                            Included((*range, u64::MAX)),
                        ))
                        .any(|(_, voters)| !voters.contains(&node)),
                    RangeRemovedCause::Merged => preceding_merge == Some(*range),
                    _ => false,
                };
                if !proven {
                    self.proof_error = Some(format!(
                        "removal proof: node {node} removed range {range} at generation {generation} as {} without its preceding evidence",
                        cause.as_str()
                    ));
                }
            }
            TraceEvent::RangeCreated { range, .. } => {
                if let Some(node) = node {
                    self.removed.remove(&(node, *range));
                }
            }
            TraceEvent::RaftRecovered { server, range, .. } => self.check_absent(*server, *range),
            TraceEvent::RangeDescriptor { range, applied, .. } => {
                if let Some(node) = node
                    && self.removed.contains(&(node, *range))
                    && !descriptors.restated.contains(&node)
                    && descriptors
                        .applied
                        .get(&(node, *range))
                        .is_some_and(|known| applied <= known)
                {
                    self.check_absent(node, *range);
                }
            }
            _ => {}
        }
    }

    fn check_absent(&mut self, node: u64, range: u64) {
        if self.durable_error.is_none() && self.removed.contains(&(node, range)) {
            self.durable_error = Some(format!(
                "removal durability: node {node} recovered or restated range {range} after removal without a new creation"
            ));
        }
    }
}

/// One of the range layer's folds' verdicts: SHARD.md §8's checks 7, 9, 10, 14, 16, 17,
/// 19, 20, 21 and 22, check 18's two clauses and check 8's four, each with a verdict of its own
/// in [`Checker`].
// D-106: a verdict per fold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fold {
    /// Check 7, descriptor agreement ([`Descriptors`]).
    DescriptorAgreement,
    /// Check 9, serving within span ([`ServingWithinSpan`]).
    ServingWithinSpan,
    /// Check 10, owners' generations rise ([`GenerationsRise`]).
    GenerationsRise,
    /// Check 16, the meta range never goes back ([`MetaNeverGoesBack`]).
    MetaNeverGoesBack,
    /// Check 17, a client refreshes on a mismatch ([`ClientRefreshes`]).
    ClientRefreshes,
    /// Check 18's range-id clause ([`IdsUnique`]).
    RangeIds,
    /// Check 18's split and configuration clauses ([`SplitLineage`]).
    SplitLineage,
    /// Check 8's overlap clause ([`OneOwnerPerKey::overlap_verdict`]): asked third from
    /// last by [`Checker::verdict`], before the install and created-twice clauses.
    // D-107
    Overlap,
    /// Check 8's right half's clause ([`OneOwnerPerKey::right_half_verdict`]): folded
    /// and compared, and **not** asked by [`Checker::verdict`], whose verdict every node
    /// scenario and variant test reads; the node sweep and the sharded sweep assert it of
    /// the correct system under the owner's reading R (PROPOSED D-141).
    // D-107
    RightHalf,
    /// Check 8's install clause ([`OneOwnerPerKey::install_verdict`]): asked after the
    /// overlap clause by [`Checker::verdict`], so a switch that overlaps and the creation
    /// the overlap clause reads after it stay the overlap clause's.
    // D-128
    InstallSpan,
    /// Check 8's created-twice clause ([`OneOwnerPerKey::created_twice_verdict`]): asked
    /// by [`Checker::verdict`] after the overlap and install clauses, last.
    // D-116
    CreatedTwice,
    /// Check 20, a placeholder grants nothing ([`PlaceholderGrantsNothing`]).
    // D-109
    PlaceholderGrants,
    /// Check 19, the ranges tile the keyspace ([`Tiling`]): asked by [`Checker::verdict`]
    /// after every other fold it asks, so a violation another fold names on the same
    /// records stays that fold's.
    // PROPOSED(D-140)
    Tiling,
    /// Check 22, the leader applied an entry from its term before accepting a change.
    ChangeAfterFirstApply,
    /// Check 14, committed exclusion or the preceding merge.
    RemovalProof,
    /// Check 21, a removed replica stays absent until a new creation.
    RemovalDurability,
}

impl Fold {
    /// Every fold, in the order [`Checker::verdict`] asks them — 7, 9, 10, 16, 17, 18, 20,
    /// check 8's overlap, install and created-twice clauses, checks 22, 14 and 21, then check 19 — and then check
    /// 8's right half's clause, which it does not ask ([`Fold::VERDICT`]).
    // PROPOSED(D-140): check 19.
    pub const ALL: [Self; 16] = [
        Self::DescriptorAgreement,
        Self::ServingWithinSpan,
        Self::GenerationsRise,
        Self::MetaNeverGoesBack,
        Self::ClientRefreshes,
        Self::RangeIds,
        Self::SplitLineage,
        Self::PlaceholderGrants,
        Self::Overlap,
        Self::InstallSpan,
        Self::CreatedTwice,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::RemovalDurability,
        Self::Tiling,
        Self::RightHalf,
    ];

    /// The folds [`Checker::verdict`] asks, in its order: check 8's overlap clause and
    /// then its install clause and its created-twice clause last, so that no violation a
    /// fold before them reports moves to them — check 18's reused id, which the
    /// created-twice clause also sees at the second split's creation, stays check 18's
    /// (D-116) — and check 8's right half's clause not at all (D-107,
    /// D-128). Check 22's first-entry clause and the removal checks follow check 8. Check 19 comes last: it is the cluster-wide property the
    /// others leave implicit, so where it trips beside one of them — check 8's overlap
    /// clause at two spans of one node, check 18's split clause at a right half written
    /// short — the verdict names the other, and check 19 is named only where no other
    /// fold sees anything (PROPOSED D-140).
    // D-107
    // D-116: the created-twice clause, last of check 8's.
    // PROPOSED(D-140): check 19 after every other.
    pub const VERDICT: [Self; 15] = [
        Self::DescriptorAgreement,
        Self::ServingWithinSpan,
        Self::GenerationsRise,
        Self::MetaNeverGoesBack,
        Self::ClientRefreshes,
        Self::RangeIds,
        Self::SplitLineage,
        Self::PlaceholderGrants,
        Self::Overlap,
        Self::InstallSpan,
        Self::CreatedTwice,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::RemovalDurability,
        Self::Tiling,
    ];

    /// The check of SHARD.md §8 the fold is; check 8 is four folds and check 18 two.
    #[must_use]
    pub const fn check(self) -> u32 {
        match self {
            Self::DescriptorAgreement => 7,
            Self::Overlap | Self::RightHalf | Self::InstallSpan | Self::CreatedTwice => 8,
            Self::ServingWithinSpan => 9,
            Self::GenerationsRise => 10,
            Self::MetaNeverGoesBack => 16,
            Self::ClientRefreshes => 17,
            Self::RangeIds | Self::SplitLineage => 18,
            Self::Tiling => 19,
            Self::PlaceholderGrants => 20,
            Self::ChangeAfterFirstApply => 22,
            Self::RemovalProof => 14,
            Self::RemovalDurability => 21,
        }
    }

    /// The words every violation of the fold begins with: check 8's four clauses share
    /// theirs, and [`Fold`]'s `Display` tells them apart.
    #[must_use]
    pub const fn words(self) -> &'static str {
        match self {
            Self::DescriptorAgreement => "descriptor agreement:",
            Self::ServingWithinSpan => "serving within span:",
            Self::GenerationsRise => "owners' generations:",
            Self::MetaNeverGoesBack => "meta never goes back:",
            Self::ClientRefreshes => "client refreshes:",
            Self::RangeIds => "range ids:",
            Self::SplitLineage => "descriptor lineage:",
            Self::Overlap | Self::RightHalf | Self::InstallSpan | Self::CreatedTwice => {
                "one owner per key:"
            }
            Self::PlaceholderGrants => "placeholder grants nothing:",
            Self::Tiling => "ranges tile the keyspace:",
            Self::ChangeAfterFirstApply => "membership change before first apply:",
            Self::RemovalProof => "removal proof:",
            Self::RemovalDurability => "removal durability:",
        }
    }
}

impl std::fmt::Display for Fold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let words = self.words();
        let clause = match self {
            Self::Overlap => ", the overlap clause",
            Self::RightHalf => ", the right half's clause",
            Self::InstallSpan => ", the install clause",
            Self::CreatedTwice => ", the created-twice clause",
            _ => "",
        };
        write!(
            f,
            "check {} ({}{clause})",
            self.check(),
            words.strip_suffix(':').unwrap_or(words)
        )
    }
}

/// The range layer's folds — checks 7 to 10, 14, 16, 17 and 19 to 22, and check 18's two
/// clauses — as one incremental checker: fed the records since its last look, with a verdict at
/// any prefix that is what the folds over the whole prefix report, in the same words
/// (D-046), for each fold on its own ([`Checker::verdict_of`], check 8 a verdict per
/// clause) and for those that stop a run together ([`Checker::verdict`]).
///
/// A checker built `active: false` folds nothing and reports nothing: what a run of
/// the one-group server, which traces no descriptor, is checked with.
#[derive(Clone, Debug, Default)]
pub struct Checker {
    active: bool,
    descriptors: Descriptors,
    owners: OneOwnerPerKey,
    serving: ServingWithinSpan,
    generations: GenerationsRise,
    meta: MetaNeverGoesBack,
    refreshes: ClientRefreshes,
    ids: IdsUnique,
    lineage: SplitLineage,
    // D-109
    placeholders: PlaceholderGrantsNothing,
    // PROPOSED(D-140)
    tiling: Tiling,
    changes: ChangeAfterFirstApply,
    removals: Removals,
    readd: ReaddWindow,
}

impl Checker {
    /// A checker that folds every record, or one that folds none.
    #[must_use]
    pub fn new(active: bool) -> Self {
        Self {
            active,
            ..Self::default()
        }
    }

    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        if !self.active {
            return;
        }
        self.descriptors.push(record);
        self.owners.push(record);
        self.serving.push(record, &self.descriptors);
        self.generations.push(record, &self.descriptors);
        self.meta.push(record, &self.descriptors);
        self.refreshes.push(record);
        self.ids.push(record);
        self.lineage.push(record, &self.descriptors, &self.ids);
        self.placeholders.push(record);
        self.tiling.push(record, &self.descriptors);
        self.changes.push(record);
        self.removals.push(record, &self.descriptors);
        self.readd.push(record);
    }

    /// The re-add window, including delayed progress resets that the sweep pins.
    #[must_use]
    pub fn readd_window(&self) -> &ReaddWindow {
        &self.readd
    }

    /// Folds records in order.
    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    /// Check 7's map as it stands.
    #[must_use]
    pub fn descriptors(&self) -> &Descriptors {
        &self.descriptors
    }

    /// Check 8's fold as it stands: what its installed voters and its excused restatements
    /// are read from (PROPOSED D-141).
    // PROPOSED(D-141)
    #[must_use]
    pub fn owners(&self) -> &OneOwnerPerKey {
        &self.owners
    }

    /// `fold`'s own verdict: its first violation, whatever the other folds found. A fold
    /// latches its message and stops judging at its violation; one whose state another
    /// fold reads goes on folding that state — check 7's map, which every fold here
    /// reads, and check 18's grants, which the split clause reads ([`IdsUnique`]). Check
    /// 8's four clauses are one fold's ([`OneOwnerPerKey`]), each latching its own.
    ///
    /// # Errors
    ///
    /// The fold's violation, in words naming it ([`Fold::words`]).
    // D-106: a verdict per fold.
    // D-107: check 8's two clauses.
    // D-116: and its third.
    // D-128: and its fourth.
    pub fn verdict_of(&self, fold: Fold) -> Result<(), String> {
        match fold {
            Fold::DescriptorAgreement => self.descriptors.verdict(),
            Fold::ServingWithinSpan => self.serving.verdict(),
            Fold::GenerationsRise => self.generations.verdict(),
            Fold::MetaNeverGoesBack => self.meta.verdict(),
            Fold::ClientRefreshes => self.refreshes.verdict(),
            Fold::RangeIds => self.ids.verdict(),
            Fold::SplitLineage => self.lineage.verdict(),
            Fold::Overlap => self.owners.overlap_verdict(),
            Fold::RightHalf => self.owners.right_half_verdict(),
            Fold::InstallSpan => self.owners.install_verdict(),
            Fold::CreatedTwice => self.owners.created_twice_verdict(),
            Fold::PlaceholderGrants => self.placeholders.verdict(),
            Fold::Tiling => self.tiling.verdict(),
            Fold::ChangeAfterFirstApply => self.changes.violation.clone().map_or(Ok(()), Err),
            Fold::RemovalProof => self.removals.proof_error.clone().map_or(Ok(()), Err),
            Fold::RemovalDurability => self.removals.durable_error.clone().map_or(Ok(()), Err),
        }
    }

    /// Every fold's own verdict, in [`Fold::ALL`]'s order.
    // D-106: a verdict per fold.
    // PROPOSED(D-140): and check 19's.
    pub fn verdicts(&self) -> [(Fold, Result<(), String>); 16] {
        Fold::ALL.map(|fold| (fold, self.verdict_of(fold)))
    }

    /// The first violation, in [`Fold::VERDICT`]'s order: 7, 9, 10, 16, 17, 18, 20, then
    /// check 8's overlap clause, its install clause and its created-twice clause, so that
    /// earlier violations keep their order, followed by checks 22, 14 and 21, and check 19 last, for the
    /// same reason (PROPOSED D-140). This is what stops a run, and it names one fold where several may
    /// be in violation: read [`Checker::verdict_of`] for what each fold found. Check 8's
    /// right half's clause is folded and **not** in it (D-107): it is read apart
    /// ([`Fold::RightHalf`]), and asserted under the owner's reading R by the node sweep
    /// and the sharded sweep beside this verdict, which every node scenario and variant
    /// test reads and which other scenarios have not been measured against (PROPOSED
    /// D-141).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        Fold::VERDICT
            .into_iter()
            .try_for_each(|fold| self.verdict_of(fold))
            .and_then(|()| self.readd.verdict())
    }

    /// Check 16's fold as it stands: how many named descriptors waited on a statement,
    /// agreed, or still wait (D-192).
    // D-192
    #[must_use]
    pub const fn meta(&self) -> &MetaNeverGoesBack {
        &self.meta
    }

    /// The verdict of a whole run: [`Checker::verdict`], then check 16's clause for a
    /// run's end ([`MetaNeverGoesBack::ended`]). Asked of a run that ended, never of a
    /// prefix (D-192).
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-192
    pub fn ended(&self) -> Result<(), String> {
        self.verdict().and_then(|()| self.meta.ended())
    }
}

/// The checker folded over `records` from the first: the whole-trace form of
/// [`Checker`], whose verdicts, together and per fold, an incremental checker fed the
/// same records in pieces must equal (D-046).
// D-106: a verdict per fold.
#[must_use]
pub fn folded(records: &[TraceRecord]) -> Checker {
    let mut checker = Checker::new(true);
    checker.extend(records);
    checker
}

/// The checks folded over `records`, a whole run, from the first: the whole-trace form
/// of [`Checker::verdict`], and then check 16's clause for a run's end, which only a
/// whole run can answer ([`Checker::ended`], D-192). Compare a prefix with
/// [`folded`]'s verdicts.
///
/// # Errors
///
/// The first violation, in check order.
pub fn all(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).ended()
}


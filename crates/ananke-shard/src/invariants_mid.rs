//! SHARD.md §8's checks 7 to 10 and 14 to 24 as folds over the trace, in
//! the range layer where Q40 puts checks 7 to 24: descriptor agreement, one owner per key
//! on a node, serving within span, owners' generations rising, meta never going back, a
//! client refreshing on a mismatch, the lineage of range ids and splits, the ranges
//! tiling the keyspace, a placeholder granting nothing, and an install putting down what its
//! take held. Each is a fold fed one record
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
//! overlap, and a voter of P at a split that applied it, or that had R in any other way,
//! holds R at every restatement after, until it removes R (D-107, D-218), under the owner's
//! reading R of 2026-11-14 (PROPOSED D-141), but for one that found a part of R there and
//! no R (D-214), and one whose node had left R since it was first made (D-211);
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
//! **Checks 9, 10, 18 and 19 wait** where a replica had stated a later descriptor of its range
//! than any that check 7's map has a value of. A node that crashed between a durable apply and
//! its trace states what it applied, and acts by it. The statement only defers the verdict and
//! is never the value. What waits is judged by the map once an apply has traced the change, or
//! where a whole run ends ([`Checker::ended`]). Checks 9 and 10 also hold the replica to its own
//! statement, at once. Check 18 also waits for a configuration that no apply has traced yet, and
//! for the split that makes a range which a node already has (D-NNN).
//!
//! **Check 14** requires evidence before each removal: for one by merge, the merge it follows;
//! for a collection, a descriptor that leaves its node out and a leader's answer to that
//! node's collector which does too. And it requires that no leader answers a node's collector
//! while its configuration in force or its change in flight names that node (D-033, D-166).
//!
//! **Check 21** holds a removal durable: no start states the incarnation its node removed.
//! A start that states another one has a new replica, whose creation a crash can cut from the
//! trace (D-216).
//!
//! **Check 23**: a range comes back to a node only at or above the generation at which the node
//! left it, in no lower term and with no second vote in one term. The answer behind each removal
//! was confirmed by a round, and each start states what its node has left (D-211).
//!
//! **Check 15** holds every configuration in force on a range's leader, both sides of a
//! joint one, to the replication factor once the range has had it. A scenario that moves
//! or places replicas asks it ([`Checker::for_moves`]); the membership scenario changes a
//! group's size on purpose and does not (D-168).
//!
//! **Check 22** requires a membership change to follow a recorded apply in the leader's
//! term, on that replica, at or before the index recorded on the acceptance.
//!
//! **Check 24** compares what an install put down with what a take of the same snapshot held
//! (D-216). It is asked at a run's end. [`judged`] counts how often checks 21 and 24 and
//! check 23's fourth clause had something to judge.
//!
//! **Each fold has a verdict of its own** ([`Fold`], [`Checker::verdict_of`]), so that a
//! run in which two folds are in violation shows both: [`Checker::verdict`], which
//! stops a run, reports the first of them in the order 7, 9, 10, 16, 17, 18, 20, then
//! check 8's overlap, install and created-twice clauses, checks 22, 14, 15, 21 and 23, and check 19, which comes
//! after every other so that a violation another fold names on the same records stays
//! that fold's (PROPOSED D-140); and a catch read through it alone would
//! credit every write applied outside its span to check 9 and never show check 10 trip
//! on the same write (D-106). Check 8's four clauses are a verdict each ([`Fold::Overlap`],
//! [`Fold::RightHalf`], [`Fold::InstallSpan`], [`Fold::CreatedTwice`]), and the right half's is
//! not in the checker's (D-107, D-116, D-128). Check 24 is asked at a run's end alone
//! ([`Checker::ended`], D-216).
//!
//! The keys the trace carries are user keys; the spans are encoded (§1), so every
//! comparison encodes the key as the store does (`ananke_raft::apply::user_key`).
// D-097: checks 7, 9, 10 and 17.
// D-098: check 16, and check 9's lookups.
// D-106: a verdict per fold, and check 18's configuration history.
// D-107: check 7's restatement clause, and check 8.
// D-116: check 8's created-twice clause.
// D-220: check 8's install clause, of a split that is traced after the switch.
// PROPOSED(D-140): check 19.
// D-166: check 14.
// D-168: check 15.
// D-211: check 23, and a right half that its node has left, in check 8.
// D-214: a part of a right half, in check 8.
// D-216: check 21 by the incarnation, and check 24.
// D-218: check 8's right halves, owed until their node removes them.

mod durable;
mod factor;
mod installed;
mod judged;
mod readd;
pub use installed::{InstallCounts, Installed, installs_compared};
pub use judged::{Judged, judged};
pub use readd::{DelayedAnswer, ReaddWindow};
mod removal;
use removal::RemovalEvidence;
mod returning;
use returning::Returning;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::RangeInclusive;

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
    /// What each replica last stated of itself, by (node, range): its applied index and its
    /// descriptor. It ends with the replica, and where a creation gives the replica a value.
    // D-NNN
    own: BTreeMap<(u64, u64), (u64, Held)>,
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

    /// The descriptor that the replica of `range` on `node` goes by at `index`, where the map
    /// has none as late there: the replica's own last statement, at or below `index`. A node
    /// that crashed between a durable apply and its trace restates what it applied, and goes
    /// on from it before any replica has traced the change. `None` once one has. With it comes the
    /// index that the statement was made at: a value above that index is not what was stated.
    // D-NNN
    fn stated_ahead(&self, node: Option<u64>, range: u64, index: u64) -> Option<(u64, &Held)> {
        let (at, held) = self.own.get(&(node?, range))?;
        (*at <= index && !self.reaches(range, index, held.generation)).then_some((*at, held))
    }

    /// Whether the map's value for `range` at `index` is of `generation` or a later one.
    // D-NNN
    fn reaches(&self, range: u64, index: u64, generation: u64) -> bool {
        self.at(range, index)
            .is_some_and(|value| value.generation >= generation)
    }

    /// Whether an apply has traced what `statement` says of `range`: the map has come to its
    /// generation at its index.
    // D-NNN
    fn landed(&self, range: u64, statement: &Statement) -> bool {
        self.reaches(range, statement.index, statement.held.generation)
    }

    /// Every statement of a range at a later generation than the range's latest value, or of a
    /// range with no value, with its range.
    // D-NNN
    fn stated_past_the_latest(&self) -> impl Iterator<Item = (u64, &Statement)> {
        self.statements.iter().flat_map(|(range, statements)| {
            let latest = self
                .by_range
                .get(range)
                .and_then(BTreeMap::last_key_value)
                .map(|(_, value)| value.generation);
            statements
                .iter()
                .filter(move |stated| latest.is_none_or(|latest| stated.held.generation > latest))
                .map(|stated| (*range, stated))
        })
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
        if let Some(node) = node {
            self.own.insert((node, range), (index, held.clone()));
        }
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
                        if let Some(node) = node {
                            self.own.remove(&(node, *range));
                        }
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
            // D-NNN: what a replica stated of itself ends with it.
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    self.own.remove(&(node, *range));
                }
            }
            TraceEvent::RaftRefused { .. } => {
                self.own.retain(|(of, _), _| Some(*of) != node);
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

/// How a replica came past a split of its range.
// D-218
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Passed {
    /// It applied the split: a `RangeSplit`, a `RaftApply` of the split with effect `took`,
    /// or a restatement past the split where nothing else put it there.
    Applied,
    /// An install put it past the split: at this index, its switch at this instant. Or it
    /// applied the split where the node held a part of the right half and not the right half,
    /// which made none (D-214): at the split, when it traced that.
    // PROPOSED(D-141)
    Installed(u64, Instant),
}

/// What the trace says of how far one replica has come. It ends with the replica: at its
/// node's removal of it, at a restatement that does not state it, or at a refusal of the
/// node's store.
// D-218
#[derive(Clone, Debug, Default)]
struct Account {
    /// The splits it traced an apply of.
    applied: BTreeSet<u64>,
    /// The indexes it was seen to stand at, rising: where an install put it, with the instant
    /// of the switch, and where its node's starts stated it, with none, once one of them
    /// closed. A split that made no right half beside a part of it stands with the installs
    /// (D-214).
    reached: Vec<(u64, Option<Instant>)>,
}

impl Account {
    /// The replica stands at `at`, put there by an install where `since` is its switch.
    fn reach(&mut self, at: u64, since: Option<Instant>) {
        if self.reached.last().is_none_or(|(last, _)| at > *last) {
            self.reached.push((at, since));
        }
    }

    /// How the replica came past a split at `index`, if the trace has said so yet. With no
    /// apply of it traced, the first index it was seen at from there on tells.
    fn passed(&self, index: u64) -> Option<Passed> {
        if self.applied.contains(&index) {
            return Some(Passed::Applied);
        }
        let (at, since) = self.reached.iter().find(|(at, _)| *at >= index)?;
        Some(since.map_or(Passed::Applied, |since| Passed::Installed(*at, since)))
    }
}

/// One replica in its node's restatement: the applied index it is stated at, and the
/// account the trace had given of it by then.
// D-218
#[derive(Clone, Debug)]
struct Stated {
    at: u64,
    before: Account,
}

/// A restatement a node closed, as it stood at its `RangesRestated`. What it shows does not
/// change after it, so a split that becomes known later is asked of it too.
// D-218
#[derive(Clone, Debug)]
struct Restatement {
    node: u64,
    /// The server the node was.
    server: u64,
    /// What the node stated of each replica since it last closed a start, in order. The
    /// statements of the starts that a crash cut come first.
    stated: BTreeMap<u64, Vec<Stated>>,
    /// The ranges the node held at its close.
    held: BTreeSet<u64>,
    /// The ranges it owed and did not hold.
    lost: BTreeSet<u64>,
    /// The ranges it had removed and not held since.
    removed: BTreeSet<u64>,
    /// The ranges it was known to have left by then, each at the highest generation.
    // D-211
    left: BTreeMap<u64, u64>,
}

/// Whether a node that left a right half at generation `left` did so later than at `birth`, the
/// half's first. It makes no such half when it applies the split again. A half whose first
/// generation the trace has not told was left later: only an answer from after it says so.
// D-211
fn left_later(left: Option<u64>, birth: Option<u64>) -> bool {
    left.is_some_and(|left| birth.is_none_or(|birth| left > birth))
}

impl Restatement {
    /// Asks for `right`, the right half of the split of `parent` at `index`, where the node
    /// was one of the split's `voters`: the violation in words, or what reading R excused.
    /// The node owed the right half if it had it, or if this is the first the trace says of
    /// its replica of the parent past the split: a crash cut the apply that made the right
    /// half. The first statement of the parent past the split is the one read, be it a cut
    /// start's. Where an install put the parent past the split, a right half the node never
    /// had is excused ([`Excused`]), and one it had removed is neither. An apply that a crash
    /// cut made no right half either where the node holds one of `parts`, the ranges that
    /// `right` has split into, or where it had left `right` at a later generation than `birth`,
    /// its first: nothing is asked for there.
    // D-218
    // PROPOSED(D-141): what an install excuses.
    // D-214: a part of the right half.
    // D-211: a right half that the node had left.
    fn ask(
        &self,
        parent: u64,
        index: u64,
        right: u64,
        voters: &[u64],
        parts: &BTreeSet<u64>,
        birth: Option<u64>,
    ) -> Result<Option<Excused>, String> {
        if !voters.contains(&self.server) {
            return Ok(None);
        }
        let past = self
            .stated
            .get(&parent)
            .into_iter()
            .flatten()
            .find(|statement| statement.at >= index)
            .map(|statement| statement.before.passed(index));
        let held = self.held.contains(&right);
        let in_part = !self.held.is_disjoint(parts);
        let makes = !in_part && !left_later(self.left.get(&right).copied(), birth);
        if !held && ((past == Some(None) && makes) || self.lost.contains(&right)) {
            let passed = past.map(|passed| passed.unwrap_or(Passed::Applied));
            let at = "at its restatement";
            return Err(OneOwnerPerKey::missing(
                self.node, parent, index, right, passed, at,
            ));
        }
        let installed = matches!(past, Some(Some(Passed::Installed(..))));
        Ok(
            (installed && (held || !self.removed.contains(&right))).then_some(Excused {
                node: self.node,
                parent,
                index,
                right,
                held,
            }),
        )
    }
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
/// right half's clause's at its next restatement. A split of P that becomes known later
/// opens waits for its own right half alone, so an R that came is not waited for again. No
/// wait opens for an R the node removed and has not held since: R moved off it, and only
/// another move brings it back. A refusal of the node's store in between does not change
/// that. An R that moved off before the node ever held it left no removal in the node's
/// trace, so its wait opens and does not end. The sweeps' printed lines count it with the
/// others and say so.
///
/// A voter that applied `s` where it held a range that R had split into, and not R, made no R
/// (D-214). It is an installed voter too: its wait opens at that apply, at `s`.
// PROPOSED(D-141)
// D-214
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
    /// The index the install put the node's P at, at or past `s`. Where the node applied `s`
    /// beside a part of R, `s` (D-214).
    pub installed_at: u64,
    /// When the wait opened: the install's switch, or that apply of `s`.
    pub since: Instant,
    /// Where and how the wait ended, `None` while it is open.
    pub ended: Option<(Instant, WaitEnded)>,
}

/// A restatement of P at or past a split `s` by a voter of P at `s` whose replica of P had
/// not applied `s`, which the right half's clause did not read as an apply of `s` because an
/// install had put that replica at or past `s` when the restatement stated it (PROPOSED
/// D-141), or because its apply of `s` had made no R beside a part of it (D-214): where
/// reading R and §8's reading differ. It carries whether the node held R when
/// its restatement closed. Where it held none, the shape D-107 found the clause tripping on,
/// §8's reading fails the restatement and reading R does not; where it held R, the two give
/// the same verdict, since the installed voter owes R from the moment it holds it. Any other
/// voter that applied `s` is never recorded: it owes R from its apply under either reading. Nor
/// is one that restated P without an R it had removed: it owes that R under neither.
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
/// `s` only where it is the first the trace says of that replica past `s`: no apply of `s`
/// is traced, no install had put it at or past `s` when the restatement stated it, and no
/// earlier restatement stated it there. That is the crash between a split's durable batch
/// and its trace, which the restated form is there for. An install is the switch's
/// `RaftSnapshot { taken: false }` outside a restatement, at its last index, or a switch a
/// crash cut before that read-back (`SpanInstalled` naming P's Raft keys), at the applied
/// index the next restatement states P at. The voter installed past `s` owes no R at its
/// restatement while it has never held R; it is an installed voter instead
/// ([`OneOwnerPerKey::installed_voters`]), whose wait for its right half the simulator
/// measures and does not yet bound. From the moment it holds R — its creation of R or a
/// restatement holding R, either of which ends its wait, or the install itself where R is
/// already among its spans — it owes R as a voter that applied `s` does, kept across its
/// restarts.
///
/// **A voter can apply `s` and rightly make no R** (D-214): where it holds a range that R has
/// split into since, and not R. It lost its store, and that range reached it before P's log
/// did. Its R then comes as that range came, by its own leader, so the clause takes it for an
/// installed voter, from its apply of `s`.
///
/// A split is known from the first replica to trace it — its
/// `RangeSplit` and, after it in the fixed order, its descriptor of P at `s`, which names
/// P's voters, or R's first `RangeCreated { cause: split }`, which names the voters of P's
/// plain configuration at `s`, whichever comes first (check 18 holds the two equal) — so the first voter to
/// apply it is asked at its own apply, R created or not, and a node that restated P at
/// or past `s` before any replica traced the split owes R from the moment one does:
/// one whose restatement closed without R is a violation then. The clause for a node
/// that is not a voter there, that it traces no creation of R, is Stage D's (SHARD.md
/// §12).
///
/// A node owes the R it has until it removes it. P stays past `s` for good, so every later
/// start states it there, long after a move took R off the node, and such a start asks for
/// no R. When another move puts R back, however it does, the node owes it again. An apply
/// that is traced makes R owed, with two exceptions. One is an apply that found a part of R and
/// no R (D-214). The other can be a second apply of `s`, which a node makes after it lost its
/// engine and was given P again from below `s`. That apply creates R again, unless the node had
/// left R at a later generation than the split gave it: it makes no replica from before its
/// removal, and it owes none (D-211). What the trace said of the first replica of P went with
/// it, so a second apply that a crash cut from the trace is read off its restatement as a first
/// one is, with the same exceptions.
///
/// Each restatement is asked as it stood when it closed, and asked of every split, also of
/// one that becomes known later. So nothing that follows a restatement hides a loss that it
/// shows: no later install or restatement (#256), and no removal of P or of R. And an R that
/// moved off before a restatement and came back after it is not taken for one lost in it.
///
/// A start that a crash cuts closes no restatement and is asked nothing. What it stated is
/// kept for the node's next start that closes, and asked with that one's own statements. So
/// a P that it stated past `s` is past `s`, whatever the later start states of P: the same,
/// an index below `s`, or nothing. A refusal of the store forgets it.
///
/// A crash can leave a removal of R in force and no `RangeRemoved` of it. A collection (D-166)
/// has one place for that. It traces the record at the switch of its deletion (D-167), and a
/// switch is a rename of `CURRENT` and then a sync of its directory. A crash between the two can
/// keep the rename. The restart rightly states no R. It names R among the ranges its node has
/// left, at the generation of the removal, and the clause takes the replica for removed where
/// that is no lower than the generation the replica stated last (D-211). A start that names no
/// such removal has lost R. A replica that came back at the very generation of its removal and
/// has stated no later one cannot be told from one that was collected again.
///
/// A removal's switch names R's Raft keys, as an install's does. It puts nothing in their place,
/// and it is no install: a crash that undoes it leaves R as it was (D-167).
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
/// **A replica that the switch emptied can come later in the trace than the switch** (D-220): a
/// right half R of the range installed. Its split was being applied when the switch was made, and
/// is traced once its own write is durable. So the clause remembers what the range's last
/// install on the node replaced. A `RangeCreated { cause: split }` that names the range as its
/// parent, over one of those spans, at a split `s` that the install's snapshot covers, is a
/// violation: the snapshot is of after `s`, so it brings no key of R, and the switch removed
/// those that were there. The read-back says which entry the snapshot ends at, so one that is
/// traced before it is judged there. A split past the snapshot is none, since the snapshot
/// brings the whole of the range before it. What the trace cannot tell is a right half whose
/// creation a crash cut from it, or an install whose read-back a crash cut.
///
/// **The created-twice clause**: a `RangeCreated` of R on a node whose spans already
/// hold R — created there, or restated there since its last crash, with no
/// `RangeRemoved` of R and no `RaftRefused` of the node between — is a violation,
/// whatever made either creation: a split's apply, an install or a bootstrap. It is
/// SHARD.md §5's "the apply asserts" that R is not "already initialised here", asked of the
/// trace rather than of the node: as a node failure it stopped every voter of a split whose
/// id was taken twice before check 18 could read the reused id (D-109 §2),
/// and a fold stops nothing (D-116). It reads the spans the overlap clause
/// folds, which a crash forgets and the node's restatement states again: what the node
/// holds is what its trace has said since its last start, and a node that restates no R
/// holds none, which for a voter of R's split is the right half's clause's to see.
///
/// The overlap rule and a fresh right half's id do not keep every node from it. A node that
/// lost its store can get R by an install before its parent's log brings it to the split, or a
/// range that R has split into since. The split's apply makes no R beside either (D-214), and
/// the fold counts how often it finds one ([`OneOwnerPerKey::splits_beside_their_right_half`]).
///
/// Each clause keeps its own verdict ([`OneOwnerPerKey::overlap_verdict`],
/// [`OneOwnerPerKey::right_half_verdict`], [`OneOwnerPerKey::install_verdict`],
/// [`OneOwnerPerKey::created_twice_verdict`]), so a scenario can read them apart.
// D-107: check 8's two Stage C clauses.
// D-128: and what a switch replaced.
// D-116: and the created-twice clause.
// PROPOSED(D-141): the right half's clause under reading R, and the installed voters.
// D-218: a node owes the right half it has until it removes it, and each closed restatement
// is asked of every split.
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
    /// The replicas each node has, which its next restatement owes: (node, range). A node has
    /// one from its creation, from a statement of it, or from a traced apply of the split
    /// that makes it, through its crashes, until it removes it or its store is refused. The
    /// right half's clause asks only for right halves, and only of their splits' voters: an
    /// apply on any other node makes none.
    // D-218
    owed: BTreeSet<(u64, u64)>,
    /// The replicas a node removed and has not held since: (node, range).
    // D-218
    released: BTreeSet<(u64, u64)>,
    /// What the trace says of how far each replica has come, per (node, range).
    // D-218
    accounts: BTreeMap<(u64, u64), Account>,
    /// Per node, what it stated of each range since it last closed a start, in order: in its
    /// open start, and before that in those a crash cut.
    // D-218
    stating: BTreeMap<u64, BTreeMap<u64, Vec<Stated>>>,
    /// Every restatement closed so far, in order.
    // D-218
    closed: Vec<Restatement>,
    /// The highest generation at which each node is known to have left each range, by (node,
    /// range): what its collections say that it keeps, and what its starts find.
    // D-211
    left: BTreeMap<(u64, u64), u64>,
    /// The generation each replica stated last, by (node, range).
    // D-211
    generations: BTreeMap<(u64, u64), u64>,
    /// The generation each right half was created at.
    // D-211
    births: BTreeMap<u64, u64>,
    /// Installs read off a restatement, a crash having cut their switch before its
    /// read-back, counted over the fold (PROPOSED D-141).
    // PROPOSED(D-141)
    crash_cut_installs: usize,
    /// Splits that a node applied while it held their right half, or a range that the right half
    /// has split into, counted over the fold.
    // D-214
    beside: usize,
    /// Per (node, range), an install whose switch the node traced (`SpanInstalled`) and
    /// whose read-back (`RaftSnapshot { taken: false }`) it has not traced yet: the
    /// switch's instant.
    // PROPOSED(D-141)
    switching: BTreeMap<(u64, u64), Instant>,
    /// Per (node, range), the range's last install on the node since the node's last start, for
    /// the install clause.
    // D-220
    last_install: BTreeMap<(u64, u64), LastInstall>,
    /// Per (node, range), a switch a crash cut before its read-back: its index is the
    /// applied index the node's next restatement states the range at.
    // PROPOSED(D-141)
    switched_unread: BTreeMap<(u64, u64), Instant>,
    /// Installs read off a restatement — (node, range, the switch's instant) — whose
    /// installed voters are opened when the restatement closes, the node's spans then
    /// complete.
    // PROPOSED(D-141)
    restated_installs: Vec<(u64, u64, Instant)>,
    /// Every installed voter, in the order its wait opened.
    // PROPOSED(D-141)
    installed_voters: Vec<InstalledVoter>,
    /// Every restatement of a voter's P past a split which the restated form did not read as
    /// an apply that made the right half: an install had put P at or past the split, or P had
    /// applied it beside a part of the right half ([`Excused`]).
    // PROPOSED(D-141)
    // D-214: the part.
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

/// A range's last install on a node, as far as the trace has it.
// D-220
#[derive(Clone, Debug, Default)]
struct LastInstall {
    /// The spans that the switch replaced: of keys, and of the range's Raft state, which shares
    /// no key with a right half's span.
    replaced: Vec<(Bytes, Bytes)>,
    /// The last entry of the snapshot, once the read-back has said it.
    at: Option<u64>,
    /// The right halves that the range's splits have made on the node since the switch, each
    /// with its span and the split's index, until the read-back.
    made: Vec<(u64, (Bytes, Bytes), u64)>,
}

impl OneOwnerPerKey {
    fn server_of(&self, node: u64) -> u64 {
        self.servers.get(&node).copied().unwrap_or(node)
    }

    /// `node` has a replica of `range` from here, and owes it at every restatement until it
    /// removes it or its store is refused.
    // D-218
    fn owe(&mut self, node: u64, range: u64) {
        self.owed.insert((node, range));
        self.released.remove(&(node, range));
    }

    /// The ranges that `range` has split into, however often, by the splits known.
    // D-214
    fn parts_of(&self, range: u64) -> BTreeSet<u64> {
        let mut parts = BTreeSet::new();
        let mut split = vec![range];
        while let Some(range) = split.pop() {
            for (_, (right, _)) in self.splits.range((range, 0)..=(range, u64::MAX)) {
                if parts.insert(*right) {
                    split.push(*right);
                }
            }
        }
        parts
    }

    /// Whether `node` holds the right half `right`, and whether it holds a range that `right`
    /// has split into.
    // D-214
    fn holds_of(&self, node: u64, right: u64) -> (bool, bool) {
        let (held, parts) = (self.spans.get(&node), self.parts_of(right));
        (
            held.is_some_and(|held| held.contains_key(&right)),
            held.is_some_and(|held| held.keys().any(|range| parts.contains(range))),
        )
    }

    /// Records that `node`'s replica of `parent` applied the split at `index`, at `at`, which
    /// makes `right` on a voter. Where the node holds a part of `right` and not `right`, it makes
    /// none (D-214): the node is an installed voter from there. Where nothing of the node stands
    /// in its span, and the node has left `right` at a later generation than its first, it makes
    /// none either, and owes none (D-211).
    fn applied_split(&mut self, node: u64, parent: u64, index: u64, right: u64, at: Instant) {
        let holds = self.holds_of(node, right);
        let account = self.accounts.entry((node, parent)).or_default();
        // D-214
        if holds == (false, true) {
            account.reach(index, Some(at));
            self.open_installed_voters(node, parent, index..=index);
            return;
        }
        account.applied.insert(index);
        // D-211
        let left = self.left.get(&(node, right)).copied();
        if !left_later(left, self.births.get(&right).copied()) {
            self.owe(node, right);
        }
    }

    /// `node` left `range` at generation `at`, as its collection or its start says.
    // D-211
    fn leave(&mut self, node: u64, range: u64, at: u64) {
        let left = self.left.entry((node, range)).or_default();
        *left = (*left).max(at);
    }

    /// What a start of `node` with replicas of `ranges` says of the ranges in `departed`. One
    /// that it owed and holds no replica of was removed, if the removal is not of before the
    /// generation that the replica had stated: a crash cut its `RangeRemoved` from the trace.
    // D-211
    fn starts_without(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        for &(range, at) in departed {
            self.leave(node, range, at);
            let stated = self.generations.get(&(node, range)).copied();
            if !ranges.contains(&range) && stated.is_none_or(|stated| stated <= at) {
                self.let_go(node, range);
            }
        }
    }

    /// `node` owes `range` no more, and what the trace said of its replica goes with it.
    // D-218
    fn let_go(&mut self, node: u64, range: u64) {
        self.owed.remove(&(node, range));
        self.released.insert((node, range));
        self.accounts.remove(&(node, range));
        self.switching.remove(&(node, range));
        // D-220
        self.last_install.remove(&(node, range));
        self.generations.remove(&(node, range));
    }

    /// The split of `parent` at `index` into `right` is known from here, with the
    /// voters of the parent's configuration at it: every restatement closed by now is
    /// asked of it, and one that closed without a right half its node owed is a violation
    /// now.
    fn register(&mut self, parent: u64, index: u64, right: u64, voters: &[u64]) {
        if self.splits.contains_key(&(parent, index)) {
            return;
        }
        self.splits
            .insert((parent, index), (right, voters.to_vec()));
        let parts = self.parts_of(right);
        let birth = self.births.get(&right).copied();
        let answers = self
            .closed
            .iter()
            .map(|closed| closed.ask(parent, index, right, voters, &parts, birth))
            .collect();
        self.answered(answers);
        // PROPOSED(D-141): a node whose P an install put at or past the split is an
        // installed voter from that install. Only this split is asked. Every other one was
        // asked when it became known, or when the install was read. A node that is down states
        // no span, so asked again it would seem to lack the right halves it has.
        let nodes: Vec<u64> = self
            .accounts
            .keys()
            .filter(|(_, range)| *range == parent)
            .map(|(node, _)| *node)
            .collect();
        for node in nodes {
            self.open_installed_voters(node, parent, index..=index);
        }
    }

    /// Keeps what closed restatements answered (`Restatement::ask`).
    // D-218
    fn answered(&mut self, answers: Vec<Result<Option<Excused>, String>>) {
        for answer in answers {
            match answer {
                Ok(excused) => self.excused.extend(excused),
                Err(violation) => {
                    self.right_half.get_or_insert(violation);
                }
            }
        }
    }

    /// `node` closed its restatement, its spans complete. Every split known by now is asked
    /// of it here, and every later one once it is known (`register`). A replica it does not
    /// state is gone, and what the trace said of that replica with it.
    // D-218
    fn close(&mut self, node: u64) {
        let of = |replicas: &BTreeSet<(u64, u64)>| -> BTreeSet<u64> {
            replicas
                .range((node, 0)..=(node, u64::MAX))
                .map(|(_, range)| *range)
                .collect()
        };
        let held: BTreeSet<u64> = self
            .spans
            .get(&node)
            .map(|held| held.keys().copied().collect())
            .unwrap_or_default();
        let closed = Restatement {
            node,
            server: self.server_of(node),
            stated: self.stating.remove(&node).unwrap_or_default(),
            lost: of(&self.owed).difference(&held).copied().collect(),
            removed: of(&self.released),
            left: self
                .left
                .range((node, 0)..=(node, u64::MAX))
                .map(|((_, range), at)| (*range, *at))
                .collect(),
            held,
        };
        self.accounts
            .retain(|(of, range), _| *of != node || closed.held.contains(range));
        for range in &closed.held {
            let account = self.accounts.entry((node, *range)).or_default();
            for statement in closed.stated.get(range).into_iter().flatten() {
                account.reach(statement.at, None);
            }
        }
        let answers = self
            .splits
            .iter()
            .map(|((parent, index), (right, voters))| {
                let (parts, birth) = (self.parts_of(*right), self.births.get(right).copied());
                closed.ask(*parent, *index, *right, voters, &parts, birth)
            })
            .collect();
        self.answered(answers);
        self.closed.push(closed);
    }

    /// Opens a wait for the right half of each known split of `range`, at an index among
    /// `splits`, that an install put `node`'s replica past, or that this replica applied beside
    /// a part of the right half (D-214). The node has to be a voter of the parent's
    /// configuration there. None opens where it holds that right half or removed it, or where a
    /// wait is already open for it (PROPOSED D-141).
    // PROPOSED(D-141)
    // D-214: the apply beside a part.
    fn open_installed_voters(&mut self, node: u64, range: u64, splits: RangeInclusive<u64>) {
        let server = self.server_of(node);
        let held = self.spans.get(&node);
        let Some(account) = self.accounts.get(&(node, range)) else {
            return;
        };
        let splits = (range, *splits.start())..=(range, *splits.end());
        let mut opened = Vec::new();
        for ((_, index), (right, voters)) in self.splits.range(splits) {
            if let Some(Passed::Installed(at, since)) = account.passed(*index)
                && voters.contains(&server)
                && !held.is_some_and(|held| held.contains_key(right))
                && !self.released.contains(&(node, *right))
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
    }

    /// Ends `node`'s open waits for `right`, or for every right half where `right` is
    /// `None`, at `at` (PROPOSED D-141).
    // PROPOSED(D-141)
    fn end_installed_voters(&mut self, node: u64, right: Option<u64>, at: Instant, how: WaitEnded) {
        for wait in &mut self.installed_voters {
            if wait.node == node
                && wait.ended.is_none()
                && right.is_none_or(|right| wait.right == right)
            {
                wait.ended = Some((at, how));
            }
        }
    }

    /// The right half's clause's words for `node` lacking `right`, its replica of `parent`
    /// come past the split as `passed` says, or not stated past it.
    fn missing(
        node: u64,
        parent: u64,
        index: u64,
        right: u64,
        passed: Option<Passed>,
        at: &str,
    ) -> String {
        let owes = match passed {
            Some(Passed::Applied) => format!("its replica of range {parent} has applied it"),
            // PROPOSED(D-141)
            Some(Passed::Installed(..)) => format!(
                "an install put its replica of range {parent} at or past it, after which the \
                 node held the right half"
            ),
            None => "the node held the right half".to_owned(),
        };
        format!(
            "one owner per key: node {node} is a voter of range {parent}'s configuration at \
             its split at index {index}, {owes}, and {at} it holds no replica of the right \
             half {right} (SHARD.md §8, check 8)"
        )
    }

    /// `node` holds `range` over `[start, end)` from here, and owes it (`owe`): no other of
    /// its spans may overlap it. `since` is the record that put it there, where it was not
    /// already.
    fn hold(&mut self, node: u64, range: u64, start: &Bytes, end: &Bytes, since: Since) {
        self.held_since.entry((node, range)).or_insert(since);
        self.owe(node, range);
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

    /// Asks the install clause of the right halves that `range`'s splits have made on `node`
    /// since the range's last install there, once that install's read-back has said where its
    /// snapshot ends.
    // D-220
    fn made_after_a_switch(&mut self, node: u64, range: u64) {
        let Some(installed) = self.last_install.get_mut(&(node, range)) else {
            return;
        };
        let Some(at) = installed.at else {
            return;
        };
        for (right, (start, end), split) in std::mem::take(&mut installed.made) {
            if split > at || self.install.is_some() {
                continue;
            }
            let shares = |(from, to): &&(Bytes, Bytes)| *from < end && start < *to;
            if let Some((from, to)) = installed.replaced.iter().find(shares) {
                self.install = Some(format!(
                    "one owner per key: an install of range {range} on node {node} replaced \
                     [{from:?}, {to:?}) by a snapshot at index {at}, and the range's split at \
                     {split} made its replica of range {right} over [{start:?}, {end:?}) there, \
                     traced after the switch that removed that replica's keys (SHARD.md §5, §8; \
                     §11, storage 5: an install replaces its own span's keys)"
                ));
            }
        }
    }

    /// The first right half that `node` owes as a voter of its split and does not hold, as a
    /// violation at `at`, an apply. A node that is up holds every replica it has but those a
    /// traced apply should have made, so the reason is an apply.
    fn owed_and_missing(&self, node: u64, at: &str) -> Option<String> {
        let server = self.server_of(node);
        let held = self.spans.get(&node);
        self.splits
            .iter()
            .find_map(|((parent, index), (right, voters))| {
                (voters.contains(&server)
                    && self.owed.contains(&(node, *right))
                    && !held.is_some_and(|held| held.contains_key(right)))
                .then(|| {
                    let passed = Some(Passed::Applied);
                    Self::missing(node, *parent, *index, *right, passed, at)
                })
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
                generation,
                voters,
                floor_index,
                ..
            } => {
                // D-211
                self.generations.insert((node, *range), *generation);
                if *cause == RangeCause::Split {
                    self.births.entry(*range).or_insert(*generation);
                }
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
                    // D-220
                    if let Some(installed) = self.last_install.get_mut(&(node, *parent)) {
                        let span = (start.clone(), end.clone());
                        installed.made.push((*range, span, *floor_index));
                        self.made_after_a_switch(node, *parent);
                    }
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
                ..
            } => {
                self.generations.insert((node, *range), *generation);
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
                // What a restatement says of P, asked of the splits of P at its close.
                if !self.restated.contains(&node) {
                    // PROPOSED(D-141): a switch a crash cut before its read-back put P
                    // where this restatement states it.
                    if let Some(since) = self.switched_unread.remove(&(node, *range)) {
                        let account = self.accounts.entry((node, *range)).or_default();
                        account.reach(*applied, Some(since));
                        self.restated_installs.push((node, *range, since));
                        self.crash_cut_installs += 1;
                    }
                    let before = self.accounts.get(&(node, *range)).cloned();
                    let stated = self.stating.entry(node).or_default();
                    stated.entry(*range).or_default().push(Stated {
                        at: *applied,
                        before: before.unwrap_or_default(),
                    });
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                // D-214
                let (whole, part) = self.holds_of(node, *right);
                self.beside += usize::from(whole || part);
                self.applied_split(node, *range, *index, *right, record.at);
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
                let account = self.accounts.entry((node, *range)).or_default();
                account.reach(*last_index, Some(since));
                self.open_installed_voters(node, *range, 0..=u64::MAX);
                // D-220
                if let Some(installed) = self.last_install.get_mut(&(node, *range)) {
                    installed.at = Some(*last_index);
                    self.made_after_a_switch(node, *range);
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: ApplyEffect::Took,
                ..
            } if self.splits.contains_key(&(*range, *index)) => {
                let (right, _) = self.splits[&(*range, *index)];
                self.applied_split(node, *range, *index, right, record.at);
                if self.right_half.is_none() {
                    self.right_half =
                        self.owed_and_missing(node, &format!("at its apply of {index}"));
                }
            }
            // D-128
            TraceEvent::SpanInstalled {
                spans,
                added,
                repair,
                ..
            } => {
                self.replaced(node, spans);
                // D-220: a split's non-voter's step names P's Raft keys too, and is no
                // install. No read-back follows it, so nothing is judged by it.
                let switch = LastInstall {
                    replaced: spans.clone(),
                    ..LastInstall::default()
                };
                for range in spans.iter().filter_map(|(start, _)| raft_group_of(start)) {
                    self.last_install.insert((node, range), switch.clone());
                }
                // PROPOSED(D-141): the switch of an install of each range whose Raft
                // keys it names, read back at its `RaftSnapshot` unless a crash cuts it.
                // D-167: a switch that puts nothing in is a deletion, which has no read-back.
                let installs = !added.is_empty() || repair.is_some();
                if installs && self.restated.contains(&node) {
                    for range in spans.iter().filter_map(|(start, _)| raft_group_of(start)) {
                        self.switching.entry((node, range)).or_insert(record.at);
                    }
                }
            }
            TraceEvent::RangeRemoved { range, kept, .. } => {
                if let Some(held) = self.spans.get_mut(&node) {
                    held.remove(range);
                }
                self.held_since.remove(&(node, *range));
                // D-218: the node owes the range no more, and what the trace said of the
                // replica goes with it. A restatement is never open here: a node removes a
                // replica only once it has restated all of them.
                self.let_go(node, *range);
                // D-211
                if let Some(kept) = kept {
                    self.leave(node, *range, kept.excluded_at);
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.restated.remove(&node);
                self.splitting.remove(&node);
                // D-220
                self.last_install.retain(|(of, _), _| *of != node);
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
                for (of, range, at) in &self.restated_installs {
                    if *of == node {
                        self.switched_unread.entry((node, *range)).or_insert(*at);
                    }
                }
                self.restated_installs.retain(|(of, ..)| *of != node);
                // D-218: what a start that this crash cuts has stated stays in `stating`, for
                // the next start that closes.
            }
            TraceEvent::RaftRefused { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.owed.retain(|(of, _)| *of != node);
                self.accounts.retain(|(of, _), _| *of != node);
                self.generations.retain(|(of, _), _| *of != node);
                self.splitting.remove(&node);
                self.stating.remove(&node);
                // D-220
                self.last_install.retain(|(of, _), _| *of != node);
                // PROPOSED(D-141): installs count since the last refusal, and a refusal
                // ends every wait.
                self.switching.retain(|(of, _), _| *of != node);
                self.switched_unread.retain(|(of, _), _| *of != node);
                self.restated_installs.retain(|(of, ..)| *of != node);
                self.end_installed_voters(node, None, record.at, WaitEnded::Refused);
            }
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => {
                self.restated.insert(node);
                self.starts_without(node, ranges, departed);
                self.close(node);
                // PROPOSED(D-141): the installed voters a crash-cut switch makes, now the
                // spans are complete.
                let installs: Vec<u64> = self
                    .restated_installs
                    .iter()
                    .filter(|(of, ..)| *of == node)
                    .map(|(_, range, _)| *range)
                    .collect();
                self.restated_installs.retain(|(of, ..)| *of != node);
                for range in installs {
                    self.open_installed_voters(node, range, 0..=u64::MAX);
                }
                self.switched_unread.retain(|(of, _), _| *of != node);
                // PROPOSED(D-141), round 3: a wait whose right half this restatement holds
                // ends here, however R reached the node: a crash that cut R's install
                // between its switch and its `RangeCreated`, or a split that became known
                // while the node was down after R's creation.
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

    /// Every restatement past a split by a voter which the right half's clause excused: since
    /// the node's last refusal an install had put its P at or past the split (PROPOSED D-141),
    /// or its P had applied the split beside a part of the right half, which makes none (D-214).
    /// See [`Excused`].
    // PROPOSED(D-141)
    // D-214: the apply beside a part.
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

    /// How many splits a node applied while it held their right half R already, or a range that
    /// R has split into (D-214): an install gave it that range before the parent's log brought
    /// it to the split. The apply leaves the range as it is. Under `SplitIgnoresHeldRightHalf`
    /// it makes R, a second time, which the created-twice clause names, or over a part of R,
    /// which the overlap clause names. Where the node was no voter of the parent it removes the
    /// range's keys, which the install clause names.
    // D-214
    #[must_use]
    pub fn splits_beside_their_right_half(&self) -> usize {
        self.beside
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

/// How the folds that wait for a change end their words at a run's end.
// D-NNN
const UNTRACED: &str = "judged where the run ends, for no apply had traced the change that it \
                        waited for";

/// Check 9, serving within span, over check 7's map.
///
/// A replica whose node crashed between a durable apply and its trace goes by a descriptor
/// that the map does not have yet. What it serves by its own statement of that descriptor has
/// to agree with the statement, and waits. It is judged against the map once the map has a
/// value of the statement's generation there, and again at each later value of the range. If none
/// lands, it is a violation at the run's end where it was one at once
/// ([`ServingWithinSpan::ended`]). So a statement defers a verdict and never gives one, as in
/// check 16 (D-192).
// D-NNN: what a replica serves by a descriptor that only it has stated.
#[derive(Clone, Debug, Default)]
pub struct ServingWithinSpan {
    /// What waits or has waited, in trace order, each with the index and the generation that its
    /// replica had stated. While it waits, it has the violation that it was by the map when it
    /// began to.
    // D-NNN
    waiting: Vec<((u64, u64), Served, Option<String>)>,
    /// How many have waited.
    // D-NNN
    waited: usize,
    violation: Option<String>,
}

/// One apply or read of a key, as check 9 judges it.
// D-NNN
#[derive(Clone, Debug)]
struct Served {
    server: u64,
    range: u64,
    key: Bytes,
    how: How,
}

/// Whether a key was applied, with the effect, or read, and at which index.
// D-NNN
#[derive(Clone, Debug)]
enum How {
    Applied(u64, ApplyEffect),
    Read(u64),
}

impl Served {
    /// The last index whose change the key's use follows.
    const fn after(&self) -> u64 {
        match self.how {
            How::Applied(index, _) => index.saturating_sub(1),
            How::Read(applied) => applied,
        }
    }

    /// The descriptor in force for it, by the map.
    fn held<'a>(&self, descriptors: &'a Descriptors) -> Option<&'a Held> {
        match self.how {
            How::Applied(index, _) => descriptors.before(self.range, index),
            How::Read(applied) => descriptors.at(self.range, applied),
        }
    }

    /// What is wrong with it where `held` is the descriptor in force.
    fn fault(&self, held: Option<&Held>) -> Option<String> {
        let Self {
            server, range, key, ..
        } = self;
        let encoded = user_key(key);
        match (&self.how, held) {
            (How::Applied(index, _), None) => Some(format!(
                "serving within span: server {server} applied index {index} of range \
                 {range} for key {key:?} with no descriptor in force before it"
            )),
            (How::Applied(index, ApplyEffect::Applied), Some(held)) if !held.serves(&encoded) => {
                Some(format!(
                    "serving within span: server {server} applied index {index} of \
                     range {range} for key {key:?}, which its descriptor in force \
                     there ({held:?}) does not serve (SHARD.md §3, at apply)"
                ))
            }
            (How::Applied(index, ApplyEffect::OutOfSpan), Some(held)) if held.serves(&encoded) => {
                Some(format!(
                    "serving within span: server {server} refused index {index} of \
                     range {range} for key {key:?} as out of span, which its \
                     descriptor in force there ({held:?}) serves"
                ))
            }
            (How::Read(applied), held) if !held.is_some_and(|held| held.serves(&encoded)) => {
                Some(format!(
                    "serving within span: server {server} served a read of {key:?} \
                     from range {range} at applied index {applied}, whose descriptor \
                     there ({held:?}) does not serve it (SHARD.md §3, at serving)"
                ))
            }
            _ => None,
        }
    }
}

impl ServingWithinSpan {
    /// Folds one record against `descriptors` as they stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let served = match &record.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                key: Some(key),
                effect,
                ..
            } => Served {
                server: *server,
                range: *range,
                key: key.clone(),
                how: How::Applied(*index, *effect),
            },
            // A read served by the root or the meta range is a lookup, which any key
            // may ask (SHARD.md §1, §3; Q36): check 16 holds meta to account.
            // D-098
            TraceEvent::RaftRead { range, .. } if RangeId(*range).is_system() => return,
            TraceEvent::RaftRead {
                server,
                range,
                key,
                applied,
                ..
            } => Served {
                server: *server,
                range: *range,
                key: key.clone(),
                how: How::Read(*applied),
            },
            // The records that can put the value some wait for.
            // D-NNN
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                self.landed(*range, descriptors);
                return;
            }
            _ => return,
        };
        let node = record.node.map(|node| u64::from(node.get()));
        // D-NNN: by its own statement first, and then by the map once that has caught up.
        if let Some((at, stated)) = descriptors.stated_ahead(node, served.range, served.after()) {
            self.violation = served.fault(Some(stated));
            let at_once = served.fault(served.held(descriptors));
            (self.waiting).push(((at, stated.generation), served, at_once));
            self.waited += 1;
        } else {
            self.violation = served.fault(served.held(descriptors));
        }
    }

    /// Judges what waited for `range`, wherever the map has caught up with the statement. It is
    /// judged again at each later value: a change between the statement and the key's use can be
    /// traced after the statement has landed.
    // D-NNN
    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        for ((at, generation), served, at_once) in &mut self.waiting {
            if served.range != range || !descriptors.reaches(range, *at, *generation) {
                continue;
            }
            *at_once = None;
            let fault = served.fault(served.held(descriptors));
            self.violation = self.violation.take().or(fault);
        }
    }

    /// Check 9's verdict on a whole run: [`ServingWithinSpan::verdict`], and then what still
    /// waits. It is a violation where the map made it one when it began to wait, and where the
    /// map as it stands does. A statement that nothing confirmed excuses nothing, whatever else
    /// landed since. Never asked of a prefix (D-192).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-NNN
    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|(_, served, at_once)| {
                (at_once.clone()).or_else(|| served.fault(served.held(descriptors)))
            })
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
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
///
/// A write is taken at the generation its replica had stated where the map has none as late
/// yet. One that breaks the rule by that generation is a violation at once. One that the map does
/// not show to be right waits until the map has a value of that generation. It is judged by the
/// map then, and again at each later value of its range or of the range that wrote the key before
/// it. If none lands, it is a violation at the run's end where the map made it one at once, and
/// where the map as it stands does ([`GenerationsRise::ended`]). For all this the map gives the
/// generation of both writes: what a replica stated for the first is not held against what the map
/// has for the second. And within one range the log orders the writes, not the trace: a crash can
/// hide the first apply of an index until after a later index of the same range was applied and
/// traced.
// D-NNN: the generation that only the replica has stated, and the order of one range's writes.
#[derive(Clone, Debug, Default)]
pub struct GenerationsRise {
    /// Each (range, index) whose first applied write has been folded.
    seen: BTreeMap<(u64, u64), ()>,
    /// Per key, the write that came last.
    last: BTreeMap<Bytes, Written>,
    /// The writes that wait or have waited, for the map did not show them to be right, in trace
    /// order.
    // D-NNN
    waiting: Vec<Unshown>,
    /// How many have waited.
    // D-NNN
    waited: usize,
    violation: Option<String>,
}

/// A write of a key, as check 10 holds the next one to it.
// D-NNN
#[derive(Clone, Copy, Debug)]
struct Written {
    range: u64,
    index: u64,
    /// The generation that it was taken at: the one that its replica had stated, or the map's.
    generation: u64,
    /// The generation that the map gave it, if it had one.
    by_map: Option<u64>,
}

/// A write that waits.
// D-NNN
#[derive(Clone, Debug)]
struct Unshown {
    key: Bytes,
    range: u64,
    index: u64,
    /// The index and the generation that its replica had stated.
    stated: (u64, u64),
    /// The range and the index of the write that it came after.
    after: Option<(u64, u64)>,
    /// The violation that it was by the map when it began to wait, while it waits.
    at_once: Option<String>,
}

impl Unshown {
    /// What is wrong with it by the map as it stands.
    fn fault(&self, descriptors: &Descriptors) -> Option<String> {
        let by_map = |range, index| Some(descriptors.before(range, index)?.generation);
        let after = (self.after).and_then(|(by, at)| Some((by_map(by, at)?, by)));
        let generation = by_map(self.range, self.index);
        GenerationsRise::fault(&self.key, (self.range, self.index), generation, after)
    }
}

impl GenerationsRise {
    /// What is wrong with a write of `key` at the range and index of `at` by `generation`, after
    /// one by the generation and the range of `last`.
    fn fault(
        key: &Bytes,
        at: (u64, u64),
        generation: Option<u64>,
        last: Option<(u64, u64)>,
    ) -> Option<String> {
        let (range, index) = at;
        let Some(generation) = generation else {
            return Some(format!(
                "owners' generations: index {index} of range {range} wrote {key:?} with no \
                 descriptor in force before it"
            ));
        };
        let (last, by) = last?;
        (generation < last || (by != range && generation <= last)).then(|| {
            format!(
                "owners' generations: range {range} wrote {key:?} at index {index} at \
                 generation {generation}, after range {by} wrote it at generation {last}: \
                 along the ownership of a key generations strictly rise (SHARD.md §1)"
            )
        })
    }

    /// Folds one record against `descriptors` as they stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let (range, index, key) = match &record.event {
            TraceEvent::RaftApply {
                range,
                index,
                key: Some(key),
                effect: ApplyEffect::Applied,
                ..
            } => (*range, *index, key),
            // The records that can put the value some wait for.
            // D-NNN
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                self.landed(*range, descriptors);
                return;
            }
            _ => return,
        };
        if self.seen.insert((range, index), ()).is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        let by_map = descriptors.before(range, index).map(|held| held.generation);
        // D-NNN: the generation that only this replica has stated.
        let stated = descriptors
            .stated_ahead(node, range, index.saturating_sub(1))
            .map(|(at, held)| (at, held.generation));
        // An earlier write of the range that wrote the key last, first traced after it.
        // D-NNN
        let last = self.last.get(key).copied();
        let earlier = last.is_some_and(|last| last.range == range && last.index > index);
        let after = last.filter(|_| !earlier);
        let taken = after.map(|last| (last.generation, last.range));
        let fault = |generation, last| Self::fault(key, (range, index), generation, last);
        let generation = stated.map(|(_, generation)| generation).or(by_map);
        self.violation = fault(generation, taken);
        let (None, Some(generation)) = (&self.violation, generation) else {
            return;
        };
        // D-NNN: by the map alone, and so by the generations that the map gave to both.
        if let (Some(stated), Some(_)) = (stated, fault(by_map, taken)) {
            let by_both = after.and_then(|last| Some((last.by_map?, last.range)));
            self.waiting.push(Unshown {
                key: key.clone(),
                range,
                index,
                stated,
                after: after.map(|last| (last.range, last.index)),
                at_once: fault(by_map, by_both),
            });
            self.waited += 1;
        }
        match self.last.get_mut(key).filter(|_| earlier) {
            // The later write stays the last, and is of no lower generation than this one.
            Some(last) => {
                last.generation = last.generation.max(generation);
                last.by_map = last.by_map.max(by_map);
            }
            None => {
                let written = Written {
                    range,
                    index,
                    generation,
                    by_map,
                };
                self.last.insert(key.clone(), written);
            }
        }
    }

    /// Judges what waited, wherever the map has caught up with the statement, where the map's new
    /// value is of the range of the write or of the one before it. By the stated generation the
    /// write kept the rule, against the generation that the one before it was taken at. The map can
    /// give that one a later generation, for its replica may not have traced a change below it.
    // D-NNN
    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        for write in &mut self.waiting {
            let (at, generation) = write.stated;
            let of = write.range == range || write.after.is_some_and(|(by, _)| by == range);
            if !of || !descriptors.reaches(write.range, at, generation) {
                continue;
            }
            write.at_once = None;
            let fault = write.fault(descriptors);
            self.violation = self.violation.take().or(fault);
        }
    }

    /// Check 10's verdict on a whole run: [`GenerationsRise::verdict`], and then what still waits.
    /// It is a violation where the map made it one when it began to wait, and where the map as it
    /// stands does. Never asked of a prefix (D-192).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-NNN
    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|write| (write.at_once.clone()).or_else(|| write.fault(descriptors)))
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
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
/// R is fresh — nothing had taken R's id before that split's first `RangeSplit`, and what a
/// node had of R before it can come of that split (`Early`) — and R lies in a block a
/// `RangeIdsLeased` traced before it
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
///
/// **A change on top of one that no replica has traced waits.** A leader whose node crashed
/// between a durable apply and its trace splits or moves the range again from what it
/// restated. The map then lacks the descriptor that the second change starts from, or the
/// history lacks the apply of a configuration below it. The second change is judged once a
/// replica has traced the first. If none does, it is a violation at the run's end where it was
/// one at once ([`SplitLineage::ended`]).
// D-100
// D-106: check 18's configuration history keyed on the configuration in force.
// D-NNN: a change that waits for the one before it.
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
    /// The ids that are taken: of each right half that a split named, of each range made at the
    /// bootstrap, and of each that was installed or split where check 7's map had a value of it.
    named: BTreeSet<u64>,
    /// What nodes had of ranges that check 7's map had no value of at that index.
    // D-NNN
    early: BTreeMap<u64, Vec<Early>>,
    /// The first `RangeSplit` of each (parent, index): the right half and the key.
    splits: BTreeMap<(u64, u64), (u64, Bytes)>,
    /// Splits whose values await the first `RaftApply` of (parent, index), which
    /// carries the split entry's term: (parent, index) to the right half.
    pending: BTreeMap<(u64, u64), u64>,
    /// The right halves' creations seen: right to (parent, floor index, floor term).
    creations: BTreeMap<u64, (Option<u64>, u64, u64)>,
    /// The changes that wait for one before them, in trace order.
    // D-NNN
    waiting: Vec<Change>,
    /// How many have waited.
    // D-NNN
    waited: usize,
    violation: Option<String>,
}

/// A change of a range's descriptor, or a configuration entry, at its first apply.
// D-NNN
#[derive(Clone, Debug)]
struct Change {
    range: u64,
    index: u64,
    /// The index and the generation that the replica had stated below `index`, where the map had
    /// none as late.
    stated: Option<(u64, u64)>,
    what: ChangeOf,
    /// The violation that it was by the trace when it began to wait.
    at_once: Option<String>,
}

/// What a [`Change`] is.
// D-NNN
#[derive(Clone, Debug)]
enum ChangeOf {
    Split { right: u64, key: Bytes },
    Configuration(Candidate),
}

/// A replica that a node had, by an install or as the parent of a split, before the trace had
/// any split that makes its range. That split is at or below `index`, and check 7's map comes to
/// `generation` there once every change is traced. Where either is not so, the replica is of
/// another range, and the split took its id a second time.
// D-NNN
#[derive(Clone, Copy, Debug)]
struct Early {
    index: u64,
    generation: u64,
}

/// What is wrong with a split whose right half's id was taken before it.
fn taken_before(range: u64, index: u64, right: u64) -> String {
    format!(
        "range {range}'s split at index {index} names right half {right}, which a creation or a \
         split had named before it (SHARD.md §5, Q17: the right half's id is fresh)"
    )
}

impl SplitLineage {
    /// Notes that a node had `range` at `index` with no value of it in check 7's map.
    // D-NNN
    fn had_early(&mut self, range: u64, index: u64, generation: u64) {
        if self.named.contains(&range) {
            return;
        }
        let early = self.early.entry(range).or_default();
        early.push(Early { index, generation });
        self.waited += 1;
    }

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

    /// Judges `change`, or has it wait where the trace does not say yet what it starts from.
    // D-NNN
    fn judge_or_wait(&mut self, mut change: Change, descriptors: &Descriptors) {
        if self.known_below(&change, descriptors) {
            self.judge(&change, descriptors);
        } else {
            let mut now = self.clone();
            now.judge(&change, descriptors);
            change.at_once = now.violation;
            self.waiting.push(change);
            self.waited += 1;
        }
    }

    fn judge(&mut self, change: &Change, descriptors: &Descriptors) {
        let (range, index) = (change.range, change.index);
        match &change.what {
            ChangeOf::Split { right, key } => {
                self.check_values(range, index, *right, key, descriptors);
            }
            ChangeOf::Configuration(configuration) => {
                self.check_configuration(range, index, configuration, descriptors);
            }
        }
    }

    /// Whether the trace says what `change` starts from: the map has caught up with what its
    /// replica had stated, and the latest configuration below it has been applied somewhere.
    // D-NNN
    fn known_below(&self, change: &Change, descriptors: &Descriptors) -> bool {
        let (range, below) = (change.range, change.index.saturating_sub(1));
        let unlanded = |(at, generation)| !descriptors.reaches(range, at, generation);
        if change.stated.is_some_and(unlanded) {
            return false;
        }
        let Some(history) = self.configs.get(&range) else {
            return true;
        };
        for (at, candidates) in history.range(..=below).rev() {
            if candidates.iter().any(|candidate| candidate.entry.is_none()) {
                return true;
            }
            match self.committed.get(&(range, *at)) {
                None => return false,
                Some(entry) if candidates.iter().any(|c| c.entry.as_ref() == Some(entry)) => {
                    return true;
                }
                Some(_) => {}
            }
        }
        true
    }

    /// Judges the changes of `range` that waited and wait no longer.
    // D-NNN
    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        if !self.waiting.iter().any(|change| change.range == range) {
            return;
        }
        let (landed, waiting): (Vec<Change>, _) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|change| change.range == range && self.known_below(change, descriptors));
        self.waiting = waiting;
        for change in &landed {
            self.judge(change, descriptors);
        }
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
                generation,
                voters,
                floor_index,
                floor_term,
                ..
            } => {
                if *cause == RangeCause::Split {
                    self.creations
                        .entry(*range)
                        .or_insert((*parent, *floor_index, *floor_term));
                } else if descriptors.at(*range, *floor_index).is_some() {
                    self.named.insert(*range);
                } else {
                    // D-NNN: an install of a range whose own creation is still to be traced.
                    self.had_early(*range, *floor_index, *generation);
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
                self.landed(*range, descriptors);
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
                // D-NNN: a replica from below this split is not of the range that it makes.
                let older = (self.early.get(right))
                    .is_some_and(|had| had.iter().any(|early| early.index < *index));
                if self.named.contains(right) || older {
                    self.fail(taken_before(*range, *index, *right));
                    return;
                }
                if descriptors.before(*range, *index).is_some() {
                    self.named.insert(*range);
                } else {
                    // D-NNN: the split that makes this range is still to be traced. A replica
                    // that had stated nothing below the index is of no range the map can have.
                    let below = index.saturating_sub(1);
                    let (at, generation) = (descriptors.stated_ahead(node, *range, below))
                        .map_or((below, u64::MAX), |(at, held)| (at, held.generation));
                    self.had_early(*range, at, generation);
                }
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
                // D-NNN: the generation that only this replica has stated below the index.
                let stated = descriptors
                    .stated_ahead(node, *range, index.saturating_sub(1))
                    .map(|(at, held)| (at, held.generation));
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
                        let what = ChangeOf::Configuration(configuration);
                        let (range, index) = (*range, *index);
                        self.judge_or_wait(
                            Change {
                                range,
                                index,
                                stated,
                                what,
                                at_once: None,
                            },
                            descriptors,
                        );
                    }
                }
                self.landed(*range, descriptors);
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
                let what = ChangeOf::Split {
                    right,
                    key: key.clone(),
                };
                let (range, index) = (*range, *index);
                self.judge_or_wait(
                    Change {
                        range,
                        index,
                        stated,
                        what,
                        at_once: None,
                    },
                    descriptors,
                );
                self.check_id(range, index, right, *entry_term, ids);
            }
            _ => {}
        }
    }

    /// The values a split leaves, checked at its first apply (SHARD.md §8, check 18), or
    /// once the change below it is traced (D-NNN).
    fn check_values(
        &mut self,
        parent: u64,
        index: u64,
        right: u64,
        key: &Bytes,
        descriptors: &Descriptors,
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
            }
            None => {
                self.fail(format!(
                    "right half {right} of range {parent}'s split at index {index} traced no \
                     `RangeCreated`"
                ));
            }
        }
    }

    /// The right half's id, checked at the split's first apply against the blocks granted by
    /// then (SHARD.md §8, check 18). It says nothing where the values already failed.
    fn check_id(&mut self, parent: u64, index: u64, right: u64, term: u64, ids: &IdsUnique) {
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

    /// Check 18's split and configuration clauses on a whole run: [`SplitLineage::verdict`],
    /// and then what still waits. A change is a violation where it was one when it began to
    /// wait, and where the map as it stands makes it one. A range's id was taken twice where a
    /// split made the range and the map never came to what a node had of it before. Never asked
    /// of a prefix (D-192).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-NNN
    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        if self.waiting.is_empty() && self.early.is_empty() {
            return Ok(());
        }
        let mut ended = self.clone();
        for change in &self.waiting {
            ended.violation = ended.violation.or_else(|| change.at_once.clone());
            ended.judge(change, descriptors);
        }
        for ((parent, index), (right, _)) in &self.splits {
            let unreached =
                |early: &Early| !descriptors.reaches(*right, early.index, early.generation);
            if (self.early.get(right)).is_some_and(|had| had.iter().any(unreached)) {
                ended.fail(taken_before(*parent, *index, *right));
            }
        }
        (ended.verdict()).map_err(|fault| format!("{fault}; {UNTRACED}"))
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
    /// before the value lands is no evidence either way. So it is in [`all`], in
    /// [`all_for_moves`] and in [`Checker::ended`], and not in [`Checker::verdict`] or
    /// any fold's own verdict, which D-106's prefix equivalence compares. Every run that
    /// passed check 16 before D-192 has no waiting record: one waits only where that check
    /// failed at once.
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
///
/// **A span that only replicas have stated.** A leader whose node crashed between a split's
/// durable apply and its trace can split the range again before any replica traces the first
/// split. The map then has the second split's halves and not the first one's right half. A
/// gap waits where the descriptors stated past each range's latest value hold all of it. So
/// does an overlap with the old span of a range that a replica has stated clear of it. Each
/// waits until the latest spans are right and an apply has traced what was stated. A span that
/// comes right by another change excuses no statement. What still waits at the run's end is a
/// violation ([`Tiling::ended`]).
// PROPOSED(D-140): check 19 (the owner's ruling on D-093).
// D-NNN: what waits for a value that is only stated.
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
    /// The gaps that wait, in trace order.
    // D-NNN
    waiting: Vec<Gap>,
    /// The overlaps that wait, in trace order.
    // D-NNN
    overlaps: Vec<Overlapped>,
    /// How many gaps and overlaps have waited.
    // D-NNN
    waited: usize,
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

/// A gap that waits, with what the replicas had stated past the latest values, and with the
/// violation's words.
// D-NNN
#[derive(Clone, Debug)]
struct Gap {
    start: Bytes,
    end: Bytes,
    stated: Vec<(u64, Statement)>,
    words: String,
}

/// An overlap that waits: `range`'s span and `other`'s, the statements that have `other` clear
/// of `range`, and the violation's words.
// D-NNN
#[derive(Clone, Debug)]
struct Overlapped {
    range: u64,
    other: u64,
    clear: Vec<Statement>,
    words: String,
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
                self.settle(descriptors);
            }
            TraceEvent::RangeDescriptor { range, .. } => {
                self.refresh(*range, descriptors, node, "descriptor", false);
                self.settle(descriptors);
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
                    self.settle(descriptors);
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: effect @ (ApplyEffect::Took | ApplyEffect::Aborted | ApplyEffect::Refused),
                ..
            } => {
                if self.gap.is_none() {
                    return;
                }
                let stated: Vec<_> = descriptors.stated_past_the_latest().collect();
                let spans = in_order(stated.iter().map(|(_, statement)| &statement.held));
                for (start, end) in self.gaps() {
                    let words = format!(
                        "ranges tile the keyspace: after node {node:?}'s apply of range \
                         {range}'s index {index}, a range command that applied as {}, no \
                         range's latest span holds {start:?}..{end:?} of the keyspace the \
                         bootstrap made addressable (SHARD.md §1, §8, check 19)",
                        effect.as_str()
                    );
                    // D-NNN: a gap that stated descriptors hold waits for their values.
                    if !uncovered(&start, &end, &spans).is_empty() {
                        self.violation = Some(words);
                        return;
                    }
                    if !(self.waiting.iter()).any(|gap| (&gap.start, &gap.end) == (&start, &end)) {
                        let stated = stated.iter().map(|&(of, it)| (of, it.clone())).collect();
                        self.waiting.push(Gap {
                            start,
                            end,
                            stated,
                            words,
                        });
                        self.waited += 1;
                    }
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
            let mut waits = Vec::new();
            for (other, held) in &self.latest {
                if *other == range
                    || self.dropped.contains_key(other)
                    || held.start >= tile.end
                    || tile.start >= held.end
                {
                    continue;
                }
                let words = format!(
                    "ranges tile the keyspace: range {range}'s latest span {:?}..{:?}, its \
                     value at index {}, overlaps range {other}'s, {:?}..{:?} at index {}, at \
                     node {node:?}'s {what} (SHARD.md §8, check 19)",
                    tile.start, tile.end, tile.index, held.start, held.end, held.index
                );
                // D-NNN: a range stated clear of this one waits for that value.
                let clear: Vec<Statement> = (descriptors.stated_past_the_latest())
                    .filter(|(of, stated)| {
                        let held = &stated.held;
                        of == other && (held.start >= tile.end || tile.start >= held.end)
                    })
                    .map(|(_, stated)| stated.clone())
                    .collect();
                if clear.is_empty() {
                    self.violation = Some(words);
                    return;
                }
                waits.push(Overlapped {
                    range,
                    other: *other,
                    clear,
                    words,
                });
            }
            self.waited += waits.len();
            self.overlaps.extend(waits);
        }
        self.gap = self.first_gap();
    }

    /// Lets go of what waits no longer. A gap is closed where the latest spans hold it, and so do
    /// the stated descriptors that have landed. An overlap is over where the two spans are apart,
    /// and a statement that had them apart has landed.
    // D-NNN
    fn settle(&mut self, descriptors: &Descriptors) {
        if self.waiting.is_empty() && self.overlaps.is_empty() {
            return;
        }
        let mut waiting = std::mem::take(&mut self.waiting);
        let mut overlaps = std::mem::take(&mut self.overlaps);
        let spans = self.spans();
        waiting.retain(|gap| {
            let landed = (gap.stated.iter())
                .filter(|(range, statement)| descriptors.landed(*range, statement));
            let landed = in_order(landed.map(|(_, statement)| &statement.held));
            !uncovered(&gap.start, &gap.end, &spans).is_empty()
                || !uncovered(&gap.start, &gap.end, &landed).is_empty()
        });
        overlaps.retain(|overlap| {
            let live =
                |range| (self.latest.get(&range)).filter(|_| !self.dropped.contains_key(&range));
            let meet = matches!((live(overlap.range), live(overlap.other)), (Some(one), Some(two))
                if one.start < two.end && two.start < one.end);
            let landed = |statement: &Statement| descriptors.landed(overlap.other, statement);
            meet || !overlap.clear.iter().any(landed)
        });
        (self.waiting, self.overlaps) = (waiting, overlaps);
    }

    /// The first part of the keyspace that no latest span of a range not dropped holds.
    fn first_gap(&self) -> Option<(Bytes, Bytes)> {
        self.gaps().into_iter().next()
    }

    /// Every part of the keyspace that no latest span of a range not dropped holds.
    fn gaps(&self) -> Vec<(Bytes, Bytes)> {
        let spans = self.spans();
        (self.keyspace.iter())
            .flat_map(|(from, until)| uncovered(from, until, &spans))
            .collect()
    }

    /// The latest spans of the ranges not dropped, in order.
    fn spans(&self) -> Vec<(&Bytes, &Bytes)> {
        let mut spans: Vec<(&Bytes, &Bytes)> = self
            .latest
            .iter()
            .filter(|(range, _)| !self.dropped.contains_key(range))
            .map(|(_, tile)| (&tile.start, &tile.end))
            .collect();
        spans.sort();
        spans
    }

    /// Check 19's verdict on a whole run: [`Tiling::verdict`], and then the first gap or
    /// overlap that still waits. Never asked of a prefix (D-192).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-NNN
    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let gap = self.waiting.first().map(|gap| &gap.words);
        let overlap = self.overlaps.first().map(|overlap| &overlap.words);
        (gap.or(overlap)).map_or(Ok(()), |words| Err(format!("{words}; {UNTRACED}")))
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

/// The spans of `held`, in order.
// D-NNN
fn in_order<'a>(held: impl Iterator<Item = &'a Held>) -> Vec<(&'a Bytes, &'a Bytes)> {
    let mut spans: Vec<_> = held.map(|held| (&held.start, &held.end)).collect();
    spans.sort();
    spans
}

/// The parts of `from..until` that none of `spans`, in order, holds.
fn uncovered(from: &Bytes, until: &Bytes, spans: &[(&Bytes, &Bytes)]) -> Vec<(Bytes, Bytes)> {
    let mut gaps = Vec::new();
    let mut covered = from;
    for (start, end) in spans {
        if covered >= until || *start >= until {
            break;
        }
        if *start > covered {
            gaps.push((covered.clone(), (*start).clone()));
        }
        covered = (*end).max(covered);
    }
    if covered < until {
        gaps.push((covered.clone(), until.clone()));
    }
    gaps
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

/// One of the range layer's folds' verdicts: SHARD.md §8's checks 7, 9, 10, 14 to 17 and
/// 19 to 24, check 18's two clauses and check 8's four, each with a verdict of its own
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
    // D-128, D-220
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
    /// Check 14, a removal follows its evidence, and no leader gives any to a node it names.
    RemovalProof,
    /// Check 15, a move keeps the replication factor. Only a checker built
    /// [`Checker::for_moves`] asks it ([`Checker::asks`]).
    // D-168
    ReplicationFactor,
    /// Check 21, a removal is durable: no start states the incarnation its node removed.
    // D-216: the incarnation decides.
    RemovalDurability,
    /// Check 23, a range comes back to a node only at or above its removal, and the new replica
    /// goes on in the old one's term with its vote.
    // D-211
    ReturnAfterRemoval,
    /// Check 24: an install puts down what its take held. It is asked at a run's end
    /// ([`Checker::ended`]) and not by [`Checker::verdict`], so it stops no run.
    // D-216
    InstalledState,
}

impl Fold {
    /// Every fold, in the order [`Checker::verdict`] asks them — 7, 9, 10, 16, 17, 18, 20,
    /// check 8's overlap, install and created-twice clauses, checks 22, 14, 15, 21 and 23, then check 19 — and then check
    /// 8's right half's clause and check 24, which it does not ask ([`Fold::VERDICT`]).
    // PROPOSED(D-140): check 19.
    // D-216: check 24.
    pub const ALL: [Self; 19] = [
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
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
        Self::Tiling,
        Self::RightHalf,
        Self::InstalledState,
    ];

    /// The folds [`Checker::verdict`] asks, in its order: check 8's overlap clause and
    /// then its install clause and its created-twice clause last, so that no violation a
    /// fold before them reports moves to them — check 18's reused id, which the
    /// created-twice clause also sees at the second split's creation, stays check 18's
    /// (D-116) — and check 8's right half's clause and check 24 not at all
    /// (D-107, D-128, D-216). Check 22's first-entry clause and the removal checks follow check 8. Check 19 comes last: it is the cluster-wide property the
    /// others leave implicit, so where it trips beside one of them — check 8's overlap
    /// clause at two spans of one node, check 18's split clause at a right half written
    /// short — the verdict names the other, and check 19 is named only where no other
    /// fold sees anything (PROPOSED D-140).
    // D-107
    // D-116: the created-twice clause, last of check 8's.
    // PROPOSED(D-140): check 19 after every other.
    pub const VERDICT: [Self; 17] = [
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
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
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
            Self::ReplicationFactor => 15,
            Self::RemovalDurability => 21,
            Self::ReturnAfterRemoval => 23,
            Self::InstalledState => 24,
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
            Self::ReplicationFactor => "replication factor:",
            Self::RemovalDurability => "removal durability:",
            Self::ReturnAfterRemoval => "return after removal:",
            Self::InstalledState => "installed state:",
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

/// The range layer's folds — checks 7 to 10, 14 to 17 and 19 to 24, and check 18's two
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
    evidence: RemovalEvidence,
    // D-211
    returning: Returning,
    // D-216
    durability: durable::RemovalDurability,
    installed: installed::InstalledStates,
    /// Check 15's fold, where the scenario asks it ([`Checker::for_moves`]).
    // D-168
    factor: Option<factor::ReplicationFactor>,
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

    /// A checker that folds every record and asks check 15 too, for a scenario that moves or
    /// places replicas (Q32). SHARD.md §8 asks the check only where there are at least as
    /// many nodes as the replication factor, and the membership scenario changes a group's
    /// size on purpose.
    // D-168
    #[must_use]
    pub fn for_moves() -> Self {
        Self {
            factor: Some(factor::ReplicationFactor::default()),
            ..Self::new(true)
        }
    }

    /// Whether this checker folds `fold`. The verdict of a fold it does not ask is an `Ok`
    /// that judged nothing, so a test that prints verdicts tells the two apart by this.
    // D-168
    #[must_use]
    pub const fn asks(&self, fold: Fold) -> bool {
        self.active && (!matches!(fold, Fold::ReplicationFactor) || self.factor.is_some())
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
        self.evidence.push(record, &self.descriptors);
        self.returning.push(record);
        self.durability.push(record, &self.descriptors);
        self.installed.push(record);
        if let Some(factor) = &mut self.factor {
            factor.push(record);
        }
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
            Fold::RemovalProof => self.evidence.verdict(),
            Fold::ReplicationFactor => self
                .factor
                .as_ref()
                .and_then(|factor| factor.error.clone())
                .map_or(Ok(()), Err),
            Fold::RemovalDurability => self.durability.verdict(),
            Fold::ReturnAfterRemoval => self.returning.verdict(),
            Fold::InstalledState => self.installed.verdict(),
        }
    }

    /// Every fold's own verdict, in [`Fold::ALL`]'s order.
    // D-106: a verdict per fold.
    // PROPOSED(D-140): and check 19's.
    pub fn verdicts(&self) -> [(Fold, Result<(), String>); 19] {
        Fold::ALL.map(|fold| (fold, self.verdict_of(fold)))
    }

    /// The first violation, in [`Fold::VERDICT`]'s order: 7, 9, 10, 16, 17, 18, 20, then
    /// check 8's overlap clause, its install clause and its created-twice clause, so that
    /// earlier violations keep their order, followed by checks 22, 14, 15, 21 and 23, and check 19 last, for the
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

    /// How often each of checks 9, 10, 18 and 19 waited for a value that a replica had only
    /// stated.
    // D-NNN
    #[must_use]
    pub const fn waited(&self) -> [(Fold, usize); 4] {
        [
            (Fold::ServingWithinSpan, self.serving.waited),
            (Fold::GenerationsRise, self.generations.waited),
            (Fold::SplitLineage, self.lineage.waited),
            (Fold::Tiling, self.tiling.waited),
        ]
    }

    /// The verdict of a whole run: [`Checker::verdict`], then what checks 9 and 10 still have
    /// waiting (D-NNN), check 16's clause for a run's end ([`MetaNeverGoesBack::ended`]), and
    /// what checks 18 and 19 still have waiting (D-NNN). Asked of a run that ended, never of a
    /// prefix (D-192). Then check 24 ([`Fold::InstalledState`]). An install says the same at
    /// the run's end as when it was read back. So a run is not stopped for it, and every
    /// scenario asks it here (D-216).
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-192
    // D-216: check 24.
    pub fn ended(&self) -> Result<(), String> {
        self.verdict()
            .and_then(|()| self.ended_beside_the_readd_window())
    }

    /// [`Checker::ended`] without the re-add window's verdict, for a run that is built to trip
    /// that window. Every fold is asked its end but check 8's right half's clause, which is read
    /// apart (PROPOSED D-141). So a fold that is added is asked here too.
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-NNN
    pub fn ended_beside_the_readd_window(&self) -> Result<(), String> {
        (Fold::VERDICT.into_iter()).try_for_each(|fold| self.verdict_of(fold))?;
        (Fold::ALL.into_iter())
            .filter(|fold| *fold != Fold::RightHalf)
            .try_for_each(|fold| self.ended_of(fold))
    }

    /// `fold`'s own verdict on a whole run: [`Checker::verdict_of`], and then what it asks only
    /// where a run ends. Never asked of a prefix (D-192). Every fold is named here, so one that
    /// is added has to say what it asks at the end.
    ///
    /// # Errors
    ///
    /// The fold's violation, in words naming it.
    // D-NNN
    pub fn ended_of(&self, fold: Fold) -> Result<(), String> {
        match fold {
            Fold::ServingWithinSpan => self.serving.ended(&self.descriptors),
            Fold::GenerationsRise => self.generations.ended(&self.descriptors),
            Fold::MetaNeverGoesBack => self.meta.ended(),
            Fold::SplitLineage => self.lineage.ended(&self.descriptors),
            Fold::Tiling => self.tiling.ended(),
            Fold::DescriptorAgreement
            | Fold::ClientRefreshes
            | Fold::RangeIds
            | Fold::Overlap
            | Fold::RightHalf
            | Fold::InstallSpan
            | Fold::CreatedTwice
            | Fold::PlaceholderGrants
            | Fold::ChangeAfterFirstApply
            | Fold::RemovalProof
            | Fold::ReplicationFactor
            | Fold::RemovalDurability
            | Fold::ReturnAfterRemoval
            | Fold::InstalledState => self.verdict_of(fold),
        }
    }

    /// Every fold's own verdict on a whole run, in [`Fold::ALL`]'s order.
    // D-NNN
    pub fn ends(&self) -> [(Fold, Result<(), String>); 19] {
        Fold::ALL.map(|fold| (fold, self.ended_of(fold)))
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

/// [`folded`] with check 15 asked too: what a run that moves or places replicas is
/// compared with ([`Checker::for_moves`]).
// D-168
#[must_use]
pub fn folded_for_moves(records: &[TraceRecord]) -> Checker {
    let mut checker = Checker::for_moves();
    checker.extend(records);
    checker
}

/// The checks folded over `records`, a whole run, from the first: the whole-trace form
/// of [`Checker::verdict`], and then check 16's clause for a run's end, which only a
/// whole run can answer, and check 24 ([`Checker::ended`], D-192, D-216). Compare a prefix
/// with [`folded`]'s verdicts.
///
/// # Errors
///
/// The first violation, in check order.
pub fn all(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).ended()
}

/// [`all`] with check 15 asked too, for a whole run that moves or places replicas. It
/// answers with a verdict and not with a [`Checker`], so no caller can ask
/// [`Checker::verdict`] in its place and lose the clause for a run's end (D-192).
///
/// # Errors
///
/// The first violation, in check order.
// D-168
pub fn all_for_moves(records: &[TraceRecord]) -> Result<(), String> {
    folded_for_moves(records).ended()
}


//! SHARD.md §8's checks 7 to 12 and 14 to 26 as folds over the trace, in
//! the range layer where Q40 puts checks 7 to 26: descriptor agreement, one owner per key
//! on a node, serving within span, owners' generations rising, meta never going back, a
//! client refreshing on a mismatch, the lineage of range ids and splits, the ranges
//! tiling the keyspace, a placeholder granting nothing, an install putting down what its
//! take held, and a request to a voter having a route. Each is a fold fed one record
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
//! apply, and of its right half at the first by a voter (D-284), which also holds a right half to a block granted to the node that led its
//! parent (D-100), under the run that node took office in, which each start
//! states on its `RangesRestated` (PROPOSED D-137). The split clause reads P's configuration in force at the
//! split's index from a history of the configurations each range committed, which a
//! right half's creation seeds at its floor (D-106). It also judges what new voters, a merge
//! and any other entry leave of a range's descriptor (D-256).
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
//! for the split that makes a range which a node already has (D-224).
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
//! **The bound on a move** (§8, which gives it no number) asks that a move traced `begun` is traced
//! `done` or `abandoned` in time, once a majority of the range's voters and the operator have been
//! up and in contact for that long, and that an operator which begins a move of a range has said how
//! its last one there ended (D-234).
//!
//! **Check 22** requires a membership change to follow a recorded apply in the leader's
//! term, on that replica, at or before the index recorded on the acceptance.
//!
//! **Check 24** compares what an install put down with what a take of the same snapshot held
//! (D-216). It is asked at a run's end. [`judged`] counts how often checks 21 and 24 and
//! check 23's fourth clause had something to judge.
//!
//! **Check 26**, [`FirstCopies`]: from the commit of a split until its right half has committed an
//! entry of its own, no voter of the right half throws the split away unapplied, and a majority of
//! them can make the right half (#406, D-262).
//!
//! **Each fold has a verdict of its own** ([`Fold`], [`Checker::verdict_of`]), so that a
//! run in which two folds are in violation shows both: [`Checker::verdict`], which
//! stops a run, reports the first of them in the order 7, 9, 10, 16, 17, 18, 20, then
//! check 8's overlap, install, created-twice and non-voter's clauses, checks 22, 14, 15, 21 and 23, the bound on a move, check 19,
//! check 12, check 22's clause on a merge, check 26, check 9's clause on the fence of a merge, and check 11. The last six come after every other so that a
//! violation another fold names on the same records stays that fold's (PROPOSED D-140,
//! D-256, D-262); and a catch read through it alone would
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
// D-228: check 8's clause on a node that is no voter at a split.
// D-234: the bound on a move.

mod after_removal;
pub mod balance;
pub mod cap;
pub use after_removal::{AfterRemoval, served_plainly};
mod configurations;
use configurations::{Candidate, Configurations};
mod durable;
mod ended;
mod factor;
mod first_copy;
pub use first_copy::{Fed, FirstCopies, FirstCopy, Short, What, Wrong, found_plainly};
mod installed;
mod judged;
mod moves;
pub use moves::{MOVE_BOUND, move_bound_counting_placeholders};
mod nonvoter;
use nonvoter::NonVoters;
mod placeholder;
pub use placeholder::PlaceholderVotesOnce;
mod readd;
pub use installed::{InstallCounts, Installed, installs_compared};
pub use judged::{Judged, judged};
pub use readd::{DelayedAnswer, ReaddWindow};
mod rounds;
pub use rounds::Rounds;
mod routes;
pub use routes::Routes;
mod removal;
use removal::RemovalEvidence;
mod returning;
use returning::Returning;
mod stalls;
pub use stalls::{LEFT_OUT_BOUND, STALL_BOUND, stall_bound};
mod untraced;
use untraced::Untraced;

use std::ops::Bound::{Excluded, Included, Unbounded};
use std::ops::RangeInclusive;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, Instant, RangeCause, RangeState, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_raft::steps::{Map, Set};
use ananke_raft::store::RAFT_TENANT;
use bytes::Bytes;

use crate::range::RangeId;

pub mod merge;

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
        self.contains(key) && !self.state.is_subsumed()
    }

    /// Whether `other` is the same descriptor, whatever the states of the two are.
    // D-256
    fn is_but_for_its_state(&self, other: &Self) -> bool {
        self.start == other.start
            && self.end == other.end
            && self.generation == other.generation
            && self.voters == other.voters
    }
}

/// The index in the range's own log at which a state other than live began, which the state
/// names. A range enters none twice at one index.
// D-256
fn began(state: &RangeState) -> Option<u64> {
    match state {
        RangeState::Merging { begun, .. } => Some(*begun),
        RangeState::Subsumed { index, .. } => Some(*index),
        _ => None,
    }
}

/// Check 7's map: per range, the descriptor in force from each index it changed at.
#[derive(Clone, Debug, Default)]
pub struct Descriptors {
    by_range: Map<u64, Map<u64, Held>>,
    /// The first value traced for each (range, generation): what a lookup by
    /// generation takes (SHARD.md §8, check 7).
    // D-098
    by_generation: Map<(u64, u64), Held>,
    /// Voters actually stated by a descriptor record, including one first seen on
    /// recovery. A creation alone is not evidence that a later removal committed.
    stated_voters: Map<(u64, u64), Vec<u64>>,
    /// Each replica's applied index as its node last traced it, by (node, range):
    /// a `RaftApply`'s index, a `RaftRecovered`'s `applied`, a creation's floor. A
    /// `RangeDescriptor` at or below it states a value the replica holds at an index
    /// it did not reach by that apply — a restatement or an install — and one above
    /// it is the apply's own change, traced before the apply's `RaftApply` (§8's fixed
    /// order).
    // D-107
    applied: Map<(u64, u64), u64>,
    /// The nodes that closed their restatement (`RangesRestated`) since their last
    /// crash: a statement on any other node is a restatement, which only names it.
    // D-107
    restated: Set<u64>,
    /// Every statement a value is held to, per range: a restatement and an install,
    /// each at its index. Judged when it is traced and again at every later value of
    /// its range that can say something else of it ([`Descriptors::touched`]), so a value
    /// traced after it at or below its index is held to it too.
    // D-107
    statements: Map<u64, Vec<Statement>>,
    /// Where each statement was made: (range, index, place in `statements`).
    // D-248
    stated_at: Set<(u64, u64, usize)>,
    /// The statements that were found ahead of the value under them: (range, their later
    /// generation, place in `statements`).
    // D-248
    ahead: Set<(u64, u64, usize)>,
    /// What each replica last stated of itself, by (node, range): its applied index and its
    /// descriptor. It ends with the replica, and where a creation gives the replica a value.
    // D-224
    own: Map<(u64, u64), Own>,
    /// The indices of which no replica has traced its apply: where a change can lie whose record a
    /// crash cut.
    // D-256
    untraced: Untraced,
    /// The statements that wait for a change of state alone: (range, place in `statements`).
    // D-256
    cut: Set<(u64, usize)>,
    /// The last index at which a replica has shown a range in a state other than live, by the range
    /// and the index at which that state began.
    // D-256
    shown: Map<(u64, u64), u64>,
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
    /// Whether it says the range's state. The record of a replica's creation by an install does
    /// not, and has live in its place.
    // D-256
    names_state: bool,
}

impl Statement {
    /// Whether it says what `value` says, as far as it says anything.
    // D-256
    fn agrees_with(&self, value: &Held) -> bool {
        self.held == *value || (!self.names_state && self.held.is_but_for_its_state(value))
    }
}

/// What a replica last stated of itself: at which applied index, its descriptor, and whether the
/// record says the state.
// D-224, D-256
#[derive(Clone, Debug)]
struct Own {
    index: u64,
    held: Held,
    names_state: bool,
}

/// What a replica stated of itself where check 7's map has not come to it.
// D-256
#[derive(Clone, Debug)]
struct Ahead {
    own: Own,
    /// Whether the map lacks its generation. If not, it lacks a change of the state.
    later: bool,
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

    /// Whether an entry at `index` itself left `range` a value.
    // D-256
    fn changed_at(&self, range: u64, index: u64) -> bool {
        (self.by_range.get(&range)).is_some_and(|values| values.contains_key(&index))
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
    // D-224
    fn stated_ahead(&self, node: Option<u64>, range: u64, index: u64) -> Option<(u64, &Held)> {
        let Own {
            index: at, held, ..
        } = self.own.get(&(node?, range))?;
        (*at <= index && !self.reaches(range, index, held.generation)).then_some((*at, held))
    }

    /// [`Descriptors::stated_ahead`], and also where the map has the generation and not the state.
    /// A begin, a freeze, an abort and an unfreeze change the state alone. A replica that an
    /// install made does not say its state, so it is ahead of the map as long as a change could
    /// lie between the map's value and its first index.
    // D-256
    fn ahead_of_the_map(&self, node: Option<u64>, range: u64, index: u64) -> Option<Ahead> {
        let own = self.own.get(&(node?, range))?;
        (own.index <= index && !self.has_come_to(range, index, own)).then(|| Ahead {
            own: own.clone(),
            later: !self.reaches(range, index, own.held.generation),
        })
    }

    /// Whether the map has at `index` what `own` states, or a later change.
    // D-256
    fn has_come_to(&self, range: u64, index: u64, own: &Own) -> bool {
        let values = self.by_range.get(&range);
        let value = values.and_then(|values| values.range(..=index).next_back());
        value.is_some_and(|(at, value)| {
            if value.generation != own.held.generation {
                value.generation > own.held.generation
            } else if *at > own.index {
                true
            } else if own.names_state {
                value.state == own.held.state
            } else {
                !self.untraced.any_within(range, at + 1, own.index)
            }
        })
    }

    /// Whether the map has at `index` all that `own` states but its state, and check 7 lets that
    /// wait ([`Descriptors::lacks_a_change_of_state`]). A replica that an install made did not say
    /// its state: an entry has to be left in which it can have changed.
    // D-256
    fn lacks_the_state(&self, range: u64, index: u64, own: &Own) -> bool {
        let values = self.by_range.get(&range);
        let value = values.and_then(|values| values.range(..=index).next_back());
        value.is_some_and(|(at, value)| {
            !self.has_come_to(range, index, own)
                && own.held.is_but_for_its_state(value)
                && (!own.names_state
                    || self.lacks_a_change_of_state(range, *at, value, own.index, &own.held))
        })
    }

    /// Whether the map has come to what `ahead` states, at the index that it was stated at.
    // D-256
    fn has_landed(&self, range: u64, ahead: &Ahead) -> bool {
        let own = &ahead.own;
        if ahead.later && !own.names_state {
            return self.reaches(range, own.index, own.held.generation);
        }
        self.has_come_to(range, own.index, own)
    }

    /// Whether the map's value for `range` at `index` is of `generation` or a later one.
    // D-224
    fn reaches(&self, range: u64, index: u64, generation: u64) -> bool {
        self.at(range, index)
            .is_some_and(|value| value.generation >= generation)
    }

    /// Whether an apply has traced what `statement` says of `range`: the map has come to its
    /// generation at its index.
    // D-224
    fn landed(&self, range: u64, statement: &Statement) -> bool {
        self.reaches(range, statement.index, statement.held.generation)
    }

    /// Every statement of a range at a later generation than the range's latest value, or of a
    /// range with no value, with its range.
    // D-224
    fn stated_past_the_latest(&self) -> impl Iterator<Item = (u64, &Statement)> {
        self.statements.iter().flat_map(|(range, statements)| {
            let latest = self
                .by_range
                .get(range)
                .and_then(Map::last_key_value)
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
                let generation = held.generation;
                self.by_generation
                    .entry((range, generation))
                    .or_insert_with(|| held.clone());
                at.insert(index, held);
                let touched = self.touched(range, index, generation);
                self.judge(range, touched);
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
    ///
    /// A statement of the value's own generation waits as well where a change of the state alone
    /// can be missing ([`Descriptors::lacks_a_change_of_state`]). The record of a creation by an
    /// install says no state, so such a statement (`names_state` false) is held to the rest.
    // D-107: check 7's restatement clause.
    // D-256: a change of the state alone.
    fn state(
        &mut self,
        range: u64,
        index: u64,
        held: Held,
        node: Option<u64>,
        what: &'static str,
        names_state: bool,
    ) {
        self.stated += 1;
        if let Some(node) = node {
            let own = Own {
                index,
                held: held.clone(),
                names_state,
            };
            self.own.insert((node, range), own);
        }
        let statements = self.statements.entry(range).or_default();
        let place = statements.len();
        statements.push(Statement {
            index,
            held,
            node,
            what,
            names_state,
        });
        self.stated_at.insert((range, index, place));
        self.judge(range, [place]);
    }

    /// Whether a statement of `held` at `index` can be right though the map has `value`, put at
    /// `from`, under it: only the record of a change of the state is missing. The rest of the two is the same. An index
    /// that no replica has traced the apply of is left for the change, after the value and not
    /// after the statement: for a begin or a freeze the one that the state names. Where a replica
    /// has shown the value's state, the change lies above the last index that shows it.
    ///
    /// Where the value and the statement are in two attempts, two changes are missing, and each
    /// needs an index: a node can crash twice before any other traces the first.
    // D-256
    fn lacks_a_change_of_state(
        &self,
        range: u64,
        from: u64,
        value: &Held,
        index: u64,
        held: &Held,
    ) -> bool {
        let left = |from, to| self.untraced.any_within(range, from, to);
        let was = began(&value.state);
        let later = was.and_then(|began| self.shown.get(&(range, began)));
        let from = later.map_or(from, |last| from.max(*last));
        let place = match began(&held.state) {
            None => left(from + 1, index),
            Some(began) => {
                from < began
                    && began <= index
                    && left(began, began)
                    && (was.is_none() || left(from + 1, began - 1))
            }
        };
        held.is_but_for_its_state(value) && place
    }

    /// Judges again the statements of `range` that wait for a change of state: another index has
    /// been traced, or another replica has shown a state.
    // D-256
    fn judge_the_cut(&mut self, range: u64) {
        let waiting = self.cut.range((range, 0)..=(range, usize::MAX));
        let places: Vec<usize> = waiting.map(|(_, place)| *place).collect();
        if !places.is_empty() {
            self.judge(range, places);
        }
    }

    /// Notes that a replica has shown `range` in `state` at `index`.
    // D-256
    fn show(&mut self, range: u64, index: u64, state: &RangeState) {
        if let Some(began) = began(state) {
            let last = self.shown.entry((range, began)).or_insert(index);
            *last = index.max(*last);
            self.judge_the_cut(range);
        }
    }

    /// The statements of `range` of which the value just put at `index`, of `generation`, can say
    /// something new, by their places: those that it is now the value under, and those that were
    /// ahead of the value under them and wait for its generation. Any other has the value under
    /// it that it had when it was last judged, and does not wait for this one.
    // D-248
    fn touched(&self, range: u64, index: u64, generation: u64) -> Set<usize> {
        let later = (Excluded(index), Unbounded);
        let next = (self.by_range.get(&range)).and_then(|values| values.range(later).next());
        let to = match next {
            Some((next, _)) => Excluded((range, *next, 0)),
            None => Included((range, u64::MAX, usize::MAX)),
        };
        let under = self.stated_at.range((Included((range, index, 0)), to));
        let ahead = (range, generation, 0)..=(range, generation, usize::MAX);
        let ahead = self.ahead.range(ahead);
        under.chain(ahead).map(|(.., place)| *place).collect()
    }

    /// Judges the statements of `range` at `places`, in the order in which they were traced,
    /// against the map as it stands.
    // D-107
    fn judge(&mut self, range: u64, places: impl IntoIterator<Item = usize>) {
        if self.violation.is_some() {
            return;
        }
        let (Some(statements), Some(values)) =
            (self.statements.get(&range), self.by_range.get(&range))
        else {
            return;
        };
        let mut violation = None;
        for place in places {
            let statement = &statements[place];
            let Some((from, agreed)) = values.range(..=statement.index).next_back() else {
                continue;
            };
            if statement.agrees_with(agreed) {
                self.cut.remove(&(range, place));
                continue;
            }
            let (index, held, node, what) = (
                statement.index,
                &statement.held,
                statement.node,
                statement.what,
            );
            if held.generation > agreed.generation {
                self.ahead.insert((range, held.generation, place));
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
            // D-256
            if self.lacks_a_change_of_state(range, *from, agreed, index, held) {
                self.cut.insert((range, place));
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
                    // An install: a statement at its floor, whose record has no state.
                    // D-256
                    _ => self.state(*range, *floor_index, held, node, "installed", false),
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
                    state: state.clone(),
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
                    self.show(*range, *applied, state);
                    self.state(*range, *applied, held, node, what, true);
                } else {
                    self.show(*range, *index, state);
                    self.put(*range, *index, held, node, "changed");
                }
            }
            TraceEvent::RaftApply { range, index, .. } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *index);
                }
                // D-256: no change is missing at an index that a replica has traced.
                if self.untraced.applied(*range, *index) {
                    self.judge_the_cut(*range);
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
            // D-224: what a replica stated of itself ends with it.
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
    applied: Set<u64>,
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
    stated: Map<u64, Vec<Stated>>,
    /// The ranges the node held at its close.
    held: Set<u64>,
    /// The ranges it owed and did not hold.
    lost: Set<u64>,
    /// The ranges it had removed and not held since.
    removed: Set<u64>,
    /// The ranges it was known to have left by then, each at the highest generation.
    // D-211
    left: Map<u64, u64>,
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
    /// its first: nothing is asked for there. Both are read off `owners`, and only where the
    /// answer hangs on them: every start is asked of every split.
    // D-218
    // PROPOSED(D-141): what an install excuses.
    // D-214: a part of the right half.
    // D-211: a right half that the node had left.
    // D-248: the parts, read last.
    fn ask(
        &self,
        owners: &OneOwnerPerKey,
        parent: u64,
        index: u64,
        right: u64,
        voters: &[u64],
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
        let makes = || {
            let mut parts = owners.parts_of(right).into_iter();
            let birth = owners.births.get(&right).copied();
            !parts.any(|part| self.held.contains(&part))
                && !left_later(self.left.get(&right).copied(), birth)
        };
        if !held && ((past == Some(None) && makes()) || self.lost.contains(&right)) {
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
/// one whose restatement closed without R is a violation then. A node that is not a voter
/// there makes no R: that clause is [`Fold::NonVoterSplit`]'s, for it needs the history of
/// configurations that check 18 reads.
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
/// **A merge ends R as well, and its batch leaves the node no R** (SHARD.md §6): the replica of L,
/// the range to R's left, owns R's keys from there. The batch's `RangeRemoved` lets R go like any
/// other. Where a crash cut that record, the start states no R, and L over R's keys. That is right
/// if, and only if, every key that the node's R had is in a span that the node states, at a
/// generation above R's and above the one that the span's own range had when it was narrower. Behind
/// an install that the crash cut too, R's first key is enough: that install replaces an R that the
/// merge left behind, also by a range that ends before R did (D-208). A start with neither has lost
/// R, unless it names R among the ranges that its node has left.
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
// D-256: or until a merge ends it, also where a crash cut that from the trace.
#[derive(Clone, Debug, Default)]
pub struct OneOwnerPerKey {
    /// Per node, the span of every initialised replica it holds. No two of one node overlap
    /// while the overlap clause has found nothing.
    spans: Map<u64, Spans>,
    /// Per (node, range) in [`OneOwnerPerKey::spans`], what first put it there since the
    /// node's last crash, which the created-twice clause's words name.
    // D-116
    held_since: Map<(u64, u64), Since>,
    /// The nodes that closed their restatement since their last crash.
    restated: Set<u64>,
    /// The server each node is, from the `RaftRecovered` its restatement traces.
    servers: Map<u64, u64>,
    /// Every split that took effect, by (parent, index): the right half and the
    /// voters of the parent's configuration there, from the first replica to trace
    /// it — its descriptor of the parent at the split, or R's first creation.
    splits: Map<(u64, u64), (u64, Vec<u64>)>,
    /// Per node, the split its last `RangeSplit` named — (parent, index, right) —
    /// until the node's descriptor of the parent at that index, which follows it in
    /// §8's fixed order, says who its voters were.
    splitting: Map<u64, (u64, u64, u64)>,
    /// The replicas each node has, which its next restatement owes: (node, range). A node has
    /// one from its creation, from a statement of it, or from a traced apply of the split
    /// that makes it, through its crashes, until it removes it or its store is refused. The
    /// right half's clause asks only for right halves, and only of their splits' voters: an
    /// apply on any other node makes none.
    // D-218
    owed: Set<(u64, u64)>,
    /// The replicas that a node owes and holds none of: (node, range), what is in `owed` and not
    /// among `spans`.
    // D-248
    absent: Set<(u64, u64)>,
    /// Which splits make a range: (right half, parent, index) for each of `splits`.
    // D-248
    makers: Set<(u64, u64, u64)>,
    /// The replicas a node removed and has not held since: (node, range).
    // D-218
    released: Set<(u64, u64)>,
    /// What the trace says of how far each replica has come, per (range, node): a split asks
    /// for every replica of its parent.
    // D-218
    accounts: Map<(u64, u64), Account>,
    /// Per node, what it stated of each range since it last closed a start, in order: in its
    /// open start, and before that in those a crash cut.
    // D-218
    stating: Map<u64, Map<u64, Vec<Stated>>>,
    /// Every restatement closed so far, in order.
    // D-218
    closed: Vec<Restatement>,
    /// How far each of them stated each range at most: (range, that index, place in `closed`).
    // D-248
    stated_to: Set<(u64, u64, usize)>,
    /// The ranges that each of them owed and did not hold: (range, place in `closed`).
    // D-248
    lost_in: Set<(u64, usize)>,
    /// The highest generation at which each node is known to have left each range, by (node,
    /// range): what its collections say that it keeps, and what its starts find.
    // D-211
    left: Map<(u64, u64), u64>,
    /// What each replica stated last, by (node, range), kept through its node's crashes.
    // D-211
    // D-256: its span too.
    last: Map<(u64, u64), LastStated>,
    /// The generation each right half was created at.
    // D-211
    births: Map<u64, u64>,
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
    switching: Map<(u64, u64), Instant>,
    /// Per (node, range), the range's last install on the node since the node's last start, for
    /// the install clause.
    // D-220
    last_install: Map<(u64, u64), LastInstall>,
    /// Per (node, range), a switch a crash cut before its read-back: its index is the
    /// applied index the node's next restatement states the range at.
    // PROPOSED(D-141)
    switched_unread: Map<(u64, u64), Instant>,
    /// Installs read off a restatement — (node, range, the switch's instant) — whose
    /// installed voters are opened when the restatement closes, the node's spans then
    /// complete.
    // PROPOSED(D-141)
    restated_installs: Vec<(u64, u64, Instant)>,
    /// Every installed voter, in the order its wait opened.
    // PROPOSED(D-141)
    installed_voters: Vec<InstalledVoter>,
    /// The waits that are open: (node, right half, place in `installed_voters`).
    // D-248
    open_waits: Set<(u64, u64, usize)>,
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

/// The descriptor that a replica stated last, as far as what a merge leaves is judged by it.
// D-256
#[derive(Clone, Debug)]
struct LastStated {
    start: Bytes,
    end: Bytes,
    generation: u64,
    /// Whether its span has grown and its generation has not risen with it. No merge leaves that,
    /// so the replica is not taken for the one that a merge gave its keys.
    unrisen: bool,
}

/// The span of each range of a set, and beside it the spans in the order of their starts: what
/// overlaps a span is then found next to it, without a walk over all of them.
// D-248
#[derive(Clone, Debug, Default)]
struct Spans {
    /// Each range's span: its first key, and the key it ends before.
    of: Map<u64, (Bytes, Bytes)>,
    /// The spans that hold a key, by (start, range): where each ends.
    live: Map<(Bytes, u64), Bytes>,
    /// The ranges whose span holds no key.
    empty: Set<u64>,
}

impl Spans {
    /// `range` has the span `now` from here, or none. Gives back the one that it had.
    fn set(&mut self, range: u64, now: Option<(Bytes, Bytes)>) -> Option<(Bytes, Bytes)> {
        let was = match &now {
            Some(span) => self.of.insert(range, span.clone()),
            None => self.of.remove(&range),
        };
        if let Some((start, _)) = &was {
            self.empty.remove(&range);
            self.live.remove(&(start.clone(), range));
        }
        match now {
            Some((start, end)) if start < end => {
                self.live.insert((start, range), end);
            }
            Some(_) => {
                self.empty.insert(range);
            }
            None => {}
        }
        was
    }

    /// The ranges whose span may overlap `start..end`, in order: every one that does is among
    /// them. While the others are `apart`, no two of them overlapping, the ones that it meets
    /// stand side by side, and the walk from its end back stops at the first that ends before
    /// it. Otherwise it is every range.
    fn may_overlap(&self, start: &Bytes, end: &Bytes, apart: bool) -> Set<u64> {
        if !apart {
            return self.of.keys().copied().collect();
        }
        let met = (self.live.range(..(end.clone(), 0)).rev())
            .take_while(|(_, until)| *until > start)
            .map(|((_, range), _)| *range);
        met.chain(self.empty.iter().copied()).collect()
    }

    /// The range whose span holds `key`, and where that span ends. No two of the spans overlap.
    // D-256
    fn holding(&self, key: &Bytes) -> Option<(u64, &Bytes)> {
        let before = self.live.range(..=(key.clone(), u64::MAX)).next_back();
        let ((_, range), end) = before?;
        (key < end).then_some((*range, end))
    }

    /// The first range, in order, of those that `asked` names whose span overlaps `start..end`,
    /// and that span. `apart` is as for `may_overlap`.
    fn overlapped(
        &self,
        (start, end): (&Bytes, &Bytes),
        apart: bool,
        asked: impl Fn(u64) -> bool,
    ) -> Option<(u64, &Bytes, &Bytes)> {
        let ranges = self.may_overlap(start, end, apart).into_iter();
        ranges.filter(|range| asked(*range)).find_map(|range| {
            let (from, to) = self.of.get(&range)?;
            (from < end && start < to).then_some((range, from, to))
        })
    }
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

    /// Whether `node` holds a replica of `range`, as its trace has said since its last start.
    fn holds(&self, node: u64, range: u64) -> bool {
        let held = self.spans.get(&node);
        held.is_some_and(|held| held.of.contains_key(&range))
    }

    /// `node` has a replica of `range` from here, and owes it at every restatement until it
    /// removes it or its store is refused.
    // D-218
    fn owe(&mut self, node: u64, range: u64) {
        self.owed.insert((node, range));
        self.released.remove(&(node, range));
        // D-248
        if self.holds(node, range) {
            self.absent.remove(&(node, range));
        } else {
            self.absent.insert((node, range));
        }
    }

    /// The ranges that `range` has split into, however often, by the splits known.
    // D-214
    fn parts_of(&self, range: u64) -> Set<u64> {
        let mut parts = Set::new();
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
        let mut parts = self.parts_of(right).into_iter();
        (
            self.holds(node, right),
            parts.any(|part| self.holds(node, part)),
        )
    }

    /// Records that `node`'s replica of `parent` applied the split at `index`, at `at`, which
    /// makes `right` on a voter. Where the node holds a part of `right` and not `right`, it makes
    /// none (D-214): the node is an installed voter from there. Where nothing of the node stands
    /// in its span, and the node has left `right` at a later generation than its first, it makes
    /// none either, and owes none (D-211).
    fn applied_split(&mut self, node: u64, parent: u64, index: u64, right: u64, at: Instant) {
        let holds = self.holds_of(node, right);
        let account = self.accounts.entry((parent, node)).or_default();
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
        // D-248
        let ranges: Set<u64> = ranges.iter().copied().collect();
        for &(range, at) in departed {
            self.leave(node, range, at);
            let stated = self.last.get(&(node, range)).map(|last| last.generation);
            if !ranges.contains(&range) && stated.is_none_or(|stated| stated <= at) {
                self.let_go(node, range);
            }
        }
    }

    /// `node` owes `range` no more, and what the trace said of its replica goes with it.
    // D-218
    fn let_go(&mut self, node: u64, range: u64) {
        self.owed.remove(&(node, range));
        self.absent.remove(&(node, range));
        self.released.insert((node, range));
        self.accounts.remove(&(range, node));
        self.switching.remove(&(node, range));
        // D-220
        self.last_install.remove(&(node, range));
        self.last.remove(&(node, range));
    }

    /// `node` states `range` over `start..end` at `generation`.
    // D-256
    fn states(&mut self, node: u64, range: u64, (start, end): (&Bytes, &Bytes), generation: u64) {
        let unrisen = self.last.get(&(node, range)).is_some_and(|last| {
            if *start < last.start || last.end < *end {
                generation <= last.generation
            } else {
                last.unrisen && generation == last.generation
            }
        });
        let (start, end) = (start.clone(), end.clone());
        let now = LastStated {
            start,
            end,
            generation,
            unrisen,
        };
        self.last.insert((node, range), now);
    }

    /// Whether a merge took `node`'s replica of `range`, as the start of the node says that is
    /// about to close without it: what the node holds now lies over the keys that the replica had,
    /// from the first to the last, at generations above the replica's and above what each had
    /// itself. A crash cut the `RangeRemoved` from the trace, and the batch that made the removal
    /// gave those keys to the range on the left. That range can have split since.
    ///
    /// An install replaces a replica by any range that holds its first key, at a generation above
    /// the replica's: the range has ended by then, and what the install brings may end before the
    /// replica did (D-208, point 6). So behind an install whose records the crash cut, the range
    /// that holds the first key is enough.
    // D-256
    fn taken_in(&self, node: u64, range: u64) -> bool {
        let Some(gone) = self.last.get(&(node, range)) else {
            return false;
        };
        let Some(held) = self.spans.get(&node) else {
            return false;
        };
        let mut from = &gone.start;
        while *from < gone.end {
            let Some((over, until)) = held.holding(from) else {
                return false;
            };
            let taker = &self.last[&(node, over)];
            if taker.unrisen || taker.generation <= gone.generation {
                return false;
            }
            let mut installs = self.restated_installs.iter();
            if installs.any(|(of, installed, _)| (*of, *installed) == (node, over)) {
                return true;
            }
            from = until;
        }
        gone.start < gone.end
    }

    /// The node's start closes without some of the replicas that it owes. Those that a merge took
    /// (`taken_in`) it owes no more.
    // D-256
    fn starts_merged(&mut self, node: u64) {
        let absent = self.absent.range((node, 0)..=(node, u64::MAX));
        let taken: Vec<u64> = absent
            .map(|(_, range)| *range)
            .filter(|range| self.taken_in(node, *range))
            .collect();
        for range in taken {
            self.let_go(node, range);
        }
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
        self.makers.insert((right, parent, index));
        // D-248: any other says nothing of this split. It had not stated the parent past it, and
        // had not lost the right half.
        let past = (parent, index, 0)..=(parent, u64::MAX, usize::MAX);
        let past = self.stated_to.range(past).map(|(.., place)| *place);
        let lost = self.lost_in.range((right, 0)..=(right, usize::MAX));
        let places: Set<usize> = past.chain(lost.map(|(_, place)| *place)).collect();
        let answers = (places.iter())
            .map(|place| self.closed[*place].ask(self, parent, index, right, voters))
            .collect();
        self.answered(answers);
        // PROPOSED(D-141): a node whose P an install put at or past the split is an
        // installed voter from that install. Only this split is asked. Every other one was
        // asked when it became known, or when the install was read. A node that is down states
        // no span, so asked again it would seem to lack the right halves it has.
        let nodes: Vec<u64> = self
            .accounts
            .range((parent, 0)..=(parent, u64::MAX))
            .map(|((_, node), _)| *node)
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
        let of = |replicas: &Set<(u64, u64)>| -> Set<u64> {
            replicas
                .range((node, 0)..=(node, u64::MAX))
                .map(|(_, range)| *range)
                .collect()
        };
        let held: Set<u64> = self
            .spans
            .get(&node)
            .map(|held| held.of.keys().copied().collect())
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
            .retain(|(range, of), _| *of != node || closed.held.contains(range));
        for range in &closed.held {
            let account = self.accounts.entry((*range, node)).or_default();
            for statement in closed.stated.get(range).into_iter().flatten() {
                account.reach(statement.at, None);
            }
        }
        let answers = self
            .splits
            .iter()
            .map(|((parent, index), (right, voters))| {
                closed.ask(self, *parent, *index, *right, voters)
            })
            .collect();
        self.answered(answers);
        // D-248
        let place = self.closed.len();
        for (range, statements) in &closed.stated {
            let furthest = statements.iter().map(|statement| statement.at).max();
            self.stated_to
                .extend(furthest.map(|at| (*range, at, place)));
        }
        let lost = closed.lost.iter().map(|range| (*range, place));
        self.lost_in.extend(lost);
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
        let Some(account) = self.accounts.get(&(range, node)) else {
            return;
        };
        let splits = (range, *splits.start())..=(range, *splits.end());
        let mut opened = Vec::new();
        for ((_, index), (right, voters)) in self.splits.range(splits) {
            if let Some(Passed::Installed(at, since)) = account.passed(*index)
                && voters.contains(&server)
                && !self.holds(node, *right)
                && !self.released.contains(&(node, *right))
                && self.waits_of(node, *right..=*right).next().is_none()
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
        for wait in opened {
            let place = self.installed_voters.len();
            self.open_waits.insert((wait.node, wait.right, place));
            self.installed_voters.push(wait);
        }
    }

    /// The waits of `node` that are open, for a right half among `rights`.
    // D-248
    fn waits_of(
        &self,
        node: u64,
        rights: RangeInclusive<u64>,
    ) -> impl Iterator<Item = &(u64, u64, usize)> {
        let (first, last) = (*rights.start(), *rights.end());
        self.open_waits
            .range((node, first, 0)..=(node, last, usize::MAX))
    }

    /// Ends `node`'s open waits for `right`, or for every right half where `right` is
    /// `None`, at `at` (PROPOSED D-141).
    // PROPOSED(D-141)
    fn end_installed_voters(&mut self, node: u64, right: Option<u64>, at: Instant, how: WaitEnded) {
        let rights = right.map_or(0..=u64::MAX, |right| right..=right);
        let open: Vec<_> = self.waits_of(node, rights).copied().collect();
        for wait in open {
            self.open_waits.remove(&wait);
            self.installed_voters[wait.2].ended = Some((at, how));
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
        let held = self.spans.entry(node).or_default();
        held.set(range, Some((start.clone(), end.clone())));
        self.owe(node, range);
        if self.overlap.is_some() {
            return;
        }
        // D-248: no two of the node's other spans overlap, or the clause would have said so.
        let held = &self.spans[&node];
        if let Some((other, from, to)) = held.overlapped((start, end), true, |other| other != range)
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
        let installed: Set<u64> = spans
            .iter()
            .filter_map(|(start, _)| raft_group_of(start))
            .collect();
        // D-248
        let apart = self.overlap.is_none();
        self.install = spans
            .iter()
            .filter(|(start, _)| raft_group_of(start).is_none())
            .find_map(|(start, end)| {
                held.overlapped((start, end), apart, |other| !installed.contains(&other))
                    .map(|(other, from, to)| {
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
        // D-248: of each range that the node owes and has none of, the splits that make it.
        let absent = self.absent.range((node, 0)..=(node, u64::MAX));
        let (parent, index, right) = absent
            .flat_map(|&(_, right)| {
                self.makers
                    .range((right, 0, 0)..=(right, u64::MAX, u64::MAX))
            })
            .map(|&(right, parent, index)| (parent, index, right))
            .filter(|(parent, index, _)| self.splits[&(*parent, *index)].1.contains(&server))
            .min()?;
        let passed = Some(Passed::Applied);
        Some(Self::missing(node, parent, index, right, passed, at))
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
                self.states(node, *range, (start, end), *generation);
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
                self.states(node, *range, (start, end), *generation);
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
                        let account = self.accounts.entry((*range, node)).or_default();
                        account.reach(*applied, Some(since));
                        self.restated_installs.push((node, *range, since));
                        self.crash_cut_installs += 1;
                    }
                    let before = self.accounts.get(&(*range, node)).cloned();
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
                let account = self.accounts.entry((*range, node)).or_default();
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
                    held.set(*range, None);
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
                // D-248: it holds nothing of what it owes until it states it again.
                let owed = self.owed.range((node, 0)..=(node, u64::MAX));
                self.absent.extend(owed);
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
                self.absent.retain(|(of, _)| *of != node);
                self.accounts.retain(|(_, of), _| *of != node);
                self.last.retain(|(of, _), _| *of != node);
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
                self.starts_merged(node);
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
                    .waits_of(node, 0..=u64::MAX)
                    .map(|(_, right, _)| *right)
                    .filter(|right| self.holds(node, *right))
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

/// How check 12's words begin.
// D-256
const FREEZE_ENDS: &str = "freeze ends:";

/// How a violation of check 12's clause on a coordinator's proposals begins.
// D-261
const ATTEMPT_ENDS: &str = "attempt ends:";

/// How a violation of check 9's clause on the fence of a merge begins.
// D-267
const FENCE_OF_A_MERGE: &str = "fence of a merge:";
/// How a violation of check 11 begins.
// D-267
const MERGE_APPLIES: &str = "preconditions of a merge:";
const JOINS_BEHIND_THE_MERGE: &str = "a new voter of a range that has merged:";

/// How the folds that wait for a change end their words at a run's end.
// D-224
const UNTRACED: &str = "judged where the run ends, for no apply had traced the change that it \
                        waited for";

/// Check 9, serving within span, over check 7's map.
///
/// A replica whose node crashed between a durable apply and its trace goes by a descriptor
/// that the map does not have yet. What it serves by its own statement of that descriptor has
/// to agree with the statement, and waits. It is judged against the map once the map has a
/// value of the statement's generation there, and again at each later value of the range. If none
/// lands, it is a violation at the run's end where it was one at once
/// ([`ServingWithinSpan::ended`]). So a statement of a generation defers a verdict and never gives
/// one, as in check 16 (D-192). A run may end while the map lacks a change of the state alone. The
/// key's use then stands by the statement, which has been asked already (D-256).
// D-224: what a replica serves by a descriptor that only it has stated.
#[derive(Clone, Debug, Default)]
pub struct ServingWithinSpan {
    /// What waits or has waited, in trace order, each with what its replica had stated. While it waits, it has the violation that it was by the map when it
    /// began to.
    // D-224
    waiting: Vec<(Ahead, Served, Option<String>)>,
    /// How many have waited.
    // D-224
    waited: usize,
    violation: Option<String>,
}

/// One apply or read of a key, as check 9 judges it.
// D-224
#[derive(Clone, Debug)]
struct Served {
    server: u64,
    range: u64,
    key: Bytes,
    how: How,
}

/// Whether a key was applied, with the effect, or read, and at which index.
// D-224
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
            // D-256: a frozen range refuses a key of its span as frozen.
            (How::Applied(index, ApplyEffect::OutOfSpan), Some(held))
                if held.contains(&encoded) =>
            {
                let has = if held.serves(&encoded) {
                    "serves"
                } else {
                    "has in its span"
                };
                Some(format!(
                    "serving within span: server {server} refused index {index} of \
                     range {range} for key {key:?} as out of span, which its \
                     descriptor in force there ({held:?}) {has}"
                ))
            }
            // D-256
            (How::Applied(index, ApplyEffect::Frozen), Some(held)) if !held.state.is_subsumed() => {
                Some(format!(
                    "serving within span: server {server} refused index {index} of \
                     range {range} for key {key:?} as frozen, where its descriptor in \
                     force there ({held:?}) is not (SHARD.md §6)"
                ))
            }
            // D-267: the fence of a merge refuses a key that the range serves. A key that it does
            // not serve is refused as out of span or as frozen.
            (How::Applied(index, ApplyEffect::Fenced), Some(held)) if !held.serves(&encoded) => {
                Some(format!(
                    "serving within span: server {server} refused index {index} of \
                     range {range} for key {key:?} as from before a merge, which its \
                     descriptor in force there ({held:?}) does not serve (SHARD.md §3)"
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

    /// What is wrong with it by what its replica stated. The record of a creation by an install
    /// does not say whether the range was frozen, so it says nothing against a refusal for that.
    // D-256
    fn fault_by(&self, own: &Own) -> Option<String> {
        let as_frozen = matches!(self.how, How::Applied(_, ApplyEffect::Frozen));
        if as_frozen && !own.names_state {
            return None;
        }
        self.fault(Some(&own.held))
    }

    /// Whether the map lacks nothing but a change of the state of what its replica stated. The map
    /// is read where the key was used: a change traced above the statement is in force there.
    // D-256
    fn lacks_the_state(&self, ahead: &Ahead, descriptors: &Descriptors) -> bool {
        descriptors.lacks_the_state(self.range, self.after(), &ahead.own)
    }

    /// Whether it would be right in another state of `held`, where `held` makes it wrong.
    // D-256
    fn is_right_in_another_state(&self, held: Option<&Held>) -> bool {
        held.is_some_and(|held| match self.how {
            How::Applied(_, ApplyEffect::Frozen) => true,
            How::Applied(_, ApplyEffect::OutOfSpan) => false,
            _ => held.contains(&user_key(&self.key)),
        })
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
            // D-224
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                self.landed(*range, descriptors);
                return;
            }
            _ => return,
        };
        let node = record.node.map(|node| u64::from(node.get()));
        let held = served.held(descriptors);
        let by_map = served.fault(held);
        // D-256: a replica that an install made does not say its state. It has a deed wait only
        // where the state alone is wrong with it.
        let states = |ahead: &Ahead| ahead.later || ahead.own.names_state;
        let ahead =
            (descriptors.ahead_of_the_map(node, served.range, served.after())).filter(|ahead| {
                states(ahead) || by_map.is_some() && served.is_right_in_another_state(held)
            });
        // D-224: by its own statement first, and then by the map once that has caught up.
        if let Some(ahead) = ahead {
            self.violation = served.fault_by(&ahead.own);
            let at_once = by_map.filter(|_| states(&ahead));
            self.waiting.push((ahead, served, at_once));
            self.waited += 1;
        } else {
            self.violation = by_map;
        }
    }

    /// Judges what waited for `range`, wherever the map has caught up with the statement. It is
    /// judged again at each later value: a change between the statement and the key's use can be
    /// traced after the statement has landed.
    // D-224
    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        for (ahead, served, at_once) in &mut self.waiting {
            if served.range != range || !descriptors.has_landed(range, ahead) {
                continue;
            }
            *at_once = None;
            let fault = served.fault(served.held(descriptors));
            self.violation = self.violation.take().or(fault);
        }
    }

    /// Check 9's verdict on a whole run: [`ServingWithinSpan::verdict`], and then what still
    /// waits. It is a violation where the map made it one when it began to wait, and where the
    /// map as it stands does. A statement of a generation that nothing confirmed excuses nothing,
    /// whatever else landed since. Never asked of a prefix (D-192).
    ///
    /// What waits only for a cut change of the state stands by what its replica had stated: it was
    /// a violation at once where the two disagreed. A correct run can end so, where every replica
    /// that applied the change was cut ([`Checker::cut_states`]).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-224, D-256
    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .filter(|(ahead, served, _)| !served.lacks_the_state(ahead, descriptors))
            .find_map(|(_, served, at_once)| {
                (at_once.clone()).or_else(|| served.fault(served.held(descriptors)))
            })
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
    }

    /// How many uses of a key wait for nothing but a change of the state that no replica has traced.
    // D-256
    fn above_a_cut_state(&self, descriptors: &Descriptors) -> usize {
        (self.waiting.iter())
            .filter(|(ahead, served, _)| served.lacks_the_state(ahead, descriptors))
            .count()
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
// D-224: the generation that only the replica has stated, and the order of one range's writes.
#[derive(Clone, Debug, Default)]
pub struct GenerationsRise {
    /// Each (range, index) whose first applied write has been folded.
    seen: Map<(u64, u64), ()>,
    /// Per key, the write that came last.
    last: Map<Bytes, Written>,
    /// The writes that wait or have waited, for the map did not show them to be right, in trace
    /// order.
    // D-224
    waiting: Vec<Unshown>,
    /// How many have waited.
    // D-224
    waited: usize,
    violation: Option<String>,
}

/// A write of a key, as check 10 holds the next one to it.
// D-224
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
// D-224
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
            // D-224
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
        // D-224: the generation that only this replica has stated.
        let stated = descriptors
            .stated_ahead(node, range, index.saturating_sub(1))
            .map(|(at, held)| (at, held.generation));
        // An earlier write of the range that wrote the key last, first traced after it.
        // D-224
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
        // D-224: by the map alone, and so by the generations that the map gave to both.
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
    // D-224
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
    // D-224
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
    granted: Map<u64, (u64, u64, u64, u64)>,
    /// Every non-empty block granted by the first apply of its index: its first id to
    /// its last, the node it went to and the run its refill carried, for each block that
    /// starts there. The blocks are disjoint while the clause holds, one to a first id; a
    /// block granted over another's ids is kept beside it, since it was granted all the
    /// same.
    // PROPOSED(D-137): each block kept with its run.
    blocks: Map<u64, Vec<(u64, u64, u64)>>,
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
    pub fn blocks(&self) -> &Map<u64, Vec<(u64, u64, u64)>> {
        &self.blocks
    }

    /// The holders of `id`: each block holding it as the node it was granted to and the
    /// run nonce its refill carried, in the order of the blocks' first ids — one at most
    /// while the blocks are disjoint, none if no block holds it.
    // D-106: the grants folded after the clause's violation.
    // PROPOSED(D-137): a holder is a node's run, not the node.
    // D-248: while the blocks are disjoint, one that holds `id` is the last that starts there or
    // before.
    #[must_use]
    pub fn holders_of(&self, id: u64) -> Vec<(u64, u64)> {
        let last = self.blocks.range(..=id).next_back();
        let from = match (&self.violation, last) {
            (None, Some((first, _))) => *first,
            _ => 0,
        };
        self.blocks
            .range(from..=id)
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

/// Check 18's split clause (SHARD.md §8; §5), at the first apply of each split: with
/// P's descriptor before `s` `[x, y)` at g, P's value at `s` is `[x, k)` at g + 1 with
/// P's voters; at the first apply by a voter of P's plain configuration in force at `s`, R's
/// `RangeCreated { cause: split }` is `[k, y)` at g + 1 with the voters
/// of that configuration, floor index `s` and floor term 1 (Q20);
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
/// **The configuration in force at `s`** is the latest at or below `s` that the range
/// committed (`Configurations`).
///
/// **Only a voter makes the right half** (§5, Q23). A node without a vote, which a move has just
/// brought in as a learner, applies the split and makes nothing, and it can be the first to apply
/// it. So the right half is asked after when the first voter has applied the split, and it has to
/// be traced by then. Where a run ends before that, nobody can say what the right half is: the
/// split is counted ([`Checker::splits_without_a_voter`]) and its right half is not judged.
///
/// **A change on top of one that no replica has traced waits.** A leader whose node crashed
/// between a durable apply and its trace splits or moves the range again from what it
/// restated. The map then lacks the descriptor that the second change starts from, or the
/// history lacks the apply of a configuration below it. The second change is judged once a
/// replica has traced the first. If none does, it is a violation at the run's end where it was
/// one at once ([`SplitLineage::ended`]).
///
/// **A merge** of R into L (§6), at its first apply, leaves L live from its own start to R's end
/// at the freeze, with L's voters, one generation above the higher of the two. L was in the attempt
/// that the merge names. **Any other entry** that leaves its range a new value moves the state
/// alone: from live to merging or frozen by that entry, or back to live. **A split** takes a live
/// range alone: only the merge's own entries take effect in the other two states.
///
/// These wait as well, and all of them wait for a change of the state too, which keeps the
/// generation. An installed replica has stated no state, so it can lack one that nobody has
/// traced. A split or new voters wait for that only where the map's value is not live, for only a
/// live range takes them (`Change::of`). Above a live value a split is judged at once and its state
/// is asked again, once every entry that the installed replica had not told of has been traced. A
/// merge waits until the map has R at the generation that its record names.
// D-100
// D-106: check 18's configuration history keyed on the configuration in force.
// D-224: a change that waits for the one before it.
// D-256: a merge, a change of the state alone, and the wait for one.
// D-284: the right half at the first apply by a voter.
#[derive(Clone, Debug, Default)]
pub struct SplitLineage {
    /// The configurations of each range, which check 8's clause on a node that is no voter
    /// reads too ([`Fold::NonVoterSplit`]).
    // D-228
    history: Configurations,
    /// The leader of each (range, term), and the run it was in when it took office, as
    /// its node's last `RangesRestated` stated it; `None` where no start of that node had
    /// stated one.
    // PROPOSED(D-137): the run that led the term.
    leaders: Map<(u64, u64), (u64, Option<u64>)>,
    /// Each node's run, as its last `RangesRestated` stated it, until its `NodeCrashed`.
    // PROPOSED(D-137): the run stated at the node's start.
    runs: Map<u64, u64>,
    /// The ids that are taken: of each right half that a split named, of each range made at the
    /// bootstrap, and of each that was installed or split where check 7's map had a value of it.
    named: Set<u64>,
    /// What nodes had of ranges that check 7's map had no value of at that index.
    // D-224
    early: Map<u64, Vec<Early>>,
    /// The first `RangeSplit` of each (parent, index): the right half and the key.
    splits: Map<(u64, u64), (u64, Bytes)>,
    /// Splits whose values await the first `RaftApply` of (parent, index), which
    /// carries the split entry's term: (parent, index) to the right half.
    pending: Map<(u64, u64), u64>,
    /// The nodes that have applied each split, (parent, index), whose right half is still to be
    /// judged.
    // D-284
    appliers: Map<(u64, u64), Vec<u64>>,
    /// The first `RangeMerged` of each (left range, index).
    // D-256
    merges: Map<(u64, u64), Merged>,
    /// Those of them whose first `RaftApply` is still to come.
    // D-256
    merging: Set<(u64, u64)>,
    /// The entries that left their range a value and have been traced as applied: (range, index).
    // D-256
    changed: Set<(u64, u64)>,
    /// The right halves' creations seen: right to (parent, floor index, floor term).
    creations: Map<u64, (Option<u64>, u64, u64)>,
    /// The changes that wait for one before them, in trace order.
    // D-224
    waiting: Vec<Change>,
    /// How many have waited.
    // D-224
    waited: usize,
    violation: Option<String>,
}

/// A change of a range's descriptor, or a configuration entry, at its first apply.
// D-224
#[derive(Clone, Debug)]
struct Change {
    range: u64,
    index: u64,
    /// What the replica had stated of itself below `index`, where the map had not come to it.
    // D-224, D-256
    stated: Option<Ahead>,
    /// The same of a split whose replica an install made: it had not said the state.
    // D-256
    installed: Option<Own>,
    what: ChangeOf,
    /// The violation that it was by the trace when it began to wait.
    at_once: Option<String>,
}

impl Change {
    /// The change that the replica of `range` on `node` made at `index`.
    ///
    /// The record of a creation by an install does not say the range's state. Only a live range
    /// takes a split or a change of voters, and neither moves the state. So above a live value
    /// such a replica can have missed no change of the state that these two start from, and they
    /// are judged at once. Whether the split was right to take the range is asked again
    /// ([`SplitLineage::judge_known`]).
    // D-256
    fn of(
        node: Option<u64>,
        range: u64,
        index: u64,
        what: ChangeOf,
        descriptors: &Descriptors,
    ) -> Self {
        let below = index.saturating_sub(1);
        let of_a_live_range = matches!(what, ChangeOf::Split { .. } | ChangeOf::Configuration(_))
            && (descriptors.at(range, below)).is_some_and(|value| value.state == RangeState::Live);
        let ahead = descriptors.ahead_of_the_map(node, range, below);
        let is_split = matches!(what, ChangeOf::Split { .. });
        let installed = (ahead.as_ref())
            .filter(|ahead| is_split && !ahead.own.names_state)
            .map(|ahead| ahead.own.clone());
        let stated = ahead.filter(|ahead| ahead.later || ahead.own.names_state || !of_a_live_range);
        Self {
            range,
            index,
            stated,
            installed,
            what,
            at_once: None,
        }
    }

    /// `descriptors` with the value that the change started from: the one that its replica had
    /// stated, `own`. An installed replica did not say the state. So it had one that the change
    /// can start from.
    // D-256
    fn started_from(&self, own: &Own, descriptors: &Descriptors) -> Descriptors {
        let mut held = own.held.clone();
        let is_live = |value: &Held| value.state == RangeState::Live;
        match &self.what {
            _ if own.names_state => {}
            ChangeOf::Merge(merged) => held.state = merged.attempt(),
            ChangeOf::State if descriptors.at(self.range, self.index).is_some_and(is_live) => {
                held.state = RangeState::Merging {
                    right: 0,
                    right_generation: 0,
                    begun: own.index,
                };
            }
            _ => {}
        }
        let mut known = descriptors.clone();
        let values = known.by_range.entry(self.range).or_default();
        values.insert(own.index, held);
        known
    }

    /// Whether it is judged by the values of `range`.
    // D-256
    fn reads(&self, range: u64) -> bool {
        let right = match &self.what {
            ChangeOf::Merge(merged) => Some(merged.right),
            _ => None,
        };
        self.range == range || right == Some(range)
    }
}

/// What a [`Change`] is.
// D-224
#[derive(Clone, Debug)]
enum ChangeOf {
    Split {
        key: Bytes,
    },
    Configuration(Candidate),
    /// The state that a split found its range in, where nobody had told of it when the rest of the
    /// split was judged.
    // D-256
    SplitFrom,
    // D-256
    Merge(Merged),
    /// Any other entry that leaves the range a new value: a begin, a freeze, an abort or an
    /// unfreeze.
    // D-256
    State,
}

/// What a `RangeMerged` says of the entry, the same on every replica: the range that the left one
/// takes in, the index of the attempt's begin, and the index and the generation of the freeze.
// D-256
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Merged {
    right: u64,
    begun: u64,
    right_index: u64,
    right_generation: u64,
}

impl Merged {
    /// The state of the left range that the merge ends.
    // D-256
    fn attempt(&self) -> RangeState {
        RangeState::Merging {
            right: self.right,
            right_generation: self.right_generation,
            begun: self.begun,
        }
    }
}

/// A replica that a node had, by an install or as the parent of a split, before the trace had
/// any split that makes its range. That split is at or below `index`, and check 7's map comes to
/// `generation` there once every change is traced. Where either is not so, the replica is of
/// another range, and the split took its id a second time.
// D-224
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
    // D-224
    fn had_early(&mut self, range: u64, index: u64, generation: u64) {
        let early = self.early.entry(range).or_default();
        early.push(Early { index, generation });
        self.waited += 1;
    }

    fn fail(&mut self, what: String) {
        if self.violation.is_none() {
            self.violation = Some(format!("descriptor lineage: {what}"));
        }
    }

    /// Judges `change`, or has it wait where the trace does not say yet what it starts from.
    // D-224
    fn judge_or_wait(&mut self, mut change: Change, descriptors: &Descriptors) {
        if self.known_below(&change, descriptors) {
            self.judge_known(change, descriptors);
        } else {
            change.at_once = self.fault_now(&change, descriptors);
            self.waiting.push(change);
            self.waited += 1;
        }
    }

    /// The violation that `change` is by what has been traced so far.
    // D-224
    fn fault_now(&self, change: &Change, descriptors: &Descriptors) -> Option<String> {
        let mut now = self.clone();
        now.judge(change, descriptors);
        now.violation
    }

    /// `node` has applied the split of `parent` at `index`, and it is not the first one. Where the
    /// split itself still waits, its right half waits with it.
    // D-284
    fn applied_again(&mut self, node: u64, parent: u64, index: u64, descriptors: &Descriptors) {
        let Some(appliers) = self.appliers.get_mut(&(parent, index)) else {
            return;
        };
        appliers.push(node);
        let is_the_split = |change: &Change| {
            let is_split = matches!(change.what, ChangeOf::Split { .. });
            is_split && (change.range, change.index) == (parent, index)
        };
        let Some(at) = self.waiting.iter().position(is_the_split) else {
            self.check_right_half(parent, index, descriptors);
            return;
        };
        if self.waiting[at].at_once.is_none() {
            self.waiting[at].at_once = self.fault_now(&self.waiting[at], descriptors);
        }
    }

    /// Whether a voter of `parent`'s configuration in force at `index` is among the nodes that
    /// have applied its split there.
    // D-284
    fn a_voter_applied(&self, parent: u64, index: u64) -> bool {
        let appliers = self.appliers.get(&(parent, index));
        (self.history.at(parent, index).zip(appliers))
            .is_some_and(|(held, nodes)| nodes.iter().any(|node| held.has_voter(*node)))
    }

    /// The splits, (parent, index), that only nodes without a vote have applied.
    // D-284
    fn without_a_voter(&self) -> impl Iterator<Item = &(u64, u64)> {
        let splits = self.appliers.keys();
        splits.filter(|(parent, index)| !self.a_voter_applied(*parent, *index))
    }

    /// The spans of the right halves that these splits leave, in order. No node has any of them
    /// yet, and check 19 reads them as no gap.
    // D-284
    fn still_to_be_made(&self, descriptors: &Descriptors) -> Vec<(Bytes, Bytes)> {
        let span = |split: &(u64, u64)| {
            let (_, key) = self.splits.get(split)?;
            let before = descriptors.before(split.0, split.1)?;
            Some((key.clone(), before.end.clone()))
        };
        let mut spans: Vec<_> = self.without_a_voter().filter_map(span).collect();
        spans.sort();
        spans
    }

    /// Judges a change whose start the trace says. The one thing that can still be unknown is the
    /// state that a split found, where an install made its replica: a begin or a freeze that no
    /// replica has traced can lie between the map's value and the install. So a split that passes
    /// waits for these entries, and its state is asked again.
    // D-256
    fn judge_known(&mut self, mut change: Change, descriptors: &Descriptors) {
        self.judge(&change, descriptors);
        let range = change.range;
        let is_unknown = |own: &Own| !descriptors.has_come_to(range, own.index, own);
        if let Some(own) = change.installed.take().filter(is_unknown) {
            change.stated = Some(Ahead { own, later: false });
            change.what = ChangeOf::SplitFrom;
            self.waiting.push(change);
            self.waited += 1;
        }
    }

    fn judge(&mut self, change: &Change, descriptors: &Descriptors) {
        let (range, index) = (change.range, change.index);
        match &change.what {
            ChangeOf::SplitFrom => {
                self.split_a_live_range(range, index, descriptors);
            }
            ChangeOf::Split { key } => self.check_values(range, index, key, descriptors),
            ChangeOf::Configuration(configuration) => {
                self.check_configuration(range, index, configuration, descriptors);
            }
            ChangeOf::Merge(merged) => self.check_merge(range, index, merged, descriptors),
            ChangeOf::State => self.check_state(range, index, descriptors),
        }
    }

    /// Whether the trace says what `change` starts from: the map has caught up with what its
    /// replica had stated, and the rest is known.
    // D-224, D-256
    fn known_below(&self, change: &Change, descriptors: &Descriptors) -> bool {
        let landed = |ahead: &Ahead| descriptors.has_landed(change.range, ahead);
        change.stated.as_ref().is_none_or(landed) && self.rest_is_known(change, descriptors)
    }

    /// Whether the latest configuration below `change` has been applied somewhere. For a merge the
    /// map also has the right range at the generation that the merge found it at. The state that a
    /// split found has nothing to do with either.
    // D-224, D-256
    fn rest_is_known(&self, change: &Change, descriptors: &Descriptors) -> bool {
        if let ChangeOf::Merge(of) = &change.what
            && !descriptors.reaches(of.right, of.right_index, of.right_generation)
        {
            return false;
        }
        matches!(change.what, ChangeOf::SplitFrom)
            || (self.history).applied_to(change.range, change.index.saturating_sub(1))
    }

    /// What the replica of a waiting `change` had stated, where the change waits for that alone and
    /// the map lacks nothing of it but the state.
    // D-256
    fn lacks_a_state<'a>(&self, change: &'a Change, descriptors: &Descriptors) -> Option<&'a Own> {
        let own = &change.stated.as_ref()?.own;
        let has_the_rest = descriptors.reaches(change.range, own.index, own.held.generation);
        (has_the_rest && self.rest_is_known(change, descriptors)).then_some(own)
    }

    /// How many changes wait for nothing but a change of the state that no replica has traced.
    // D-256
    fn above_a_cut_state(&self, descriptors: &Descriptors) -> usize {
        let above = |change: &&Change| self.lacks_a_state(change, descriptors).is_some();
        self.waiting.iter().filter(above).count()
    }

    /// Judges the changes that waited for a value of `range` and wait no longer.
    // D-224
    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        if !self.waiting.iter().any(|change| change.reads(range)) {
            return;
        }
        let (landed, waiting): (Vec<Change>, _) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|change| change.reads(range) && self.known_below(change, descriptors));
        self.waiting = waiting;
        for change in landed {
            self.judge_known(change, descriptors);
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
                .and_then(|prior| self.history.at(range, prior))
                .is_some_and(|before| before.joint);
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

    /// Folds one record against check 7's map and check 18's range-id clause as they
    /// stand.
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors, ids: &IdsUnique) {
        // D-228: before the return, for check 8 reads the history on past a violation of this
        // check.
        let configuration = self.history.push(&record.event);
        if self.violation.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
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
                    // D-224: an install of a range whose own creation is still to be traced.
                    self.had_early(*range, *floor_index, *generation);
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
                // D-224: a replica from below this split is not of the range that it makes.
                let older = (self.early.get(right))
                    .is_some_and(|had| had.iter().any(|early| early.index < *index));
                if self.named.contains(right) || older {
                    self.fail(taken_before(*range, *index, *right));
                    return;
                }
                if descriptors.before(*range, *index).is_some() {
                    self.named.insert(*range);
                } else {
                    // D-224: the split that makes this range is still to be traced. A replica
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
            // D-256
            TraceEvent::RangeMerged {
                range,
                right,
                begun,
                index,
                right_index,
                right_generation,
                ..
            } => {
                let merged = Merged {
                    right: *right,
                    begun: *begun,
                    right_index: *right_index,
                    right_generation: *right_generation,
                };
                match self.merges.get(&(*range, *index)).copied() {
                    None => {
                        self.merges.insert((*range, *index), merged);
                        self.merging.insert((*range, *index));
                    }
                    Some(first) if first == merged => {}
                    Some(first) => self.fail(format!(
                        "node {node:?}'s replica of range {range} merged at index {index} as \
                         {merged:?}, where the first apply of that merge was {first:?}"
                    )),
                }
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                effect,
                ..
            } => {
                let (range, index) = (*range, *index);
                // D-256: a value that the entry left, at the first apply of it.
                let is_new =
                    descriptors.changed_at(range, index) && self.changed.insert((range, index));
                let is_configuration = configuration.is_some();
                if let Some(configuration) = configuration {
                    let what = ChangeOf::Configuration(configuration);
                    let change = Change::of(node, range, index, what, descriptors);
                    self.judge_or_wait(change, descriptors);
                }
                self.landed(range, descriptors);
                let Some(right) = self.pending.remove(&(range, index)) else {
                    // D-284
                    self.applied_again(*server, range, index, descriptors);
                    // D-256
                    let what = if self.merging.remove(&(range, index)) {
                        (self.merges.get(&(range, index)).copied()).map(ChangeOf::Merge)
                    } else {
                        (is_new && !is_configuration).then_some(ChangeOf::State)
                    };
                    let Some(what) = what else {
                        return;
                    };
                    if matches!(what, ChangeOf::Merge(_)) && *effect != ApplyEffect::Took {
                        self.fail(format!(
                            "range {range}'s merge at index {index} was traced and its apply's \
                             effect is {effect:?}, not `took`"
                        ));
                        return;
                    }
                    let change = Change::of(node, range, index, what, descriptors);
                    self.judge_or_wait(change, descriptors);
                    return;
                };
                if *effect != ApplyEffect::Took {
                    self.fail(format!(
                        "range {range}'s split at index {index} was traced and its apply's \
                         effect is {effect:?}, not `took`"
                    ));
                    return;
                }
                let Some((_, key)) = self.splits.get(&(range, index)) else {
                    return;
                };
                let what = ChangeOf::Split { key: key.clone() };
                // D-284
                self.appliers.insert((range, index), vec![*server]);
                let change = Change::of(node, range, index, what, descriptors);
                self.judge_or_wait(change, descriptors);
                self.check_id(range, index, right, *entry_term, ids);
            }
            _ => {}
        }
    }

    /// Whether the split of `range` at `index` found it live. The descriptor before it says so.
    // D-256
    fn split_a_live_range(&mut self, range: u64, index: u64, descriptors: &Descriptors) -> bool {
        let found = descriptors.before(range, index).map(|before| &before.state);
        let Some(state) = found.filter(|state| **state != RangeState::Live) else {
            return true;
        };
        self.fail(format!(
            "range {range} split at index {index} while it was {state:?}: only the merge's own \
             entries take effect in a merging or frozen range (SHARD.md §6)"
        ));
        false
    }

    /// The value a split leaves its range, checked at its first apply (SHARD.md §8, check 18), or
    /// once the change below it is traced (D-224). Then its right half, where a voter has applied
    /// it.
    fn check_values(&mut self, parent: u64, index: u64, key: &Bytes, descriptors: &Descriptors) {
        let Some(before) = descriptors.before(parent, index).cloned() else {
            self.fail(format!(
                "range {parent} split at index {index} with no descriptor in force before it"
            ));
            return;
        };
        if !self.split_a_live_range(parent, index, descriptors) {
            return;
        }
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
            state: before.state.clone(),
        };
        if left != expected_left {
            self.fail(format!(
                "range {parent}'s value at its split's index {index} is {left:?}, where \
                 {expected_left:?} is what the split leaves (SHARD.md §5)"
            ));
            return;
        }
        if (self.history.at(parent, index)).is_none_or(|held| held.joint) {
            self.fail(format!(
                "range {parent}'s split at index {index} took effect with no plain \
                 configuration in force at or below it (Q23)"
            ));
            return;
        }
        self.check_right_half(parent, index, descriptors);
    }

    /// The right half that a split leaves, asked once a voter of the parent has applied the split:
    /// no other node makes it (SHARD.md §5, Q23).
    // D-284
    fn check_right_half(&mut self, parent: u64, index: u64, descriptors: &Descriptors) {
        if !self.a_voter_applied(parent, index) {
            return;
        }
        self.appliers.remove(&(parent, index));
        let voters = (self.history.at(parent, index)).map(|held| held.voters.clone());
        let split = self.splits.get(&(parent, index)).cloned();
        let before = descriptors.before(parent, index);
        let (Some(voters), Some((right, key)), Some(before)) = (voters, split, before) else {
            return;
        };
        let Some(created) = descriptors.at(right, index).cloned() else {
            self.fail(format!(
                "range {parent}'s split at index {index} traced no creation of its right \
                 half {right} at that index"
            ));
            return;
        };
        let expected_right = Held {
            start: key,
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

    /// What a merge leaves: the left range over both spans, live, one generation above the higher
    /// of the two, with its own voters. The attempt that the merge ends is the one that the left
    /// range was in (SHARD.md §8, check 18).
    // D-256
    fn check_merge(&mut self, left: u64, index: u64, merged: &Merged, descriptors: &Descriptors) {
        let (right, freeze) = (merged.right, merged.right_index);
        let attempt = merged.attempt();
        let before = descriptors.before(left, index);
        let Some(before) = before.filter(|before| before.state == attempt) else {
            self.fail(format!(
                "range {left} took range {right} in at index {index} by its attempt at {}, where \
                 its descriptor before it was {before:?}",
                merged.begun
            ));
            return;
        };
        let Some(taken) = descriptors.at(right, freeze) else {
            self.fail(format!(
                "range {left} took range {right} in at index {index}, and that range has no \
                 descriptor at its freeze's index {freeze}"
            ));
            return;
        };
        let expected = Held {
            start: before.start.clone(),
            end: taken.end.clone(),
            generation: before.generation.max(taken.generation) + 1,
            voters: before.voters.clone(),
            state: RangeState::Live,
        };
        let at = descriptors.at(left, index);
        if at != Some(&expected) {
            self.fail(format!(
                "range {left}'s value at its merge's index {index} is {at:?}, where \
                 {expected:?} is what the merge leaves (SHARD.md §6)"
            ));
        }
    }

    /// Any other change of a range's value: only the state moves, from live to merging or frozen
    /// by this entry, or back to live (SHARD.md §8, check 18).
    // D-256
    fn check_state(&mut self, range: u64, index: u64, descriptors: &Descriptors) {
        let before = descriptors.before(range, index);
        let at = descriptors.at(range, index);
        let moves = |before: &Held, at: &Held| match began(&at.state) {
            Some(began) => before.state == RangeState::Live && began == index,
            None => before.state != RangeState::Live,
        };
        let is_right = before
            .zip(at)
            .is_some_and(|(before, at)| at.is_but_for_its_state(before) && moves(before, at));
        if !is_right {
            self.fail(format!(
                "range {range}'s value at index {index} is {at:?}, and before it {before:?}: an \
                 entry that is no split, no merge and no final configuration moves the state \
                 alone, from live and back to it (SHARD.md §6)"
            ));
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
    /// A change that waits only for a cut change of the state is judged by what its replica had
    /// stated. A correct run can end so, where every replica that applied the change below was cut
    /// ([`Checker::cut_states`]).
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    // D-224, D-256
    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        if self.waiting.is_empty() && self.early.is_empty() {
            return Ok(());
        }
        let mut ended = self.clone();
        for change in &self.waiting {
            if let Some(own) = self.lacks_a_state(change, descriptors) {
                ended.judge(change, &change.started_from(own, descriptors));
                continue;
            }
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
    named: Map<Bytes, (Bytes, u64, u64)>,
    /// The descriptors meta named before check 7 traced any value of their (range,
    /// generation), each equal to a statement a replica had traced before the meta apply:
    /// waiting for that first value, and judged against it on the record that puts it
    /// (D-192). A crash between a durable apply and its trace leaves the restatement as
    /// the only record of a descriptor its holder may send (SHARD.md §1, §5).
    // D-192
    waiting: Map<(u64, u64), Vec<Waiting>>,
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
    keys: Map<(u64, u64), Bytes>,
    /// Each send's operation, by (client, seq).
    sends: Map<(u64, u64), u64>,
    /// The highest generation a mismatch named for an operation's key, by (client,
    /// invoked).
    demanded: Map<(u64, u64), u64>,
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
/// where it applies the split before any voter does, no node has R yet. Only a learner
/// replaying the split takes that path (D-107). So R's span is no gap until a voter applies the
/// split (D-284), and then it is one if that voter has traced no creation of R.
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
// D-224: what waits for a value that is only stated.
// D-284: a right half that no voter has come to make.
#[derive(Clone, Debug, Default)]
pub struct Tiling {
    /// The keyspace, as disjoint and non-adjacent intervals keyed by start.
    keyspace: Map<Bytes, Bytes>,
    /// The ranges whose bootstrap creation has added its span to the keyspace.
    bootstrapped: Set<u64>,
    /// Each range's latest value as last folded: its index in check 7's map and its span.
    latest: Map<u64, Tile>,
    /// The ranges a `RangeMerged` has named as `right`, each dropped at the first.
    merged: Set<u64>,
    /// The ranges dropped, each with the index a value of it must lie above to bring it
    /// back: the `Subsume` index the `RangeMerged` names, or the highest index check 7's
    /// map held for it at the drop where that is higher. A value at or below it is one
    /// traced late for an index below the merge, which is not the range's descriptor now
    /// and moves no latest span, as in a split's parent.
    dropped: Map<u64, u64>,
    /// The latest spans that count: those of the ranges that are not in `dropped`.
    // D-248
    placed: Spans,
    /// Where a span of `placed` that holds a key ends, and how many do.
    // D-248
    ends: Map<Bytes, usize>,
    /// The places of the keyspace where a gap begins: each start of the keyspace, and each end
    /// of a span within it, that no span holds. The first uncovered key after such a place or
    /// at it is the place itself, so the spans tile the keyspace while there is none. Where two
    /// spans overlap, a place can be here that one of them holds. A look at all the spans that
    /// finds no gap takes it out.
    // D-248
    bare: Set<Bytes>,
    /// The gaps that wait, in trace order.
    // D-224
    waiting: Vec<Gap>,
    /// The overlaps that wait, in trace order.
    // D-224
    overlaps: Vec<Overlapped>,
    /// How many gaps and overlaps have waited.
    // D-224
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
// D-224
#[derive(Clone, Debug)]
struct Gap {
    start: Bytes,
    end: Bytes,
    stated: Vec<(u64, Statement)>,
    words: String,
}

/// An overlap that waits: `range`'s span and `other`'s, the statements that have `other` clear
/// of `range`, and the violation's words.
// D-224
#[derive(Clone, Debug)]
struct Overlapped {
    range: u64,
    other: u64,
    clear: Vec<Statement>,
    words: String,
}

impl Tiling {
    /// Folds one record against check 7's map as it stands.
    pub fn push(
        &mut self,
        record: &TraceRecord,
        descriptors: &Descriptors,
        lineage: &SplitLineage,
    ) {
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
                        .and_then(Map::last_key_value)
                        .map_or(0, |(index, _)| *index);
                    self.dropped.insert(*right, highest.max(*right_index));
                    let was = self.place(*right);
                    self.look_again(was);
                    self.settle(descriptors);
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: effect @ (ApplyEffect::Took | ApplyEffect::Aborted | ApplyEffect::Refused),
                ..
            } => {
                if self.bare.is_empty() {
                    return;
                }
                let gaps = self.gaps();
                if gaps.is_empty() {
                    self.bare.clear();
                    return;
                }
                // D-284
                let to_be_made = lineage.still_to_be_made(descriptors);
                let to_be_made: Vec<_> =
                    to_be_made.iter().map(|(start, end)| (start, end)).collect();
                let gaps = (gaps.iter())
                    .flat_map(|(start, end)| uncovered(start, end, &to_be_made))
                    .collect::<Vec<_>>();
                let stated: Vec<_> = descriptors.stated_past_the_latest().collect();
                let spans = in_order(stated.iter().map(|(_, statement)| &statement.held));
                for (start, end) in gaps {
                    let words = format!(
                        "ranges tile the keyspace: after node {node:?}'s apply of range \
                         {range}'s index {index}, a range command that applied as {}, no \
                         range's latest span holds {start:?}..{end:?} of the keyspace the \
                         bootstrap made addressable (SHARD.md §1, §8, check 19)",
                        effect.as_str()
                    );
                    // D-224: a gap that stated descriptors hold waits for their values.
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
        let new = (start.clone(), end.clone());
        let (mut low, mut high) = (start, end);
        let met: Vec<Bytes> = self
            .keyspace
            .range(..=high.clone())
            .filter(|(_, until)| **until >= low)
            .map(|(from, _)| from.clone())
            .collect();
        for from in met {
            if let Some(until) = self.keyspace.remove(&from) {
                self.bare.remove(&from);
                low = low.min(from);
                high = high.max(until);
            }
        }
        self.keyspace.insert(low.clone(), high);
        self.look_again([new, (low.clone(), low)]);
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
        let moved = self.place(range);
        if (changed || back) && !self.dropped.contains_key(&range) {
            let mut waits = Vec::new();
            // D-248: while no overlap waits, no two of the spans that count overlap.
            let apart = self.overlaps.is_empty();
            for other in &self.placed.may_overlap(&tile.start, &tile.end, apart) {
                let Some(held) = self.latest.get(other) else {
                    continue;
                };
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
                // D-224: a range stated clear of this one waits for that value.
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
        self.look_again(moved);
    }

    /// Brings `placed` and `ends` up to `range`'s latest span, and gives back the span that stood
    /// there before and the one that does now.
    // D-248
    fn place(&mut self, range: u64) -> Vec<(Bytes, Bytes)> {
        let tile = self.latest.get(&range);
        let now = tile
            .filter(|_| !self.dropped.contains_key(&range))
            .map(|tile| (tile.start.clone(), tile.end.clone()));
        let was = self.placed.set(range, now.clone());
        if let Some((start, end)) = &was
            && start < end
            && let Some(many) = self.ends.get_mut(end)
        {
            *many -= 1;
            if *many == 0 {
                self.ends.remove(end);
            }
        }
        if let Some((start, end)) = &now
            && start < end
        {
            *self.ends.entry(end.clone()).or_default() += 1;
        }
        was.into_iter().chain(now).collect()
    }

    /// Asks again, of each place within `spans` or at an end of one, whether a gap begins there.
    // D-248
    fn look_again(&mut self, spans: impl IntoIterator<Item = (Bytes, Bytes)>) {
        for (start, end) in spans {
            let within = || start.clone()..=start.clone().max(end.clone());
            let mut places: Vec<Bytes> = vec![start.clone(), end.clone()];
            places.extend(self.ends.range(within()).map(|(at, _)| at.clone()));
            places.extend(self.keyspace.range(within()).map(|(at, _)| at.clone()));
            for at in places {
                let begins = (self.ends.contains_key(&at) || self.keyspace.contains_key(&at))
                    && (self.keyspace.range(..=at.clone()).next_back())
                        .is_some_and(|(_, until)| *until > at)
                    && !self.is_held(&at);
                if begins {
                    self.bare.insert(at);
                } else {
                    self.bare.remove(&at);
                }
            }
        }
    }

    /// Whether the last of the latest spans that starts at the key `at` or before holds it. While
    /// no two of them overlap, no other can.
    // D-248
    fn is_held(&self, at: &Bytes) -> bool {
        let mut before = self.placed.live.range(..=(at.clone(), u64::MAX));
        before.next_back().is_some_and(|(_, end)| end > at)
    }

    /// Lets go of what waits no longer. A gap is closed where the latest spans hold it, and so do
    /// the stated descriptors that have landed. An overlap is over where the two spans are apart,
    /// and a statement that had them apart has landed.
    // D-224
    fn settle(&mut self, descriptors: &Descriptors) {
        if self.waiting.is_empty() && self.overlaps.is_empty() {
            return;
        }
        let mut waiting = std::mem::take(&mut self.waiting);
        // D-248: a gap is asked of the spans that it meets.
        let apart = self.overlaps.is_empty();
        let mut overlaps = std::mem::take(&mut self.overlaps);
        waiting.retain(|gap| {
            let met = self.placed.may_overlap(&gap.start, &gap.end, apart);
            let met = met.iter().filter_map(|range| self.placed.of.get(range));
            let mut spans: Vec<_> = met.map(|(start, end)| (start, end)).collect();
            spans.sort();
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
    // D-224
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
// D-224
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
    leaders: Map<(u64, u64), ElectedLeader>,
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

/// One of the range layer's folds' verdicts: SHARD.md §8's checks 7, 10, 14 to 17,
/// 19 to 21, 23, 24 and 26, two clauses each of checks 9, 12, 18 and 22 and check 8's five, each with a
/// verdict of its own
/// in [`Checker`]. Check 25 has its own fold ([`Routes`]).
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
    /// by [`Checker::verdict`] after the overlap and install clauses.
    // D-116
    CreatedTwice,
    /// Check 8's clause on a node that is no voter of the range that splits (`NonVoters`):
    /// asked by [`Checker::verdict`] of every run, last of check 8's.
    // D-228
    NonVoterSplit,
    /// Check 20, a placeholder votes once ([`PlaceholderVotesOnce`]).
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
    /// §8's bound on a move: one that is traced `begun` is traced `done` or `abandoned` in time, and
    /// before its operator begins another of the range. It is one of §8's checks about time, which
    /// have no number.
    // D-234
    MoveBound,
    /// Check 12: a freeze ends by its merge, or by an unfreeze after its attempt's abort.
    // D-244, D-256
    FreezeEnds,
    /// Check 22's clause that no change of voters is accepted on a merging or frozen range.
    // D-244, D-256
    ChangeWhileMerging,
    /// Check 12's clause on the coordinator: it proposes the end of an attempt only once it has
    /// applied an entry of its own term, and no abort of an attempt after its merge (SHARD.md §6).
    // D-261
    AttemptEnds,
    /// Check 9's clause on the fence of a merge: a range that has taken another in refuses the writes
    /// from before that merge, and no other one as such (SHARD.md §3).
    // D-267
    FenceOfAMerge,
    /// Check 11: a merge applies only where its preconditions hold.
    // D-267
    MergeApplies,
    /// Check 13 in a range that has merged: a new voter has come to the last merge.
    // D-276
    JoinsBehindTheMerge,
    /// §8's bound on a stall: a replica that stands still at a merge is brought on in time. It has no
    /// number, as the bound on a move has none.
    // D-276
    StallBound,
    /// Check 24: an install puts down what its take held. It is asked at a run's end
    /// ([`Checker::ended`]) and not by [`Checker::verdict`], so it stops no run.
    // D-216
    InstalledState,
    /// Check 26: a voter of a right half throws the split away unapplied, or too few of them can
    /// make the right half, before its first commit.
    // D-262
    RightHalfMajority,
}

impl Fold {
    /// Every fold, in the order [`Checker::verdict`] asks them — 7, 9, 10, 16, 17, 18, 20,
    /// check 8's overlap, install, created-twice and non-voter's clauses, checks 22, 14, 15, 21 and 23, the bound on a move, then check 19, check 12, check 22's clause on a
    /// merge and check 9's on its fence — and then check 8's right half's clause and check 24, which it does not ask ([`Fold::VERDICT`]),
    /// check 26, which it asks just before the fence's, and check 11, which it asks last.
    // PROPOSED(D-140): check 19.
    // D-216: check 24.
    // D-228: check 8's clause on a non-voter.
    pub const ALL: [Self; 29] = [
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
        Self::NonVoterSplit,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
        Self::MoveBound,
        Self::Tiling,
        Self::FreezeEnds,
        Self::ChangeWhileMerging,
        Self::AttemptEnds,
        Self::FenceOfAMerge,
        Self::RightHalf,
        Self::InstalledState,
        Self::RightHalfMajority,
        Self::MergeApplies,
        Self::JoinsBehindTheMerge,
        Self::StallBound,
    ];

    /// The folds [`Checker::verdict`] asks, in its order: check 8's overlap clause and
    /// then its install clause, its created-twice clause and its clause on a non-voter, so that no violation a
    /// fold before them reports moves to them — check 18's reused id, which the
    /// created-twice clause also sees at the second split's creation, stays check 18's
    /// (D-116) — and check 8's right half's clause and check 24 not at all
    /// (D-107, D-128, D-216). Check 22's first-entry clause and the removal checks follow check 8. Check 19 comes after them: it is the cluster-wide property the
    /// others leave implicit, so where it trips beside one of them — check 8's overlap
    /// clause at two spans of one node, check 18's split clause at a right half written
    /// short — the verdict names the other, and check 19 is named only where none of them
    /// sees anything (PROPOSED D-140). Check 12 and check 22's clause on a merge are last, so
    /// that a run which another fold names keeps its words (D-256), and check 12's clause on a
    /// coordinator's proposals comes behind them. Check 26 comes behind that one, and check 9's clause
    /// on the fence of a merge behind check 26, for the same reason, and check 11 behind that. The bound
    /// on a stall is the last, since another fold may say why a replica cannot be brought on.
    // D-107
    // D-116: the created-twice clause.
    // D-228: the clause on a non-voter, last of check 8's.
    // PROPOSED(D-140): check 19 after every other.
    // D-262: check 26 after every other but the fence's and check 11.
    pub const VERDICT: [Self; 27] = [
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
        Self::NonVoterSplit,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
        Self::MoveBound,
        Self::Tiling,
        Self::FreezeEnds,
        Self::ChangeWhileMerging,
        Self::AttemptEnds,
        Self::RightHalfMajority,
        Self::FenceOfAMerge,
        Self::MergeApplies,
        Self::JoinsBehindTheMerge,
        Self::StallBound,
    ];

    /// The check of SHARD.md §8 the fold is; check 8 is five folds, checks 9, 12, 18 and 22 two each. The bound on
    /// a move has no number there, and is 0 here.
    #[must_use]
    pub const fn check(self) -> u32 {
        match self {
            Self::DescriptorAgreement => 7,
            Self::Overlap
            | Self::RightHalf
            | Self::InstallSpan
            | Self::CreatedTwice
            | Self::NonVoterSplit => 8,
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
            Self::MoveBound | Self::StallBound => 0,
            Self::FreezeEnds | Self::AttemptEnds => 12,
            Self::FenceOfAMerge => 9,
            Self::MergeApplies => 11,
            Self::JoinsBehindTheMerge => 13,
            Self::ChangeWhileMerging => 22,
            Self::InstalledState => 24,
            Self::RightHalfMajority => 26,
        }
    }

    /// The words every violation of the fold begins with: check 8's five clauses share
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
            Self::Overlap
            | Self::RightHalf
            | Self::InstallSpan
            | Self::CreatedTwice
            | Self::NonVoterSplit => "one owner per key:",
            Self::PlaceholderGrants => "placeholder votes once:",
            Self::Tiling => "ranges tile the keyspace:",
            Self::ChangeAfterFirstApply => "membership change before first apply:",
            Self::RemovalProof => "removal proof:",
            Self::ReplicationFactor => "replication factor:",
            Self::RemovalDurability => "removal durability:",
            Self::ReturnAfterRemoval => "return after removal:",
            Self::MoveBound => "move bound:",
            Self::StallBound => "stall bound:",
            Self::FreezeEnds => FREEZE_ENDS,
            Self::ChangeWhileMerging => "membership change on a merging or frozen range:",
            Self::AttemptEnds => ATTEMPT_ENDS,
            Self::FenceOfAMerge => FENCE_OF_A_MERGE,
            Self::MergeApplies => MERGE_APPLIES,
            Self::JoinsBehindTheMerge => JOINS_BEHIND_THE_MERGE,
            Self::InstalledState => "installed state:",
            Self::RightHalfMajority => "a right half keeps its majority:",
        }
    }
}

impl std::fmt::Display for Fold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let words = self.words();
        if self.check() == 0 {
            return write!(f, "the {}", words.strip_suffix(':').unwrap_or(words));
        }
        let clause = match self {
            Self::Overlap => ", the overlap clause",
            Self::RightHalf => ", the right half's clause",
            Self::InstallSpan => ", the install clause",
            Self::CreatedTwice => ", the created-twice clause",
            Self::NonVoterSplit => ", the non-voter's clause",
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

/// The range layer's folds — checks 7 to 12, 14 to 17 and 19 to 26, and check 18's two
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
    // D-228
    nonvoters: NonVoters,
    // D-109
    placeholders: PlaceholderVotesOnce,
    // PROPOSED(D-140)
    tiling: Tiling,
    changes: ChangeAfterFirstApply,
    evidence: RemovalEvidence,
    // D-211
    returning: Returning,
    // D-216
    durability: durable::RemovalDurability,
    installed: installed::InstalledStates,
    // D-262
    halves: FirstCopies,
    /// Check 15's fold, where the scenario asks it ([`Checker::for_moves`]).
    // D-168
    factor: Option<factor::ReplicationFactor>,
    // D-234
    moves: moves::MoveBound,
    // D-276
    stalls: stalls::StallBound,
    // D-244, D-256
    merges: merge::Merges,
    // D-261
    proposals: merge::proposals::Proposals,
    // D-267
    fence: merge::fence::Fence,
    // D-267
    applies: merge::applies::Applies,
    joins: merge::joins::Joins,
    readd: ReaddWindow,
    // D-223
    routes: Routes,
    // D-274
    rounds: Rounds,
    // D-287
    after_removal: AfterRemoval,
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
        self.nonvoters.push(record, &self.lineage.history);
        self.placeholders.push(record);
        self.tiling.push(record, &self.descriptors, &self.lineage);
        self.changes.push(record);
        self.evidence.push(record, &self.descriptors);
        self.returning.push(record);
        self.durability.push(record, &self.descriptors);
        self.installed.push(record);
        self.halves.push(record);
        if let Some(factor) = &mut self.factor {
            factor.push(record);
        }
        self.moves.push(record);
        self.stalls.push(record, &self.moves);
        self.merges.push(record);
        self.proposals.push(record);
        self.fence.push(record);
        self.applies
            .push(record, &self.descriptors, &self.lineage.history);
        self.joins.push(record);
        self.readd.push(record);
        self.routes.push(record);
        self.rounds.push(record);
        self.after_removal.push(record);
    }

    /// Check 25's fold as it stands (D-223).
    // D-223
    #[must_use]
    pub fn routes(&self) -> &Routes {
        &self.routes
    }

    /// The fold on the frames of a node's rounds as it stands: how many it has judged.
    // D-274
    #[must_use]
    pub const fn rounds(&self) -> &Rounds {
        &self.rounds
    }

    /// The freezes and what ended them. A run asks from this how long a range stayed frozen
    /// ([`merge::Merges::bound_verdict`]), for only the caller knows the bound.
    // D-244, D-256
    #[must_use]
    pub const fn merges(&self) -> &merge::Merges {
        &self.merges
    }

    /// The fold on the fence of a merge as it stands: how many writes it saw refused.
    // D-267
    #[must_use]
    pub const fn fence(&self) -> &merge::fence::Fence {
        &self.fence
    }

    /// Check 11's fold as it stands: how many merges it has judged, and each clause's verdict.
    // D-267
    #[must_use]
    pub const fn applies(&self) -> &merge::applies::Applies {
        &self.applies
    }

    /// Check 13's clause on a range that has merged, as its fold stands.
    // D-276
    #[must_use]
    pub const fn joins(&self) -> &merge::joins::Joins {
        &self.joins
    }

    /// The longest that an operator took of the bound on a move ([`Fold::MoveBound`]) before it
    /// said how one had ended, and how many it said that of. What the bound was measured with.
    // D-234
    #[must_use]
    pub const fn moves_ended(&self) -> (Duration, usize) {
        self.moves.ended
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
    /// 8's first four clauses are one fold's ([`OneOwnerPerKey`]), each latching its own, and its
    /// clause on a non-voter reads check 18's history of configurations.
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
            Fold::NonVoterSplit => self.nonvoters.verdict(),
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
            Fold::MoveBound => self.moves.error.clone().map_or(Ok(()), Err),
            Fold::StallBound => self.stalls.error.clone().map_or(Ok(()), Err),
            Fold::FreezeEnds => {
                (self.merges.verdict()).map_err(|fault| format!("{FREEZE_ENDS} {fault}"))
            }
            Fold::ChangeWhileMerging => self.merges.change_verdict(),
            Fold::AttemptEnds => {
                (self.proposals.verdict()).map_err(|fault| format!("{ATTEMPT_ENDS} {fault}"))
            }
            Fold::FenceOfAMerge => {
                (self.fence.verdict()).map_err(|fault| format!("{FENCE_OF_A_MERGE} {fault}"))
            }
            Fold::MergeApplies => {
                (self.applies.verdict()).map_err(|fault| format!("{MERGE_APPLIES} {fault}"))
            }
            Fold::JoinsBehindTheMerge => {
                (self.joins.verdict()).map_err(|fault| format!("{JOINS_BEHIND_THE_MERGE} {fault}"))
            }
            Fold::InstalledState => self.installed.verdict(),
            Fold::RightHalfMajority => self.halves.verdict(),
        }
    }

    /// Every fold's own verdict, in [`Fold::ALL`]'s order.
    // D-106: a verdict per fold.
    // PROPOSED(D-140): and check 19's.
    pub fn verdicts(&self) -> [(Fold, Result<(), String>); 29] {
        Fold::ALL.map(|fold| (fold, self.verdict_of(fold)))
    }

    /// The first violation, in [`Fold::VERDICT`]'s order: 7, 9, 10, 16, 17, 18, 20, then
    /// check 8's overlap clause, its install, created-twice and non-voter's clauses, so that
    /// earlier violations keep their order, followed by checks 22, 14, 15, 21 and 23, the bound on a move, check 19, check 12, check 22's
    /// clause on a merge, check 26, check 9's on the fence of a merge and check 11, for the same reason (PROPOSED D-140, D-256, D-262). This is what stops a run, and it names one fold where several may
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
            .and_then(|()| self.routes.verdict())
            .and_then(|()| self.rounds.verdict())
            .and_then(|()| self.after_removal.verdict())
    }

    /// Check 16's fold as it stands: how many named descriptors waited on a statement,
    /// agreed, or still wait (D-192).
    // D-192
    #[must_use]
    pub const fn meta(&self) -> &MetaNeverGoesBack {
        &self.meta
    }

    /// How often each of checks 9, 10, 18 and 19 waited for a value that a replica had only
    /// stated, and check 8's clause on a non-voter for a configuration that nobody had traced.
    // D-224
    #[must_use]
    pub const fn waited(&self) -> [(Fold, usize); 5] {
        [
            (Fold::ServingWithinSpan, self.serving.waited),
            (Fold::GenerationsRise, self.generations.waited),
            (Fold::SplitLineage, self.lineage.waited),
            (Fold::Tiling, self.tiling.waited),
            (Fold::NonVoterSplit, self.nonvoters.waited),
        ]
    }

    /// How many statements of a replica (check 7), uses of a key (check 9) and changes of a range
    /// (check 18) wait for a change of the range's state that no replica has traced, or for the
    /// entries in which one can lie. A run may end with some, for a crash can have cut the trace of every replica that
    /// applied the change. So a run that is to end quietly asks that there are none.
    // D-256
    #[must_use]
    pub fn cut_states(&self) -> usize {
        self.descriptors.cut.len()
            + self.serving.above_a_cut_state(&self.descriptors)
            + self.lineage.above_a_cut_state(&self.descriptors)
    }

    /// How many splits only nodes without a vote in the range have applied. Such a node makes no
    /// right half, so check 18 judges none there. A run can end so, where the voters are behind.
    // D-284
    #[must_use]
    pub fn splits_without_a_voter(&self) -> usize {
        self.lineage.without_a_voter().count()
    }

    /// What a run that has come to rest is asked beside [`Checker::ended`]: that no split is left which only
    /// nodes without a vote have applied ([`Checker::splits_without_a_voter`]). Checks 18 and 19 ask nothing
    /// of the right half of such a split, so a run that is over in the middle of one may leave it.
    ///
    /// # Errors
    ///
    /// How many there are.
    // D-284
    pub fn at_rest(&self) -> Result<(), String> {
        match self.splits_without_a_voter() {
            0 => Ok(()),
            left => Err(format!(
                "at rest, and no voter has applied {left} of the splits"
            )),
        }
    }

    /// The verdict of a whole run: [`Checker::verdict`], then what checks 9 and 10 still have
    /// waiting (D-224), check 16's clause for a run's end ([`MetaNeverGoesBack::ended`]), and
    /// what checks 18 and 19 still have waiting (D-224). Asked of a run that ended, never of a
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
    // D-224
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
    // D-224
    pub fn ended_of(&self, fold: Fold) -> Result<(), String> {
        match fold {
            Fold::ServingWithinSpan => self.serving.ended(&self.descriptors),
            Fold::GenerationsRise => self.generations.ended(&self.descriptors),
            Fold::MetaNeverGoesBack => self.meta.ended(),
            Fold::SplitLineage => self.lineage.ended(&self.descriptors),
            Fold::Tiling => self.tiling.ended(),
            Fold::NonVoterSplit => self.nonvoters.ended(&self.lineage.history),
            Fold::RightHalfMajority => self.halves.ended(),
            Fold::MergeApplies => {
                (self.applies.ended()).map_err(|fault| format!("{MERGE_APPLIES} {fault}"))
            }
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
            | Fold::MoveBound
            | Fold::FreezeEnds
            | Fold::ChangeWhileMerging
            | Fold::AttemptEnds
            | Fold::FenceOfAMerge
            | Fold::JoinsBehindTheMerge
            | Fold::StallBound
            | Fold::InstalledState => self.verdict_of(fold),
        }
    }

    /// Every fold's own verdict on a whole run, in [`Fold::ALL`]'s order.
    // D-224
    pub fn ends(&self) -> [(Fold, Result<(), String>); 29] {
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

/// [`all_for_moves`] for a run that ends at rest ([`Checker::at_rest`]).
///
/// # Errors
///
/// The first violation, in check order, and that of the rest after them.
// D-284
pub fn all_at_rest(records: &[TraceRecord]) -> Result<(), String> {
    let checker = folded_for_moves(records);
    checker.ended()?;
    checker.at_rest()
}

#[cfg(test)]
mod tests {
    //! The checks' reasoning on records written by hand, one shape each.

    use ananke_env::{ClientOp, Instant, NodeId};

    use super::*;

    mod after_removal;
    mod durable;
    mod halves;
    mod installed;
    mod lineage;
    mod moves;
    mod nonvoter;
    mod placeholder;
    mod readd;
    mod removal;
    mod restated;
    mod returning;
    mod stalls;
    mod stated;
    mod states;
    mod taken;

    fn record(node: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(1),
            decided: Instant::from_nanos(1),
            node: Some(NodeId::new(u32::try_from(node).expect("small"))),
            event,
        }
    }

    /// The traces that `records` make with `other` put in, one for each place it can have. It
    /// happens when the record after it does, or with the last one.
    // D-216
    fn with_another(records: &[TraceRecord], other: &TraceRecord) -> Vec<Vec<TraceRecord>> {
        let put_in = |place: usize| {
            let mut other = other.clone();
            let beside = records.get(place).or(records.last());
            other.at = beside.map_or(other.at, |record| record.at);
            other.decided = other.at;
            let mut records = records.to_vec();
            records.insert(place, other);
            records
        };
        (0..=records.len()).map(put_in).collect()
    }

    #[test]
    fn membership_acceptance_requires_an_apply_on_this_leader_in_its_term() {
        let leader = |server, range, term, last_index| {
            record(
                server,
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    last_index,
                },
            )
        };
        let accepts = |server, range, term, applied| {
            record(
                server,
                TraceEvent::RaftChangeAccepted {
                    range,
                    term,
                    applied,
                    voters: vec![1, 2, 3],
                },
            )
        };
        let verdict =
            |records: &[TraceRecord]| folded(records).verdict_of(Fold::ChangeAfterFirstApply);
        let elected = leader(1, 2, 1, 4);
        let applied_here = applied(1, 2, 5, b"k", ApplyEffect::Applied);
        let accepted = accepts(1, 2, 1, 5);
        assert!(verdict(&[elected.clone(), accepted.clone()]).is_err());
        assert_eq!(
            verdict(&[elected.clone(), applied_here.clone(), accepted.clone()]),
            Ok(())
        );
        for misplaced in [
            applied(2, 2, 5, b"k", ApplyEffect::Applied),
            applied(1, 3, 5, b"k", ApplyEffect::Applied),
            applied(1, 2, 4, b"k", ApplyEffect::Applied),
        ] {
            assert!(verdict(&[elected.clone(), misplaced, accepted.clone()]).is_err());
        }
        assert!(verdict(&[elected.clone(), applied_here.clone(), accepts(1, 2, 1, 4)]).is_err());
        let next = leader(1, 2, 2, 5);
        let earlier_term = applied(1, 2, 6, b"k", ApplyEffect::Applied);
        assert!(
            verdict(&[
                elected,
                applied_here,
                next,
                earlier_term,
                accepts(1, 2, 2, 6)
            ])
            .is_err()
        );
    }

    fn created(
        node: u64,
        range: u64,
        start: &[u8],
        end: &[u8],
        generation: u64,
        voters: &[u64],
    ) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Bootstrap,
                parent: None,
                start: user_key(start),
                end: user_key(end),
                generation,
                voters: voters.to_vec(),
                floor_index: 0,
                floor_term: 0,
                incarnation: 1,
            },
        )
    }

    fn applied(
        server: u64,
        range: u64,
        index: u64,
        key: &[u8],
        effect: ApplyEffect,
    ) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term: 1,
                hash: 0,
                key: Some(Bytes::copy_from_slice(key)),
                effect,
            },
        )
    }

    fn read(server: u64, range: u64, key: &[u8], applied: u64) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftRead {
                server,
                range,
                index: applied,
                lease: false,
                key: Bytes::copy_from_slice(key),
                applied,
            },
        )
    }

    #[test]
    fn two_creations_of_one_range_must_agree() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&created(2, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.verdict().unwrap();
        checker.push(&created(3, 2, b"a", b"k", 1, &[1, 2, 3, 4, 5]));
        let why = checker.verdict().unwrap_err();
        assert!(why.starts_with("descriptor agreement:"), "{why}");
        assert!(why.contains("range 2"), "{why}");
    }

    #[test]
    fn an_install_must_agree_with_the_descriptor_in_force_at_its_index() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        let mut install = created(3, 2, b"a", b"k", 1, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause, floor_index, ..
        } = &mut install.event
        {
            *cause = RangeCause::Snapshot;
            *floor_index = 40;
        }
        checker.push(&install);
        checker.verdict().unwrap();
        let mut wrong = created(3, 2, b"a", b"z", 1, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause, floor_index, ..
        } = &mut wrong.event
        {
            *cause = RangeCause::Snapshot;
            *floor_index = 41;
        }
        checker.push(&wrong);
        assert!(
            checker
                .verdict()
                .unwrap_err()
                .contains("installed at index 41")
        );
    }

    #[test]
    fn an_applied_write_outside_the_span_and_a_refusal_inside_it_are_violations() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&applied(1, 2, 5, b"b", ApplyEffect::Applied));
        checker.push(&applied(1, 2, 6, b"z", ApplyEffect::OutOfSpan));
        checker.verdict().unwrap();
        let mut outside = checker.clone();
        outside.push(&applied(1, 2, 7, b"z", ApplyEffect::Applied));
        assert!(outside.verdict().unwrap_err().contains("does not serve"));
        let mut refused = checker.clone();
        refused.push(&applied(1, 2, 7, b"b", ApplyEffect::OutOfSpan));
        assert!(refused.verdict().unwrap_err().contains("as out of span"));
        let mut unknown = checker;
        unknown.push(&applied(1, 3, 1, b"q", ApplyEffect::Applied));
        assert!(
            unknown
                .verdict()
                .unwrap_err()
                .contains("no descriptor in force")
        );
    }

    #[test]
    fn a_read_served_outside_the_descriptor_at_its_applied_index_is_a_violation() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&read(1, 2, b"b", 3));
        checker.verdict().unwrap();
        checker.push(&read(1, 2, b"z", 3));
        assert!(checker.verdict().unwrap_err().contains("at serving"));
    }

    /// A range serves and applies nothing from the index at which a merge froze it, and what it
    /// had applied below that may still be read there. A merging range goes on with both.
    // D-240
    #[test]
    fn a_key_read_or_written_in_a_frozen_range_is_a_violation_and_in_a_merging_one_is_none() {
        let merging = RangeState::Merging {
            right: 3,
            right_generation: 1,
            begun: 5,
        };
        let frozen = RangeState::Subsumed {
            into: 4,
            into_start: user_key(b"0"),
            begun: 5,
            index: 5,
        };
        for (state, serves) in [(merging, true), (frozen, false)] {
            let mut checker = Checker::new(true);
            checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
            checker.push(&record(
                1,
                TraceEvent::RangeDescriptor {
                    range: 2,
                    index: 5,
                    applied: 5,
                    start: user_key(b"a"),
                    end: user_key(b"k"),
                    generation: 1,
                    voters: vec![1, 2, 3],
                    state: state.clone(),
                },
            ));
            checker.push(&read(1, 2, b"b", 4));
            checker.verdict().unwrap();
            for asked in [
                read(1, 2, b"b", 5),
                applied(1, 2, 6, b"b", ApplyEffect::Applied),
            ] {
                let mut checker = checker.clone();
                checker.push(&asked);
                assert_eq!(checker.verdict().is_ok(), serves, "{state:?}: {asked:?}");
            }
        }
    }

    #[test]
    fn a_key_written_at_a_lower_generation_or_by_a_sibling_at_the_same_one_is_a_violation() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        // Range 2 splits at index 5 at `b`, as a split's apply traces it: the parent
        // shrunk, then its right half, range 3, at the next generation. Until PROPOSED
        // D-140 range 3 was created over range 2's whole span on another node, which
        // check 8 does not see and check 19 does: two latest spans that overlap.
        checker.push(&record(
            1,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 5,
                applied: 5,
                start: user_key(b"a"),
                end: user_key(b"b"),
                generation: 2,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        let mut higher = created(1, 3, b"b", b"k", 2, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause,
            parent,
            floor_index,
            ..
        } = &mut higher.event
        {
            *cause = RangeCause::Split;
            *parent = Some(2);
            *floor_index = 5;
        }
        checker.push(&higher);
        checker.push(&applied(1, 3, 6, b"b", ApplyEffect::Applied));
        checker.verdict().unwrap();
        // Range 2's first apply of an index below the split, writing `b` at the first
        // generation after range 3 wrote it at the second.
        let mut lower = checker.clone();
        lower.push(&applied(1, 2, 4, b"b", ApplyEffect::Applied));
        assert!(lower.verdict().unwrap_err().contains("strictly rise"));
        // The same range writing again at the same generation is fine.
        checker.push(&applied(1, 3, 7, b"b", ApplyEffect::Applied));
        checker.verdict().unwrap();
        // A second apply of the same (range, index) on another server is not a second
        // write.
        checker.push(&applied(2, 3, 7, b"b", ApplyEffect::Applied));
        checker.verdict().unwrap();
    }

    #[test]
    fn a_resend_below_the_generation_a_mismatch_named_is_a_violation() {
        let key = Bytes::from_static(b"m");
        let mut checker = Checker::new(true);
        checker.push(&record(
            9,
            TraceEvent::ClientInvoke {
                client: 7,
                seq: 1,
                op: ClientOp::Get { key: key.clone() },
            },
        ));
        checker.push(&record(
            9,
            TraceEvent::ClientSend {
                client: 7,
                seq: 1,
                range: 2,
                generation: 0,
                to: 1,
                invoked: 1,
            },
        ));
        checker.push(&record(
            9,
            TraceEvent::ClientMismatch {
                client: 7,
                seq: 1,
                descriptors: vec![(3, 1, user_key(b"k"), user_key(b"z"))],
            },
        ));
        let mut refreshed = checker.clone();
        refreshed.push(&record(
            9,
            TraceEvent::ClientSend {
                client: 7,
                seq: 2,
                range: 3,
                generation: 1,
                to: 1,
                invoked: 1,
            },
        ));
        refreshed.verdict().unwrap();
        checker.push(&record(
            9,
            TraceEvent::ClientSend {
                client: 7,
                seq: 2,
                range: 2,
                generation: 0,
                to: 1,
                invoked: 1,
            },
        ));
        assert!(
            checker
                .verdict()
                .unwrap_err()
                .starts_with("client refreshes:")
        );
    }

    /// A descriptor as a test names it: range, start, end, generation and the
    /// sub-intervals it won, all keys raw.
    type Named<'a> = (u64, &'a [u8], &'a [u8], u64, Vec<(&'a [u8], &'a [u8])>);

    fn leased(node_on: u64, node: u64, run: u64, first: u64, last: u64, index: u64) -> TraceRecord {
        record(
            node_on,
            TraceEvent::RangeIdsLeased {
                node,
                run,
                first,
                last,
                index,
            },
        )
    }

    #[test]
    fn disjoint_blocks_pass_and_every_replica_of_an_index_may_grant_the_same() {
        let mut checker = Checker::new(true);
        checker.push(&leased(1, 1, 7, 3, 10, 1));
        checker.push(&leased(2, 1, 7, 3, 10, 1));
        checker.push(&leased(1, 2, 9, 11, 18, 2));
        checker.push(&leased(3, 3, 5, 19, 26, 3));
        checker.push(&leased(3, 1, 7, 3, 10, 1));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        assert_eq!(checker.ids.blocks().len(), 3);
        assert_eq!(checker.ids.holders_of(12), vec![(2, 9)]);
        assert_eq!(checker.ids.holders_of(27), Vec::<(u64, u64)>::new());
    }

    #[test]
    fn two_grants_that_share_an_id_are_caught() {
        let mut checker = Checker::new(true);
        checker.push(&leased(1, 1, 7, 3, 10, 1));
        checker.push(&leased(1, 2, 9, 10, 17, 2));
        let verdict = checker.verdict().unwrap_err();
        assert!(
            verdict.starts_with("range ids: the block 10..=17"),
            "{verdict}"
        );
        let mut below = Checker::new(true);
        below.push(&leased(1, 1, 7, 11, 18, 1));
        below.push(&leased(1, 2, 9, 3, 11, 2));
        assert!(below.verdict().is_err());
    }

    #[test]
    fn a_replica_that_grants_something_else_at_the_same_index_is_caught() {
        let mut checker = Checker::new(true);
        checker.push(&leased(1, 1, 7, 3, 10, 1));
        checker.push(&leased(2, 1, 7, 11, 18, 1));
        let verdict = checker.verdict().unwrap_err();
        assert!(
            verdict.starts_with("range ids: index 1 of range 0 granted"),
            "{verdict}"
        );
        let mut empty = Checker::new(true);
        empty.push(&leased(1, 1, 7, 5, 4, 1));
        assert!(empty.verdict().is_err());
    }

    /// The records a split of range `parent` at `index` with key `key` and right half
    /// `right` leaves on node `on`, in the order the apply traces them (SHARD.md §5):
    /// `RangeSplit`, the parent's `RangeDescriptor`, the right half's `RangeCreated`
    /// and the entry's `RaftApply` in `term`.
    #[allow(clippy::too_many_arguments)]
    fn split_records(
        on: u64,
        parent: u64,
        index: u64,
        term: u64,
        key: &[u8],
        start: &[u8],
        end: &[u8],
        generation: u64,
        right: u64,
    ) -> Vec<TraceRecord> {
        vec![
            record(
                on,
                TraceEvent::RangeSplit {
                    range: parent,
                    right,
                    key: user_key(key),
                    index,
                },
            ),
            record(
                on,
                TraceEvent::RangeDescriptor {
                    range: parent,
                    index,
                    applied: index,
                    start: user_key(start),
                    end: user_key(key),
                    generation: generation + 1,
                    voters: vec![1, 2, 3],
                    state: RangeState::Live,
                },
            ),
            record(
                on,
                TraceEvent::RangeCreated {
                    range: right,
                    cause: RangeCause::Split,
                    parent: Some(parent),
                    start: user_key(key),
                    end: user_key(end),
                    generation: generation + 1,
                    voters: vec![1, 2, 3],
                    floor_index: index,
                    floor_term: 1,
                    incarnation: 5,
                },
            ),
            record(
                on,
                TraceEvent::RaftApply {
                    server: on,
                    range: parent,
                    index,
                    entry_term: term,
                    hash: 0,
                    key: None,
                    effect: ApplyEffect::Took,
                },
            ),
        ]
    }

    /// The run each node's start draws in these records, which its grants carry: node
    /// 1's 7, node 2's 9 and node 3's 5 (PROPOSED D-137).
    fn run_of(node: u64) -> u64 {
        match node {
            1 => 7,
            2 => 9,
            3 => 5,
            _ => 100 + node,
        }
    }

    /// The records before a split: the parent's bootstrap creation, its plain
    /// configuration at index 0, node 1's start stating its run 7, its leader in term 2
    /// on node 1, and node 1's block of ids 6 to 13, granted to that run.
    fn before_a_split() -> Vec<TraceRecord> {
        before_a_split_after(vec![restated(1, &[2])])
    }

    /// [`before_a_split`] with `starts` in place of node 1's start: what the nodes trace
    /// before the parent's leader takes office, as a node's start precedes any office it
    /// takes (PROPOSED D-137).
    fn before_a_split_after(starts: Vec<TraceRecord>) -> Vec<TraceRecord> {
        let mut records = vec![created(1, 2, b"a", b"z", 1, &[1, 2, 3])];
        records.push(record(
            1,
            TraceEvent::RaftConfig {
                server: 1,
                range: 2,
                index: 0,
                old: vec![1, 2, 3],
                new: vec![],
                joint: false,
                learners: vec![],
            },
        ));
        records.extend(starts);
        records.push(record(
            1,
            TraceEvent::RaftLeader {
                server: 1,
                range: 2,
                term: 2,
                last_index: 8,
            },
        ));
        records.push(leased(1, 1, 7, 6, 13, 1));
        records
    }

    #[test]
    fn a_split_in_shape_passes_check_18_on_every_replica() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        checker.extend(&split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        assert_eq!(
            checker.descriptors().at(6, 9).map(|held| held.generation),
            Some(2)
        );
    }

    #[test]
    fn a_right_half_outside_the_leaders_block_is_caught() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 20));
        let verdict = checker.verdict().unwrap_err();
        assert!(verdict.contains("lies in no block"), "{verdict}");
        let mut other = Checker::new(true);
        other.extend(&before_a_split());
        other.push(&leased(1, 2, 9, 14, 21, 2));
        other.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 14));
        let verdict = other.verdict().unwrap_err();
        assert!(verdict.contains("granted to node 2"), "{verdict}");
    }

    /// Node 1 crashed and started again, stating `run`, and took office over range 2 in
    /// term 3: what a split from that node's new run follows (PROPOSED D-137).
    fn node_1_restarted_as(run: u64) -> Vec<TraceRecord> {
        vec![
            crashed(1),
            record(
                1,
                TraceEvent::RangesRestated {
                    ranges: vec![2],
                    run,
                    departed: Vec::new(),
                },
            ),
            record(
                1,
                TraceEvent::RaftLeader {
                    server: 1,
                    range: 2,
                    term: 3,
                    last_index: 8,
                },
            ),
        ]
    }

    /// Check 18 compares the run, not only the node (issue #222): a right half out of a
    /// block granted to the leader's node under an earlier run is caught, with no id taken
    /// twice, and the same split from a block of the run that led it passes. Both halves
    /// of the pair are the one trace but for the block the split takes.
    // PROPOSED(D-137): the run that led the term.
    #[test]
    fn a_right_half_from_a_block_of_the_leaders_earlier_run_is_caught() {
        let mut earlier = Checker::new(true);
        earlier.extend(&before_a_split());
        earlier.extend(&node_1_restarted_as(8));
        earlier.push(&leased(1, 1, 8, 14, 21, 2));
        earlier.extend(&split_records(1, 2, 9, 3, b"m", b"a", b"z", 1, 6));
        let verdict = earlier.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.contains("lies in a block granted to node 1's run 7")
                && verdict.contains("in its run 8"),
            "{verdict}"
        );
        assert_eq!(
            earlier.verdict_of(Fold::RangeIds),
            Ok(()),
            "no id taken twice"
        );
        // The node alone, as the clause compared it before: node 1 holds id 6.
        assert_eq!(earlier.ids.holders_of(6), vec![(1, 7)]);

        let mut current = Checker::new(true);
        current.extend(&before_a_split());
        current.extend(&node_1_restarted_as(8));
        current.push(&leased(1, 1, 8, 14, 21, 2));
        current.extend(&split_records(1, 2, 9, 3, b"m", b"a", b"z", 1, 14));
        assert!(current.verdict().is_ok(), "{:?}", current.verdict());
    }

    /// The correct node's case that the run must not trip: a split proposed by node 1's
    /// run 7 in term 2, with an id of run 7's block, and first applied after node 1 crashed
    /// and started again as run 8. The term's run is the one read, not the node's run at
    /// the apply.
    // PROPOSED(D-137): the run that led the term.
    #[test]
    fn a_split_proposed_before_its_leaders_restart_and_applied_after_it_passes() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&node_1_restarted_as(8));
        checker.push(&leased(1, 1, 8, 14, 21, 2));
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
    }

    /// A term whose leader took office with no run stated since its node's last crash is
    /// the clause's own violation: the run it would compare is not on the trace.
    // PROPOSED(D-137): the run that led the term.
    #[test]
    fn a_split_led_by_a_node_that_stated_no_run_is_caught() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        let restarted = node_1_restarted_as(8);
        checker.push(&restarted[0]);
        checker.push(&restarted[2]);
        checker.extend(&split_records(1, 2, 9, 3, b"m", b"a", b"z", 1, 6));
        let verdict = checker.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(verdict.contains("with no run stated"), "{verdict}");
    }

    #[test]
    fn a_right_half_named_before_and_a_wrong_generation_are_caught() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.push(&created(1, 6, b"x", b"y", 1, &[1, 2, 3]));
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let verdict = checker.verdict().unwrap_err();
        assert!(verdict.contains("had named before it"), "{verdict}");
        let mut wrong = Checker::new(true);
        wrong.extend(&before_a_split());
        let mut records = split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        if let TraceEvent::RangeDescriptor { generation, .. } = &mut records[1].event {
            *generation = 1;
        }
        wrong.extend(&records);
        let verdict = wrong.verdict().unwrap_err();
        assert!(verdict.contains("is what the split leaves"), "{verdict}");
    }

    // --- Check 7's restatement clause and check 8 (D-107) ---

    /// A replica's restatement of its log: what precedes its descriptor's.
    fn recovered(node: u64, range: u64, applied: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::RaftRecovered {
                server: node,
                range,
                term: 2,
                applied,
                last_index: applied,
                incarnation: 1,
                state: ananke_env::RecoveredAs::Neither,
            },
        )
    }

    /// A descriptor stated at `applied`: a restatement, or an install's change.
    fn stated(
        node: u64,
        range: u64,
        applied: u64,
        start: &[u8],
        end: &[u8],
        generation: u64,
    ) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeDescriptor {
                range,
                index: applied,
                applied,
                start: user_key(start),
                end: user_key(end),
                generation,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        )
    }

    /// Node `node`'s restatement, closing a start that drew the run [`run_of`] names.
    fn restated(node: u64, ranges: &[u64]) -> TraceRecord {
        restated_leaving(node, ranges, &[])
    }

    /// [`restated`], of a node that has left the ranges of `departed`, each at its generation.
    // D-211
    fn restated_leaving(node: u64, ranges: &[u64], departed: &[(u64, u64)]) -> TraceRecord {
        record(
            node,
            TraceEvent::RangesRestated {
                ranges: ranges.to_vec(),
                run: run_of(node),
                departed: departed.to_vec(),
            },
        )
    }

    fn crashed(node: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::NodeCrashed {
                node: NodeId::new(u32::try_from(node).expect("small")),
            },
        )
    }

    /// The split of range 2 `[a, z)` at index 9 into `[a, m)` and right half 6 `[m,
    /// z)`, on nodes 1 and 2, each having restated range 2 at its bootstrap first.
    fn a_split_applied() -> Vec<TraceRecord> {
        let mut starts = Vec::new();
        for node in [1, 2] {
            starts.push(recovered(node, 2, 0));
            starts.push(stated(node, 2, 0, b"a", b"z", 1));
            starts.push(restated(node, &[2]));
        }
        let mut records = before_a_split_after(starts);
        records.extend(split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        records.extend(split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        records
    }

    #[test]
    fn a_restatement_must_agree_with_the_descriptor_in_force_at_its_applied_index() {
        let mut checker = Checker::new(true);
        checker.extend(&a_split_applied());
        // Node 1 restarts at applied 12, past the split: P's shrunk descriptor, and R.
        checker.push(&crashed(1));
        checker.push(&recovered(1, 2, 12));
        checker.push(&stated(1, 2, 12, b"a", b"m", 2));
        checker.push(&recovered(1, 6, 12));
        checker.push(&stated(1, 6, 12, b"m", b"z", 2));
        checker.push(&restated(1, &[2, 6]));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        // A restatement below the split states P's first value, and agrees.
        checker.push(&crashed(2));
        checker.push(&recovered(2, 2, 5));
        checker.push(&stated(2, 2, 5, b"a", b"z", 1));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        // A node that restarts past the split with P's old descriptor holds a
        // descriptor its applied index cannot hold: check 7's restatement clause.
        let mut stale = checker.clone();
        stale.push(&crashed(2));
        stale.push(&recovered(2, 2, 12));
        stale.push(&stated(2, 2, 12, b"a", b"z", 1));
        let why = stale.verdict().unwrap_err();
        assert!(why.starts_with("descriptor agreement:"), "{why}");
        assert!(why.contains("restated at index 12"), "{why}");
        // Read as a value an apply put, the same record would have passed: it is the
        // first value traced at index 12, which a restatement must never be.
        assert_eq!(
            stale.descriptors().at(2, 12).map(|held| held.generation),
            Some(2),
            "a restatement put no value of its own"
        );
    }

    #[test]
    fn a_restatement_ahead_of_the_map_waits_for_the_change_it_holds() {
        // Node 2 states P's post-split descriptor at 12 before any replica traced the
        // split (a crash between the split's batch and its trace): it waits.
        let mut early = Checker::new(true);
        early.extend(&before_a_split());
        early.push(&recovered(2, 2, 12));
        early.push(&stated(2, 2, 12, b"a", b"m", 2));
        assert!(early.verdict().is_ok(), "{:?}", early.verdict());
        // The split then traced at 9 is the change it held.
        let mut agreed = early.clone();
        agreed.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(agreed.verdict().is_ok(), "{:?}", agreed.verdict());
        // Traced at 15, past the restatement's 12, it is a generation the replica
        // could not hold at 12.
        let mut late = early.clone();
        late.extend(&split_records(1, 2, 15, 2, b"m", b"a", b"z", 1, 6));
        let why = late.verdict().unwrap_err();
        assert!(why.contains("took only at index 15"), "{why}");
        // A restatement that agreed with the map is judged again by a change traced
        // later at or below its index.
        let mut later = Checker::new(true);
        later.extend(&before_a_split());
        later.push(&recovered(2, 2, 12));
        later.push(&stated(2, 2, 12, b"a", b"z", 1));
        assert!(later.verdict().is_ok(), "{:?}", later.verdict());
        later.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let why = later.verdict().unwrap_err();
        assert!(why.contains("restated at index 12"), "{why}");
    }

    /// Two statements that one value makes wrong: the clause names the one traced first, whichever
    /// was made at the lower index.
    // D-248
    #[test]
    fn of_two_statements_that_a_value_makes_wrong_the_first_traced_is_named() {
        for (first, second) in [((2, 12), (3, 11)), ((3, 11), (2, 12))] {
            let mut checker = Checker::new(true);
            checker.extend(&before_a_split());
            for (node, at) in [first, second] {
                checker.push(&recovered(node, 2, at));
                checker.push(&stated(node, 2, at, b"a", b"z", 1));
            }
            assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
            checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
            let (node, at) = first;
            let named =
                format!("node Some({node})'s replica of range 2 was restated at index {at} ");
            let why = checker.verdict().unwrap_err();
            assert!(why.contains(&named), "{why}");
        }
    }

    /// A statement ahead of the map goes on waiting when a value that is not of its generation is
    /// put under it, and is wrong once the range takes its generation past its index.
    // D-248
    #[test]
    fn a_statement_ahead_of_a_value_put_under_it_still_waits_for_its_generation() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.push(&recovered(2, 2, 12));
        checker.push(&stated(2, 2, 12, b"a", b"g", 3));
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        checker.extend(&split_records(1, 2, 15, 2, b"g", b"a", b"m", 2, 7));
        let why = checker.verdict().unwrap_err();
        assert!(why.contains("took only at index 15"), "{why}");
    }

    /// A value traced later is asked of a statement made at its very index.
    // D-248
    #[test]
    fn a_statement_at_the_very_index_of_a_later_value_is_judged_by_it() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.push(&recovered(2, 2, 9));
        checker.push(&stated(2, 2, 9, b"a", b"z", 1));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let why = checker.verdict().unwrap_err();
        assert!(why.contains("restated at index 9 "), "{why}");
    }

    /// A statement that had no value under it when it was made, and is ahead of the first one that
    /// lands there, waits for its generation as any other does.
    // D-248
    #[test]
    fn a_statement_ahead_of_the_first_value_under_it_waits_for_its_generation() {
        let mut descriptors = Descriptors::default();
        let mut push = |records: &[TraceRecord]| {
            for record in records {
                descriptors.push(record);
            }
            descriptors.verdict()
        };
        assert_eq!(push(&before_a_split()), Ok(()));
        let made = [recovered(2, 6, 12), stated(2, 6, 12, b"m", b"t", 3)];
        assert_eq!(push(&made), Ok(()));
        let lands = split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        assert_eq!(push(&lands), Ok(()));
        let why = push(&split_records(1, 6, 15, 2, b"t", b"m", b"z", 2, 7)).unwrap_err();
        assert!(why.contains("took only at index 15"), "{why}");
    }

    #[test]
    fn an_install_that_changes_an_initialised_replica_is_a_statement_at_its_last_index() {
        let mut checker = Checker::new(true);
        checker.extend(&a_split_applied());
        // Node 3 held P before the split and is installed P's snapshot at 20.
        checker.push(&recovered(3, 2, 0));
        checker.push(&stated(3, 2, 0, b"a", b"z", 1));
        checker.push(&restated(3, &[2]));
        checker.push(&recovered(3, 2, 20));
        checker.push(&stated(3, 2, 20, b"a", b"m", 2));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        let mut wrong = checker.clone();
        wrong.push(&recovered(3, 2, 21));
        wrong.push(&stated(3, 2, 21, b"a", b"z", 1));
        let why = wrong.verdict().unwrap_err();
        assert!(why.contains("installed at index 21"), "{why}");
    }

    /// #166's review (B1): node 1 crashes after a durable split of range 2 at 9 and
    /// restates both halves at 12 — the right half 6 over a wrong span `[m, y)` —
    /// before any replica has traced the split, and node 2 applies it after.
    fn a_wrong_right_half_restated_before_its_split_is_traced()
    -> (Vec<TraceRecord>, Vec<TraceRecord>) {
        let mut before = Vec::new();
        for node in [1, 2, 3] {
            before.push(created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        }
        let restatement = vec![
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"y", 2),
            restated(1, &[2, 6]),
        ];
        let split = split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        let statement_first = before
            .iter()
            .chain(&restatement)
            .chain(&split)
            .cloned()
            .collect();
        let split_first = before
            .iter()
            .chain(&split)
            .chain(&restatement)
            .cloned()
            .collect();
        (statement_first, split_first)
    }

    #[test]
    fn a_statement_traced_before_any_value_of_its_range_is_judged_when_one_lands() {
        let (statement_first, split_first) =
            a_wrong_right_half_restated_before_its_split_is_traced();
        for (order, records) in [
            ("statement first", statement_first),
            ("split first", split_first),
        ] {
            let mut descriptors = Descriptors::default();
            for record in &records {
                descriptors.push(record);
            }
            let why = descriptors
                .verdict()
                .expect_err("the wrong right half is caught in either order");
            assert!(
                why.starts_with(
                    "descriptor agreement: node Some(1)'s replica of range 6 was \
                     restated at index 12"
                ),
                "{order}: {why}"
            );
            // The map holds the creation's value and never the statement's, so check 16
            // reads the right half's true span as the first at its generation.
            assert_eq!(
                descriptors
                    .first_at_generation(6, 2)
                    .map(|held| (held.start.clone(), held.end.clone())),
                Some((user_key(b"m"), user_key(b"z"))),
                "{order}"
            );
            assert_eq!(
                descriptors.at(6, 12).map(|held| held.end.clone()),
                Some(user_key(b"z")),
                "{order}: a statement put no value of its own"
            );
        }
    }

    #[test]
    fn a_statement_with_no_value_under_it_waits_and_agrees_when_the_right_one_lands() {
        // The same crash, the right half restated with its true span: it waits, and the
        // creation traced after it is the value it agrees with.
        let mut records = Vec::new();
        for node in [1, 2, 3] {
            records.push(created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        }
        records.extend([
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ]);
        let mut descriptors = Descriptors::default();
        for record in &records {
            descriptors.push(record);
        }
        assert!(descriptors.verdict().is_ok(), "{:?}", descriptors.verdict());
        assert!(
            descriptors.at(6, 12).is_none(),
            "a statement with no value under it is no value of the map"
        );
        for record in &split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6) {
            descriptors.push(record);
        }
        assert!(descriptors.verdict().is_ok(), "{:?}", descriptors.verdict());
    }

    #[test]
    fn two_spans_of_one_node_that_overlap_are_caught_by_check_8() {
        let mut owners = OneOwnerPerKey::default();
        // A split in §8's fixed order: P shrinks before R is created.
        for record in &a_split_applied() {
            owners.push(record);
        }
        assert!(owners.verdict().is_ok(), "{:?}", owners.verdict());
        // The same ranges on another node, R created before P shrinks: P's old span
        // covers R's.
        let mut overlapping = OneOwnerPerKey::default();
        overlapping.push(&created(3, 2, b"a", b"z", 1, &[1, 2, 3]));
        overlapping.push(&created(3, 6, b"m", b"z", 2, &[1, 2, 3]));
        let why = overlapping.overlap_verdict().unwrap_err();
        assert!(why.starts_with("one owner per key:"), "{why}");
        assert!(why.contains("node 3's replica of range 6"), "{why}");
        // One node's span never meets another node's.
        let mut apart = OneOwnerPerKey::default();
        apart.push(&created(3, 2, b"a", b"z", 1, &[1, 2, 3]));
        apart.push(&created(4, 6, b"m", b"z", 2, &[1, 2, 3]));
        assert!(apart.verdict().is_ok(), "{:?}", apart.verdict());
    }

    /// An engine's install, as `SpanInstalled` traces it: `spans` are read, and that it puts a
    /// table in.
    // D-128
    fn switched(node: u64, spans: Vec<(Bytes, Bytes)>) -> TraceRecord {
        let mut switch = deleted(node, spans);
        if let TraceEvent::SpanInstalled { added, .. } = &mut switch.event {
            added.push((8, Bytes::new(), Bytes::new()));
        }
        switch
    }

    /// The engine's deletion of `spans`, which puts nothing in their place.
    // D-167
    fn deleted(node: u64, spans: Vec<(Bytes, Bytes)>) -> TraceRecord {
        record(
            node,
            TraceEvent::SpanInstalled {
                manifest: 9,
                spans,
                seq: 9,
                removed: Vec::new(),
                rewritten: Vec::new(),
                added: Vec::new(),
                repair: None,
            },
        )
    }

    /// An engine's install that puts in a repair and no table, as a split's step does on a node
    /// without a vote.
    // D-167
    fn repaired(node: u64, spans: Vec<(Bytes, Bytes)>) -> TraceRecord {
        let mut switch = deleted(node, spans);
        if let TraceEvent::SpanInstalled { repair, .. } = &mut switch.event {
            *repair = Some((10, 8, Bytes::new(), Bytes::new()));
        }
        switch
    }

    /// `range`'s Raft interval, as a span of an install.
    // D-128
    fn raft_span(range: u64) -> (Bytes, Bytes) {
        let span = ananke_raft::store::KeyPrefix::group(range).span();
        (span.start, span.end)
    }

    /// A key span of an install.
    // D-128
    fn keys(start: &[u8], end: &[u8]) -> (Bytes, Bytes) {
        (user_key(start), user_key(end))
    }

    /// Check 8's install clause, on its shapes (D-128). Node 3 holds right half 6
    /// over `[m, z)` and has no descriptor of range 2, a re-seeded user range: an install
    /// of range 2 that replaces configuration's `[a, z)` is the data loss, with the
    /// overlap clause green, since no descriptor of 2 is traced and the descriptor it
    /// would trace, `[a, m)`, overlaps nothing. The snapshot's own span is not; nor is the
    /// install of the same span on another node, one on a node whose spans a crash or a
    /// refusal forgot, a range replacing its own span, nor a split's non-voter's step,
    /// whose spans are one-key spans of P's Raft state and the right span.
    // D-128
    #[test]
    fn check_8s_install_clause_sees_a_switch_that_replaces_another_replicas_keys() {
        let held = created(3, 6, b"m", b"z", 2, &[1, 2, 3]);
        let wide = vec![raft_span(2), keys(b"a", b"z")];
        let mut caught = OneOwnerPerKey::default();
        caught.push(&held);
        caught.push(&switched(3, wide.clone()));
        let why = caught.install_verdict().unwrap_err();
        assert!(why.starts_with("one owner per key:"), "{why}");
        assert!(why.contains("on node 3"), "{why}");
        assert!(why.contains("its replica of range 6"), "{why}");
        assert_eq!(caught.overlap_verdict(), Ok(()));
        // Latched: a later switch that overlaps again keeps the first words.
        caught.push(&switched(3, vec![raft_span(4), keys(b"n", b"o")]));
        assert_eq!(caught.install_verdict(), Err(why));

        let one = |events: Vec<TraceRecord>| {
            let mut owners = OneOwnerPerKey::default();
            for event in &events {
                owners.push(event);
            }
            owners.install_verdict()
        };
        // The snapshot's own span.
        assert_eq!(
            one(vec![
                held.clone(),
                switched(3, vec![raft_span(2), keys(b"a", b"m")]),
            ]),
            Ok(())
        );
        // Another node's.
        assert_eq!(one(vec![held.clone(), switched(4, wide.clone())]), Ok(()));
        // Forgotten by a crash, and by a refusal.
        let crashed = record(
            3,
            TraceEvent::NodeCrashed {
                node: NodeId::new(3),
            },
        );
        assert_eq!(
            one(vec![held.clone(), crashed, switched(3, wide.clone())]),
            Ok(())
        );
        let refused = record(
            3,
            TraceEvent::RaftRefused {
                server: 3,
                reason: "lost".to_owned(),
            },
        );
        assert_eq!(
            one(vec![held.clone(), refused, switched(3, wide.clone())]),
            Ok(())
        );
        // A range's own span, however wide: P's post-split snapshot onto a lagging P.
        assert_eq!(
            one(vec![
                created(3, 2, b"a", b"z", 1, &[1, 2, 3]),
                switched(3, wide),
            ]),
            Ok(())
        );
        // A split's non-voter's step: P's Raft keys, one key each, and the right span.
        let prefix = ananke_raft::store::KeyPrefix::group(2);
        let one_key = |key: Bytes| {
            let mut past = key.to_vec();
            past.push(0);
            (key, Bytes::from(past))
        };
        assert_eq!(
            one(vec![
                created(3, 2, b"a", b"z", 1, &[1, 2, 3]),
                switched(
                    3,
                    vec![
                        one_key(prefix.descriptor_key()),
                        one_key(prefix.key(9, b"applied")),
                        keys(b"m", b"z"),
                    ]
                ),
            ]),
            Ok(())
        );
    }

    /// Check 8's install clause, of a right half whose split the trace has after the switch that
    /// removed its keys (D-220): route 4 of #225. Node 3 holds range 2 over `[a, z)`. An install
    /// of range 2 replaces that span while the node applies the range's split at 9, which makes 6
    /// over `[m, z)` there.
    ///
    /// The snapshot is of after the split where it ends at 9 or past it. It brought no key of 6,
    /// so 6 has lost its keys, whether the split is traced before the install's read-back or
    /// after it. A snapshot that ends below 9 brought them. A switch that replaced `[a, m)` alone
    /// removed none. Another node's install is no matter of node 3's, nor is one of a range that
    /// 6 does not come of. A replica of range 2 that came after the one that was installed owes
    /// nothing to that install: after a crash, a removal or a refusal.
    // D-220
    #[test]
    fn check_8s_install_clause_names_a_right_half_that_is_traced_after_its_switch() {
        let wide = || switched(3, vec![raft_span(2), keys(b"a", b"z")]);
        let split = |on, parent| split_records(on, parent, 9, 2, b"m", b"a", b"z", 1, 6);
        let verdict = |after: Vec<Vec<TraceRecord>>| -> Result<(), String> {
            let mut records = vec![
                recovered(3, 2, 0),
                stated(3, 2, 0, b"a", b"z", 1),
                restated(3, &[2]),
            ];
            records.extend(after.into_iter().flatten());
            folded_owners(&records).install_verdict()
        };
        let read_back = |at| vec![snapshot_installed(3, 2, at)];
        // Not known before the read-back has said where the snapshot ends.
        assert_eq!(verdict(vec![vec![wide()], split(3, 2)]), Ok(()));
        for at in [9, 12] {
            for after in [
                vec![vec![wide()], split(3, 2), read_back(at)],
                vec![vec![wide()], read_back(at), split(3, 2)],
            ] {
                let why = verdict(after).expect_err("range 6 has lost its keys");
                assert!(why.starts_with("one owner per key:"), "{why}");
                assert!(why.contains("an install of range 2 on node 3"), "{why}");
                assert!(why.contains("its replica of range 6"), "{why}");
                assert!(why.contains(&format!("at index {at}")), "{why}");
            }
        }
        let none = [
            vec![vec![wide()], split(3, 2), read_back(8)],
            vec![vec![wide()], read_back(8), split(3, 2)],
            vec![
                vec![switched(3, vec![raft_span(2), keys(b"a", b"m")])],
                split(3, 2),
                read_back(12),
            ],
            vec![vec![wide()], split(1, 2), read_back(12)],
            vec![vec![wide()], split(3, 4), read_back(12)],
            // The first install brought the keys of 6. The last one counts, and it came once the
            // split had narrowed range 2, whose trace is late.
            vec![
                vec![wide()],
                read_back(8),
                vec![switched(3, vec![raft_span(2), keys(b"a", b"m")])],
                read_back(12),
                split(3, 2),
            ],
        ];
        for (at, after) in none.into_iter().enumerate() {
            assert_eq!(verdict(after), Ok(()), "case {at}");
        }
        // Range 2 again from below the split, by a later replica of it.
        let removed = record(
            3,
            TraceEvent::RangeRemoved {
                range: 2,
                generation: 2,
                incarnation: 1,
                cause: ananke_env::RangeRemovedCause::Collected,
                kept: None,
            },
        );
        let refused = record(
            3,
            TraceEvent::RaftRefused {
                server: 3,
                reason: "lost".to_owned(),
            },
        );
        for between in [crashed(3), removed, refused] {
            let again = vec![
                between,
                recovered(3, 2, 8),
                stated(3, 2, 8, b"a", b"z", 1),
                restated(3, &[2]),
            ];
            let what = format!("{:?}", again[0].event);
            assert_eq!(
                verdict(vec![vec![wide()], read_back(12), again, split(3, 2)]),
                Ok(()),
                "{what}"
            );
        }
    }

    /// The clause in the checker (D-128): it stops a run, after the overlap
    /// clause, so a run in which both hold names the overlap clause as before.
    // D-128
    #[test]
    fn check_8s_install_clause_is_asked_after_its_overlap_clause() {
        let wide = vec![raft_span(2), keys(b"a", b"z")];
        let mut alone = Checker::new(true);
        alone.push(&created(3, 6, b"m", b"z", 2, &[1, 2, 3]));
        alone.push(&switched(3, wide.clone()));
        let words = alone.verdict_of(Fold::InstallSpan).unwrap_err();
        assert!(words.starts_with(Fold::InstallSpan.words()), "{words}");
        assert_eq!(alone.verdict(), Err(words.clone()));
        for (fold, verdict) in alone.verdicts() {
            if fold != Fold::InstallSpan {
                assert_eq!(verdict, Ok(()), "{fold}");
            }
        }
        // `SnapshotOverlapsReplica`'s shape: the switch and then the creation that overlaps.
        let mut both = Checker::new(true);
        both.push(&created(3, 2, b"a", b"z", 1, &[1, 2, 3]));
        both.push(&switched(3, vec![raft_span(6), keys(b"m", b"z")]));
        both.push(&created(3, 6, b"m", b"z", 2, &[1, 2, 3]));
        let overlap = both.verdict_of(Fold::Overlap).unwrap_err();
        assert!(both.verdict_of(Fold::InstallSpan).is_err());
        assert_eq!(both.verdict(), Err(overlap));
        assert_eq!(
            Fold::InstallSpan.to_string(),
            "check 8 (one owner per key, the install clause)"
        );
    }

    /// An install's creation of `range` over `[start, end)` on `node`, at the snapshot's
    /// last index `floor`: a placeholder's install, or a re-seed's.
    // D-116
    fn installed_as_created(
        node: u64,
        range: u64,
        floor: u64,
        start: &[u8],
        end: &[u8],
        generation: u64,
    ) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                parent: None,
                start: user_key(start),
                end: user_key(end),
                generation,
                voters: vec![1, 2, 3],
                floor_index: floor,
                floor_term: 2,
                incarnation: 7,
            },
        )
    }

    /// Check 8's created-twice clause (D-116): a `RangeCreated` of a range its
    /// node already holds initialised is a violation whichever creation came first —
    /// seed 219's split and then an install, SHARD.md §5's install and then a split's
    /// apply — and is no violation where the node let the range go between: a
    /// `RangeRemoved`, a crash before the range was restated, a refusal. The overlap
    /// clause sees none of the first, where the second creation has the first's span.
    // D-116
    #[test]
    fn a_replica_created_twice_on_one_node_is_caught_by_check_8_whatever_made_either() {
        // Seed 219's order: node 1's apply of the split creates 6, and an install that
        // passed its check before the apply creates 6 again.
        let mut owners = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            owners.push(record);
        }
        assert!(owners.verdict().is_ok(), "{:?}", owners.verdict());
        owners.push(&installed_as_created(1, 6, 10, b"m", b"z", 2));
        let why = owners.created_twice_verdict().unwrap_err();
        assert!(why.starts_with(Fold::CreatedTwice.words()), "{why}");
        assert!(
            why.contains(
                "node 1 traced a `RangeCreated { cause: snapshot }` of range 6 at floor index \
                 10 while it holds range 6 initialised, created by a split at floor index 9"
            ),
            "{why}"
        );
        assert_eq!(owners.overlap_verdict(), Ok(()), "one range, one span");
        assert_eq!(owners.verdict(), Err(why.clone()));
        // Latched: a third creation does not move it.
        owners.push(&installed_as_created(2, 6, 11, b"m", b"z", 2));
        assert_eq!(owners.created_twice_verdict(), Err(why));
        // §5's order: node 3's P is lagging below the split, R's install goes in over
        // it (the overlap clause), and its apply of the split creates R again.
        let mut lagging = OneOwnerPerKey::default();
        lagging.push(&created(3, 2, b"a", b"z", 1, &[1, 2, 3]));
        lagging.push(&installed_as_created(3, 6, 12, b"m", b"z", 2));
        assert!(lagging.overlap_verdict().is_err());
        assert_eq!(lagging.created_twice_verdict(), Ok(()));
        for record in &split_records(3, 2, 9, 2, b"m", b"a", b"z", 1, 6) {
            lagging.push(record);
        }
        let why = lagging.created_twice_verdict().unwrap_err();
        assert!(
            why.contains(
                "`RangeCreated { cause: split }` of range 6 at floor index 9 while it holds \
                 range 6 initialised, created by a snapshot at floor index 12"
            ),
            "{why}"
        );
        // A restatement after a crash holds the range as its creation did.
        let mut restarted = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            restarted.push(record);
        }
        for record in [
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ] {
            restarted.push(&record);
        }
        restarted.push(&installed_as_created(1, 6, 14, b"m", b"z", 2));
        let why = restarted.created_twice_verdict().unwrap_err();
        assert!(why.contains("stated at applied index 12"), "{why}");
        // Let go between, it is no violation: removed, ...
        let mut removed = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            removed.push(record);
        }
        removed.push(&record(
            1,
            TraceEvent::RangeRemoved {
                range: 6,
                generation: 2,
                incarnation: 5,
                cause: ananke_env::RangeRemovedCause::Collected,
                kept: None,
            },
        ));
        removed.push(&installed_as_created(1, 6, 14, b"m", b"z", 2));
        assert!(removed.verdict().is_ok(), "{:?}", removed.verdict());
        // ... a crash after which the node restated no R: it holds what it restates
        // (a voter of the split that restates no R is the right half's clause's) ...
        let mut lost = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            lost.push(record);
        }
        for record in [
            crashed(2),
            recovered(2, 2, 8),
            stated(2, 2, 8, b"a", b"z", 1),
            restated(2, &[2]),
        ] {
            lost.push(&record);
        }
        for record in &split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6) {
            lost.push(record);
        }
        assert_eq!(lost.created_twice_verdict(), Ok(()));
        // ... or a refused node's re-seed, whose install creates what the engine it
        // refused held. A refusal ends the holding on its own, as it ends check 8's
        // spans: on this tree it is traced only at a restart, after the crash that
        // already ended it.
        let mut refused = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            refused.push(record);
        }
        for record in [
            record(
                2,
                TraceEvent::RaftRefused {
                    server: 2,
                    reason: "lost".into(),
                },
            ),
            restated(2, &[]),
            installed_as_created(2, 2, 20, b"a", b"m", 2),
            installed_as_created(2, 6, 20, b"m", b"z", 2),
        ] {
            refused.push(&record);
        }
        assert_eq!(refused.created_twice_verdict(), Ok(()));
        // Another node's creation is that node's.
        let mut apart = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            apart.push(record);
        }
        apart.push(&installed_as_created(3, 6, 14, b"m", b"z", 2));
        assert!(apart.verdict().is_ok(), "{:?}", apart.verdict());
    }

    /// A split on a node that holds its right half already is counted, and where its apply
    /// makes nothing no clause is broken (D-214). Node 3 starts with neither half and gets R by
    /// an install at 12. Then its parent's log brings it to the split at 9. The statement of R at
    /// a restart in between counts as its creation does. An apply that makes R again is counted
    /// too, and is the created-twice clause's. A split that finds no R is not counted.
    // D-214
    #[test]
    fn a_split_beside_its_right_half_is_counted_and_breaks_no_clause() {
        let after = |of_node_3: &[&[TraceRecord]]| {
            let mut records = a_split_applied();
            records.extend(of_node_3.concat());
            folded_owners(&records)
        };
        let installed = [
            restated(3, &[]),
            installed_as_created(3, 6, 12, b"m", b"z", 2),
        ];
        let started_again = [
            crashed(3),
            recovered(3, 6, 12),
            stated(3, 6, 12, b"m", b"z", 2),
            restated(3, &[6]),
        ];
        let (leaves_it, makes_it) = (a_split_on(3, false), a_split_on(3, true));
        for before in [
            vec![&installed[..]],
            vec![&installed[..], &started_again[..]],
        ] {
            let left = after(&[&before[..], &[&leaves_it[..]]].concat());
            assert_eq!(left.splits_beside_their_right_half(), 1);
            assert_eq!(left.verdict(), Ok(()));
            let made = after(&[&before[..], &[&makes_it[..]]].concat());
            assert_eq!(made.splits_beside_their_right_half(), 1);
            assert!(made.created_twice_verdict().is_err());
        }
        let alone = after(&[&makes_it[..]]);
        assert_eq!(alone.splits_beside_their_right_half(), 0);
        assert_eq!(alone.verdict(), Ok(()));
    }

    /// A voter that applies a split beside a part of its right half makes no right half, and
    /// is an installed voter from that apply (D-214). Range 6 split at 14 into 7 at `t`, and 7
    /// at 22 into 8 at `w`. Node 3 lost its store and was given 7 at 18, or 8 at 30, by an
    /// install. Then range 2's log brings it to the split at 9. No clause is broken, the split is
    /// counted, and the node waits for 6 from its apply on. A start without 6 is excused. When
    /// 6 has come the wait ends, and a start without it is caught. Where a crash cuts the apply
    /// from the trace, the start past the split owes no 6 either, and nor does the next.
    ///
    /// Where node 3 holds no range at all, or range 5, which is no part of 6, it owes 6 as
    /// before: at its apply, and at its start.
    // D-214
    #[test]
    fn a_voter_that_applies_a_split_beside_a_part_of_its_right_half_waits_for_it() {
        /// A range on node 3: its id, its applied index, its span and its generation.
        type Here = (u64, u64, &'static [u8], &'static [u8], u64);
        // Node 3 on an empty store, and `other` installed there.
        let given = |other: Option<Here>| {
            let mut records = three_voters();
            records.extend([a_split_on(1, true), a_split_on(2, true)].concat());
            for node in [1, 2] {
                records.extend(split_records(node, 6, 14, 2, b"t", b"m", b"z", 2, 7));
                records.extend(split_records(node, 7, 22, 2, b"w", b"t", b"z", 3, 8));
            }
            records.extend([crashed(3), refused(3), restated(3, &[])]);
            records.extend(other.map(|(range, at, start, end, generation)| {
                installed_as_created(3, range, at, start, end, generation)
            }));
            records
        };
        let applies = || {
            let applied = a_split_on(3, false);
            applied.into_iter().map(|record| at_ms(300, record))
        };
        // A start of node 3 on range 2 at `at`, and on `other`.
        let starts = |at: u64, other: Option<Here>| {
            let mut records = vec![
                crashed(3),
                recovered(3, 2, at),
                stated(3, 2, at, b"a", b"m", 2),
            ];
            let mut held = vec![2];
            if let Some((range, at, start, end, generation)) = other {
                records.push(recovered(3, range, at));
                records.push(stated(3, range, at, start, end, generation));
                held.push(range);
            }
            records.push(restated(3, &held));
            records
        };
        let waits = InstalledVoter {
            node: 3,
            parent: 2,
            index: 9,
            right: 6,
            installed_at: 9,
            since: Instant::from_nanos(300_000_000),
            ended: None,
        };
        let excused = Excused {
            node: 3,
            parent: 2,
            index: 9,
            right: 6,
            held: false,
        };
        let parts: [Here; 2] = [(7, 18, b"t", b"z", 3), (8, 30, b"w", b"z", 4)];
        for part in parts {
            let (range, part) = (part.0, Some(part));
            let there = given(part);
            let mut applied = [there.clone(), applies().collect()].concat();
            for (more, excuses) in [
                (Vec::new(), vec![]),
                (starts(9, part), vec![excused]),
                (starts(12, part), vec![excused, excused]),
            ] {
                applied.extend(more);
                let owners = folded_owners(&applied);
                assert_eq!(owners.verdict(), Ok(()), "{range}");
                assert_eq!(owners.right_half_verdict(), Ok(()), "{range}");
                assert_eq!(owners.splits_beside_their_right_half(), 1, "{range}");
                assert_eq!(
                    owners.installed_voters(),
                    std::slice::from_ref(&waits),
                    "{range}"
                );
                assert_eq!(owners.excused(), excuses, "{range}");
            }
            applied.push(at_ms(700, installed_as_created(3, 6, 16, b"m", b"t", 3)));
            let ended = Some((Instant::from_nanos(700_000_000), WaitEnded::Created));
            assert_eq!(folded_owners(&applied).installed_voters()[0].ended, ended);
            applied.extend(starts(12, part));
            let why = right_half_verdict_of(&applied).unwrap_err();
            assert!(why.contains(NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF), "{why}");

            let mut cut = there;
            for at in [9, 12] {
                cut.extend(starts(at, part));
                let owners = folded_owners(&cut);
                assert_eq!(owners.right_half_verdict(), Ok(()), "{range}, at {at}");
                assert_eq!(owners.installed_voters(), [], "{range}, at {at}");
                assert_eq!(owners.excused(), [], "{range}, at {at}");
            }
        }
        let unrelated: Here = (5, 30, b"z", b"zz", 4);
        for other in [None, Some(unrelated)] {
            let there = given(other);
            for (after, at) in [
                (applies().collect(), "at its apply of 9"),
                (starts(9, other), "at its restatement"),
            ] {
                let owners = folded_owners(&[there.clone(), after].concat());
                let why = owners.right_half_verdict().unwrap_err();
                let lacks = format!("{at} it holds no replica of the right half 6");
                assert!(why.contains(&lacks), "{other:?}: {why}");
                assert_eq!(owners.splits_beside_their_right_half(), 0);
            }
        }
    }

    /// The created-twice clause in the checker (D-116): asked last, after the
    /// overlap clause, so a split whose right half's id another split took first — every
    /// voter holding that id creates it again, `IdBlockResumed`'s shape — is check 18's
    /// in the checker's verdict, as before the clause, and the clause's in its own.
    // D-116
    #[test]
    fn check_8s_created_twice_clause_is_asked_last_and_a_reused_id_stays_check_18s() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        checker.verdict().unwrap();
        // Range 2, now `[a, m)`, splits again at `f` and names 6 again.
        checker.extend(&split_records(1, 2, 12, 2, b"f", b"a", b"m", 2, 6));
        let eighteen = checker.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            eighteen.contains("which a creation or a split had named before it"),
            "{eighteen}"
        );
        let twice = checker.verdict_of(Fold::CreatedTwice).unwrap_err();
        assert!(twice.starts_with(Fold::CreatedTwice.words()), "{twice}");
        assert!(
            twice.contains("of range 6 at floor index 12 while it holds range 6"),
            "{twice}"
        );
        assert_eq!(checker.verdict(), Err(eighteen));
        // Alone, it stops a run.
        let mut alone = Checker::new(true);
        alone.extend(&a_split_applied());
        alone.push(&installed_as_created(1, 6, 10, b"m", b"z", 2));
        let words = alone.verdict_of(Fold::CreatedTwice).unwrap_err();
        assert_eq!(alone.verdict(), Err(words));
        assert_eq!(
            Fold::CreatedTwice.to_string(),
            "check 8 (one owner per key, the created-twice clause)"
        );
    }

    #[test]
    fn a_voter_that_applied_a_split_restates_its_right_half_or_check_8_says_so() {
        let mut owners = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            owners.push(record);
        }
        // Node 1 restarts and restates both halves.
        for record in [
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ] {
            owners.push(&record);
        }
        assert!(owners.verdict().is_ok(), "{:?}", owners.verdict());
        // Node 2 restarts without its right half: the restart that does not reopen
        // a right half (D-100's second finding).
        let mut lost = owners.clone();
        for record in [
            crashed(2),
            recovered(2, 2, 12),
            stated(2, 2, 12, b"a", b"m", 2),
            restated(2, &[2]),
        ] {
            lost.push(&record);
        }
        let why = lost.right_half_verdict().unwrap_err();
        assert!(
            why.contains("at its restatement it holds no replica of the right half 6"),
            "{why}"
        );
        // A refused node owes nothing until it applies the split again.
        let mut refused = owners.clone();
        for record in [
            crashed(2),
            record(
                2,
                TraceEvent::RaftRefused {
                    server: 2,
                    reason: "lost".into(),
                },
            ),
            restated(2, &[]),
        ] {
            refused.push(&record);
        }
        assert!(refused.verdict().is_ok(), "{:?}", refused.verdict());
        // A node that restates P past the split, a voter there, with no install of P at
        // or past it since its refusal owes R: P reached the split by an apply whose
        // trace is not there, the crash between a split's durable batch and its trace.
        // Under reading R that is the only restatement that owes it (PROPOSED D-141).
        let mut untraced = refused.clone();
        for record in [
            recovered(2, 2, 20),
            stated(2, 2, 20, b"a", b"m", 2),
            crashed(2),
            recovered(2, 2, 20),
            stated(2, 2, 20, b"a", b"m", 2),
            restated(2, &[2]),
        ] {
            untraced.push(&record);
        }
        let why = untraced.right_half_verdict().unwrap_err();
        assert!(why.contains("right half 6"), "{why}");
        // The same node installed P at 20 after its refusal, its switch read back outside
        // a restatement, owes no R at the restatement after its restart: it is an
        // installed voter instead, still waiting (PROPOSED D-141).
        let mut installed = refused.clone();
        for record in [
            switched(2, vec![raft_span(2), keys(b"a", b"m")]),
            snapshot_installed(2, 2, 20),
            stated(2, 2, 20, b"a", b"m", 2),
            crashed(2),
            recovered(2, 2, 20),
            stated(2, 2, 20, b"a", b"m", 2),
            restated(2, &[2]),
        ] {
            installed.push(&record);
        }
        assert_eq!(installed.right_half_verdict(), Ok(()));
        assert_eq!(
            installed.excused(),
            [Excused {
                node: 2,
                parent: 2,
                index: 9,
                right: 6,
                held: false
            }]
        );
        assert_eq!(installed.installed_voters().len(), 1, "{installed:?}");
        assert_eq!(installed.installed_voters()[0].ended, None);
        // A node that is not a voter of P at the split owes no right half.
        let mut learner = OneOwnerPerKey::default();
        for record in &a_split_applied() {
            learner.push(record);
        }
        for record in [
            recovered(4, 2, 12),
            stated(4, 2, 12, b"a", b"m", 2),
            restated(4, &[2]),
        ] {
            learner.push(&record);
        }
        assert!(learner.verdict().is_ok(), "{:?}", learner.verdict());
    }

    /// An install's read-back on `node`: its replica of `range` at `last_index`, outside a
    /// restatement (PROPOSED D-141).
    // PROPOSED(D-141)
    fn snapshot_installed(node: u64, range: u64, last_index: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::RaftSnapshot {
                server: node,
                range,
                last_index,
                last_term: 1,
                taken: false,
            },
        )
    }

    /// `record` moved to `ms` milliseconds.
    // PROPOSED(D-141)
    fn at_ms(ms: u64, mut record: TraceRecord) -> TraceRecord {
        record.at = Instant::from_nanos(ms * 1_000_000);
        record.decided = record.at;
        record
    }

    /// Node 3, a voter of range 2 at its split at 9 that never applies it, beside the
    /// split as nodes 1 and 2 apply it: restated at its start, so what follows is outside
    /// a restatement.
    // PROPOSED(D-141)
    fn a_split_node_3_lags() -> Vec<TraceRecord> {
        let mut records = a_split_applied();
        records.push(recovered(3, 2, 0));
        records.push(stated(3, 2, 0, b"a", b"z", 1));
        records.push(restated(3, &[2]));
        records
    }

    /// The owner's reading R of D-107 (PROPOSED D-141): a voter whose P an install put past
    /// the split owes no R at its restatement, whether its switch was read back before its
    /// crash or the crash cut it, and is an installed voter from the switch until it
    /// creates R; an install below the split leaves a restatement past it owing R; a
    /// refusal ends the wait and forgets the install.
    // PROPOSED(D-141)
    #[test]
    fn a_voter_installed_past_a_split_is_an_installed_voter_and_owes_no_right_half_at_its_restart()
    {
        let fold = |records: &[TraceRecord]| {
            let mut owners = OneOwnerPerKey::default();
            for record in records {
                owners.push(record);
            }
            owners
        };
        let install = [
            at_ms(100, switched(3, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(3, 2, 12)),
            at_ms(101, stated(3, 2, 12, b"a", b"m", 2)),
        ];
        let restart = [
            at_ms(200, crashed(3)),
            at_ms(300, recovered(3, 2, 12)),
            at_ms(300, stated(3, 2, 12, b"a", b"m", 2)),
            at_ms(300, restated(3, &[2])),
        ];
        // Read back, then a restart without R: no violation, one installed voter waiting
        // from the switch, and the restatement excused without R.
        let mut records = a_split_node_3_lags();
        records.extend(install.clone());
        records.extend(restart.clone());
        let owners = fold(&records);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        let waiting = InstalledVoter {
            node: 3,
            parent: 2,
            index: 9,
            right: 6,
            installed_at: 12,
            since: Instant::from_nanos(100_000_000),
            ended: None,
        };
        assert_eq!(owners.installed_voters(), std::slice::from_ref(&waiting));
        assert_eq!(
            owners.excused(),
            [Excused {
                node: 3,
                parent: 2,
                index: 9,
                right: 6,
                held: false
            }]
        );
        // Its placeholder's install creates R: the wait ends there.
        records.push(at_ms(450, installed_as_created(3, 6, 12, b"m", b"z", 2)));
        let owners = fold(&records);
        assert_eq!(
            owners.installed_voters()[0].ended,
            Some((Instant::from_nanos(450_000_000), WaitEnded::Created))
        );
        // The crash cuts the switch before its read-back: the restatement states P at the
        // switch's index, the restatement owes nothing, and the wait opens at the switch.
        let mut cut = a_split_node_3_lags();
        cut.push(install[0].clone());
        cut.extend(restart.clone());
        let owners = fold(&cut);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.installed_voters(), std::slice::from_ref(&waiting));
        // A refusal ends the wait and forgets the install: the restatement after it, past
        // the split with no install since, owes R.
        let mut refused = a_split_node_3_lags();
        refused.extend(install.clone());
        refused.extend([
            at_ms(150, crashed(3)),
            at_ms(
                160,
                record(
                    3,
                    TraceEvent::RaftRefused {
                        server: 3,
                        reason: "lost".into(),
                    },
                ),
            ),
            at_ms(170, restated(3, &[])),
        ]);
        let owners = fold(&refused);
        assert_eq!(
            owners.installed_voters()[0].ended,
            Some((Instant::from_nanos(160_000_000), WaitEnded::Refused))
        );
        refused.extend(restart.clone());
        let why = fold(&refused).right_half_verdict().unwrap_err();
        assert!(
            why.contains("node 3 is a voter") && why.contains("at its restatement"),
            "{why}"
        );
        // An install below the split, then a restatement past it: the apply of the split
        // is not traced and the restated form owes R — `SplitNotAtomicWithDescriptor`'s
        // shape (SHARD.md §10).
        let mut below = a_split_node_3_lags();
        below.extend([
            at_ms(100, switched(3, vec![raft_span(2), keys(b"a", b"z")])),
            at_ms(101, snapshot_installed(3, 2, 8)),
        ]);
        below.extend(restart.clone());
        let owners = fold(&below);
        let why = owners.right_half_verdict().unwrap_err();
        assert!(
            why.contains("node 3 is a voter") && why.contains("at its restatement"),
            "{why}"
        );
        assert_eq!(owners.installed_voters(), []);
        // A restatement's own `RaftSnapshot` states the store's snapshot and is no install.
        let mut stated_only = a_split_node_3_lags();
        stated_only.extend([
            at_ms(200, crashed(3)),
            at_ms(300, recovered(3, 2, 12)),
            at_ms(300, snapshot_installed(3, 2, 12)),
            at_ms(300, stated(3, 2, 12, b"a", b"m", 2)),
            at_ms(300, restated(3, &[2])),
        ]);
        assert!(fold(&stated_only).right_half_verdict().is_err());
        // A voter that applied the split is owed R from its apply, and is no installed
        // voter whatever is installed after. Its restatement past the split after such an
        // install is not recorded as excused, R or no R: both readings owe R from its apply,
        // and without R it is caught in the apply's words.
        let mut applied = a_split_applied();
        applied.extend([
            at_ms(100, switched(2, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(2, 2, 12)),
        ]);
        assert_eq!(fold(&applied).installed_voters(), []);
        let mut kept = applied.clone();
        kept.extend([
            at_ms(200, crashed(2)),
            at_ms(300, recovered(2, 2, 12)),
            at_ms(300, stated(2, 2, 12, b"a", b"m", 2)),
            at_ms(300, recovered(2, 6, 12)),
            at_ms(300, stated(2, 6, 12, b"m", b"z", 2)),
            at_ms(300, restated(2, &[2, 6])),
        ]);
        let owners = fold(&kept);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.excused(), []);
        let mut dropped = applied;
        dropped.extend([
            at_ms(200, crashed(2)),
            at_ms(300, recovered(2, 2, 12)),
            at_ms(300, stated(2, 2, 12, b"a", b"m", 2)),
            at_ms(300, restated(2, &[2])),
        ]);
        let owners = fold(&dropped);
        let why = owners.right_half_verdict().unwrap_err();
        assert!(
            why.contains("node 2 is a voter")
                && why.contains("its replica of range 2 has applied it"),
            "{why}"
        );
        assert_eq!(owners.excused(), []);
        // A node that is not a voter of P at the split waits for nothing.
        let mut learner = a_split_applied();
        learner.extend([
            recovered(4, 2, 0),
            stated(4, 2, 0, b"a", b"z", 1),
            restated(4, &[2]),
            at_ms(101, snapshot_installed(4, 2, 12)),
        ]);
        assert_eq!(fold(&learner).installed_voters(), []);
        // Nor is its restatement past the split after an install recorded as excused:
        // `Excused` records voters only, and §8 owes a non-voter nothing (the second
        // review's T1).
        let mut restarted = a_split_applied();
        restarted.extend([
            recovered(4, 2, 0),
            stated(4, 2, 0, b"a", b"z", 1),
            restated(4, &[2]),
            at_ms(100, switched(4, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(4, 2, 12)),
            at_ms(101, stated(4, 2, 12, b"a", b"m", 2)),
            at_ms(200, crashed(4)),
            at_ms(300, recovered(4, 2, 12)),
            at_ms(300, stated(4, 2, 12, b"a", b"m", 2)),
            at_ms(300, restated(4, &[2])),
        ]);
        let owners = fold(&restarted);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.installed_voters(), []);
        assert_eq!(owners.excused(), []);
    }

    /// An installed voter owes its right half from the moment it holds it, kept across its
    /// restarts as an applier's is (PROPOSED D-141, review F1): given R by its placeholder's
    /// install and then restarted without it, it is caught at that restatement and at the
    /// first one after any number of restarts, in the install's words; restarted with R it
    /// passes. One that already held R at the install, its switch cut by a crash and R
    /// restated beside P, owes R from the restatement that read the install. A refusal
    /// ends the obligation, and a `RangeRemoved` of R does.
    // PROPOSED(D-141)
    #[test]
    fn an_installed_voter_given_its_right_half_owes_it_across_its_restarts() {
        let fold = |records: &[TraceRecord]| {
            let mut owners = OneOwnerPerKey::default();
            for record in records {
                owners.push(record);
            }
            owners
        };
        let mut given = a_split_node_3_lags();
        given.extend([
            at_ms(100, switched(3, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(3, 2, 12)),
            at_ms(101, stated(3, 2, 12, b"a", b"m", 2)),
            at_ms(450, installed_as_created(3, 6, 12, b"m", b"z", 2)),
        ]);
        let restart_without = |at: u64| {
            [
                at_ms(at, crashed(3)),
                at_ms(at + 100, recovered(3, 2, 12)),
                at_ms(at + 100, stated(3, 2, 12, b"a", b"m", 2)),
                at_ms(at + 100, restated(3, &[2])),
            ]
        };
        let restart_with = |at: u64| {
            [
                at_ms(at, crashed(3)),
                at_ms(at + 100, recovered(3, 2, 12)),
                at_ms(at + 100, stated(3, 2, 12, b"a", b"m", 2)),
                at_ms(at + 100, recovered(3, 6, 12)),
                at_ms(at + 100, stated(3, 6, 12, b"m", b"z", 2)),
                at_ms(at + 100, restated(3, &[2, 6])),
            ]
        };
        let words = "node 3 is a voter of range 2's configuration at its split at index 9, an \
                     install put its replica of range 2 at or past it, after which the node held \
                     the right half, and at its restatement it holds no replica of the right half 6";
        // Given R, then restarted without it: caught, and the wait ended where R came.
        let mut lost = given.clone();
        lost.extend(restart_without(500));
        let owners = fold(&lost);
        let why = owners.right_half_verdict().unwrap_err();
        assert!(why.contains(words), "{why}");
        assert_eq!(
            owners.installed_voters()[0].ended,
            Some((Instant::from_nanos(450_000_000), WaitEnded::Created))
        );
        // Restarted with R, then without it: the obligation outlived the first restart.
        let mut later = given.clone();
        later.extend(restart_with(500));
        assert_eq!(fold(&later).right_half_verdict(), Ok(()));
        later.extend(restart_without(700));
        let why = fold(&later).right_half_verdict().unwrap_err();
        assert!(why.contains(words), "{why}");
        // R held already when the install is read: the switch cut by a crash, and the
        // restatement states P at the install's index with R beside it. No wait opens, the
        // restatement is excused holding R, and R is owed from there.
        let mut held = a_split_node_3_lags();
        held.push(at_ms(
            100,
            switched(3, vec![raft_span(2), keys(b"a", b"m")]),
        ));
        held.extend(restart_with(200));
        let owners = fold(&held);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.installed_voters(), []);
        assert_eq!(
            owners.excused(),
            [Excused {
                node: 3,
                parent: 2,
                index: 9,
                right: 6,
                held: true
            }]
        );
        held.extend(restart_without(400));
        let why = fold(&held).right_half_verdict().unwrap_err();
        assert!(why.contains(words), "{why}");
        // A `RangeRemoved` of R ends the obligation, and so does a refusal.
        let removed = record(
            3,
            TraceEvent::RangeRemoved {
                range: 6,
                generation: 2,
                incarnation: 7,
                cause: ananke_env::RangeRemovedCause::Collected,
                kept: None,
            },
        );
        let mut let_go = given.clone();
        let_go.push(at_ms(480, removed));
        let_go.extend(restart_without(500));
        assert_eq!(fold(&let_go).right_half_verdict(), Ok(()));
        let mut refused = given;
        refused.extend([
            at_ms(480, crashed(3)),
            at_ms(
                490,
                record(
                    3,
                    TraceEvent::RaftRefused {
                        server: 3,
                        reason: "lost".into(),
                    },
                ),
            ),
            at_ms(495, restated(3, &[])),
        ]);
        assert_eq!(fold(&refused).right_half_verdict(), Ok(()));
    }

    /// Node 3 restarts at 12 holding P `[a, m)`, and R `[m, z)` where `with_right`, its crash
    /// at `at` and its restatement 100 ms after (PROPOSED D-141).
    // PROPOSED(D-141)
    fn node_3_restarts(at: u64, with_right: bool) -> Vec<TraceRecord> {
        let mut records = vec![
            at_ms(at, crashed(3)),
            at_ms(at + 100, recovered(3, 2, 12)),
            at_ms(at + 100, stated(3, 2, 12, b"a", b"m", 2)),
        ];
        if with_right {
            records.extend([
                at_ms(at + 100, recovered(3, 6, 12)),
                at_ms(at + 100, stated(3, 6, 12, b"m", b"z", 2)),
                at_ms(at + 100, restated(3, &[2, 6])),
            ]);
        } else {
            records.push(at_ms(at + 100, restated(3, &[2])));
        }
        records
    }

    /// Node 3's P installed past the split at 9, at 12: its switch at 100 ms and its read-back
    /// at 101 ms (PROPOSED D-141).
    // PROPOSED(D-141)
    fn node_3_installed_past_the_split() -> [TraceRecord; 3] {
        [
            at_ms(100, switched(3, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(3, 2, 12)),
            at_ms(101, stated(3, 2, 12, b"a", b"m", 2)),
        ]
    }

    /// The right half's clause's words for node 3, an installed voter of range 2's split at
    /// 9, lacking 6 at its restatement (PROPOSED D-141).
    // PROPOSED(D-141)
    const NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF: &str = "node 3 is a voter of range 2's \
        configuration at its split at index 9, an install put its replica of range 2 at or \
        past it, after which the node held the right half, and at its restatement it holds no \
        replica of the right half 6";

    fn folded_owners(records: &[TraceRecord]) -> OneOwnerPerKey {
        let mut owners = OneOwnerPerKey::default();
        for record in records {
            owners.push(record);
        }
        owners
    }

    /// `records` end in node 3's restart holding R at 520 ms, with no creation of R traced
    /// since its wait opened: the wait ended there, the restatement is excused holding R,
    /// and R is owed from there, so a restart without R after it, and the one after that,
    /// are caught in the install's words (PROPOSED D-141, round 3).
    // PROPOSED(D-141)
    fn node_3_owes_the_right_half_it_restated(mut records: Vec<TraceRecord>) {
        let owners = folded_owners(&records);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.installed_voters().len(), 1, "{owners:?}");
        assert_eq!(
            owners.installed_voters()[0].ended,
            Some((Instant::from_nanos(520_000_000), WaitEnded::Restated))
        );
        assert_eq!(
            owners.excused(),
            [Excused {
                node: 3,
                parent: 2,
                index: 9,
                right: 6,
                held: true
            }]
        );
        for at in [700, 900] {
            records.extend(node_3_restarts(at, false));
            let why = folded_owners(&records).right_half_verdict().unwrap_err();
            assert!(why.contains(NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF), "{why}");
        }
    }

    /// An installed voter that comes to hold its right half through a restatement owes it
    /// from there, and its wait ends there (PROPOSED D-141, round 3, the second review's S1
    /// T1a): R's install on node 3 is switched and read back, and a crash comes before its
    /// `RangeCreated`. R is on the disk and the restart reopens it. The control traces R's
    /// creation before the crash: the wait ends at the creation, and a restart without R is
    /// caught.
    // PROPOSED(D-141)
    #[test]
    fn an_installed_voter_whose_right_halfs_creation_a_crash_cut_owes_it_from_its_restatement() {
        let mut records = a_split_node_3_lags();
        records.extend(node_3_installed_past_the_split());
        records.extend([
            at_ms(400, switched(3, vec![raft_span(6), keys(b"m", b"z")])),
            at_ms(401, snapshot_installed(3, 6, 12)),
        ]);
        let mut control = records.clone();
        records.extend(node_3_restarts(420, true));
        node_3_owes_the_right_half_it_restated(records);
        control.push(at_ms(410, installed_as_created(3, 6, 12, b"m", b"z", 2)));
        control.extend(node_3_restarts(420, true));
        assert_eq!(
            folded_owners(&control).installed_voters()[0].ended,
            Some((Instant::from_nanos(410_000_000), WaitEnded::Created))
        );
        control.extend(node_3_restarts(700, false));
        let why = folded_owners(&control).right_half_verdict().unwrap_err();
        assert!(why.contains(NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF), "{why}");
    }

    /// The same where the crash cuts R's switch before its read-back (PROPOSED D-141, round
    /// 3, the second review's S1 T1b): the fold reads R's install off the restatement, and
    /// the wait ends there. The control is the previous test's.
    // PROPOSED(D-141)
    #[test]
    fn an_installed_voter_whose_right_halfs_switch_a_crash_cut_owes_it_from_its_restatement() {
        let mut records = a_split_node_3_lags();
        records.extend(node_3_installed_past_the_split());
        records.push(at_ms(
            400,
            switched(3, vec![raft_span(6), keys(b"m", b"z")]),
        ));
        records.extend(node_3_restarts(420, true));
        assert_eq!(folded_owners(&records).crash_cut_installs(), 1);
        node_3_owes_the_right_half_it_restated(records);
    }

    /// An installed voter whose wait opens while it is down, R already created on it, owes
    /// R from its restatement holding it (PROPOSED D-141, round 3, the second review's S1
    /// T2). Node 1's apply of the split is cut from its trace, so the split is unknown
    /// while node 3's P is installed past it and R is created on it; node 3 crashes, node 2
    /// traces the split while node 3 is down, and the wait opens off no spans. The control
    /// has node 3 up when the split is traced: it holds R, owes it from there, and is
    /// caught at its restart without it.
    // PROPOSED(D-141)
    #[test]
    fn an_installed_voter_down_when_its_split_becomes_known_owes_the_right_half_it_restates() {
        let mut head = three_voters();
        head.extend([restated(1, &[2]), restated(2, &[2]), restated(3, &[2])]);
        head.extend([
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ]);
        head.extend(node_3_installed_past_the_split());
        head.extend([
            at_ms(200, switched(3, vec![raft_span(6), keys(b"m", b"z")])),
            at_ms(201, snapshot_installed(3, 6, 12)),
            at_ms(202, installed_as_created(3, 6, 12, b"m", b"z", 2)),
        ]);
        let split = || {
            a_split_on(2, true)
                .into_iter()
                .map(|record| at_ms(350, record))
        };
        let mut down = head.clone();
        down.push(at_ms(300, crashed(3)));
        down.extend(split());
        down.extend(node_3_restarts(300, true).into_iter().skip(1));
        let owners = folded_owners(&down);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(
            owners.installed_voters(),
            [InstalledVoter {
                node: 3,
                parent: 2,
                index: 9,
                right: 6,
                installed_at: 12,
                since: Instant::from_nanos(100_000_000),
                ended: Some((Instant::from_nanos(400_000_000), WaitEnded::Restated)),
            }]
        );
        down.extend(node_3_restarts(700, false));
        let why = folded_owners(&down).right_half_verdict().unwrap_err();
        assert!(why.contains(NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF), "{why}");
        let mut up = head;
        up.extend(split());
        up.extend(node_3_restarts(700, false));
        let why = folded_owners(&up).right_half_verdict().unwrap_err();
        assert!(why.contains(NODE_3_LEFT_WITHOUT_ITS_RIGHT_HALF), "{why}");
    }

    /// An install read after a restatement excuses nothing in it (PROPOSED D-141, review
    /// F3): node 1 restates P past the split, holding no R, before any replica has traced
    /// the split, the crash-cut apply the restated form is there for; its P is installed
    /// past the split after that restatement, and only then is the split traced. The
    /// restatement owed R when it closed, and is caught; the same install read before the
    /// restatement excuses it, and node 1 is an installed voter.
    // PROPOSED(D-141)
    #[test]
    fn an_install_after_a_restatement_does_not_excuse_it_when_the_split_becomes_known() {
        let mut records = three_voters();
        records.extend([
            crashed(1),
            recovered(1, 2, 9),
            stated(1, 2, 9, b"a", b"m", 2),
            restated(1, &[2]),
            at_ms(100, switched(1, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(1, 2, 12)),
            at_ms(101, stated(1, 2, 12, b"a", b"m", 2)),
        ]);
        records.extend(a_split_on(2, true));
        records.extend(a_split_on(3, true));
        let mut owners = OneOwnerPerKey::default();
        for record in &records {
            owners.push(record);
        }
        let why = owners.right_half_verdict().unwrap_err();
        assert!(
            why.starts_with("one owner per key: node 1 is a voter of range 2's configuration")
                && why.contains("its replica of range 2 has applied it")
                && why.contains("at its restatement it holds no replica of the right half 6"),
            "{why}"
        );
        assert_eq!(owners.excused(), []);
        assert_eq!(owners.installed_voters(), []);
        // The install read before the restatement: the crash comes after it.
        let mut before = three_voters();
        before.extend([
            recovered(1, 2, 0),
            restated(1, &[2]),
            at_ms(100, switched(1, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(101, snapshot_installed(1, 2, 12)),
            at_ms(101, stated(1, 2, 12, b"a", b"m", 2)),
            at_ms(200, crashed(1)),
            at_ms(300, recovered(1, 2, 12)),
            at_ms(300, stated(1, 2, 12, b"a", b"m", 2)),
            at_ms(300, restated(1, &[2])),
        ]);
        before.extend(a_split_on(2, true));
        before.extend(a_split_on(3, true));
        let mut owners = OneOwnerPerKey::default();
        for record in &before {
            owners.push(record);
        }
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(
            owners.excused(),
            [Excused {
                node: 1,
                parent: 2,
                index: 9,
                right: 6,
                held: false
            }]
        );
        assert_eq!(owners.installed_voters().len(), 1, "{owners:?}");
    }

    #[test]
    fn a_voter_that_applies_a_split_without_creating_its_right_half_is_caught_at_the_apply() {
        let mut owners = OneOwnerPerKey::default();
        for record in &before_a_split() {
            owners.push(record);
        }
        // Node 2 applies the split after node 1 created R, and creates none itself.
        for record in &split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6) {
            owners.push(record);
        }
        let mut records = split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        records.remove(2);
        for record in &records {
            owners.push(record);
        }
        let why = owners.right_half_verdict().unwrap_err();
        assert!(why.contains("at its apply of 9"), "{why}");
    }

    /// The split of range 2 at 9 into 6 as one replica traces it, with or without its
    /// creation of the right half (the third record of `split_records`).
    fn a_split_on(node: u64, creates_the_right_half: bool) -> Vec<TraceRecord> {
        let mut records = split_records(node, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        if !creates_the_right_half {
            records.remove(2);
        }
        records
    }

    /// Range 2 `[a, z)` created on nodes 1 to 3, each of them its voter.
    fn three_voters() -> Vec<TraceRecord> {
        let mut records = Vec::new();
        for node in [1, 2, 3] {
            records.push(created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
            records.push(recovered(node, 2, 0));
        }
        records
    }

    fn right_half_verdict_of(records: &[TraceRecord]) -> Result<(), String> {
        let mut owners = OneOwnerPerKey::default();
        for record in records {
            owners.push(record);
        }
        owners.right_half_verdict()
    }

    #[test]
    fn the_first_voter_to_apply_a_split_without_creating_its_right_half_is_caught_at_its_apply() {
        // #166's review, B2 (a): the first replica to apply the split traces it and
        // creates no right half; nodes 2 and 3 create it after. The split was known only
        // from R's first creation, so node 1's apply was asked nothing.
        let mut records = three_voters();
        records.extend(a_split_on(1, false));
        records.extend(a_split_on(2, true));
        records.extend(a_split_on(3, true));
        let why = right_half_verdict_of(&records).unwrap_err();
        assert!(
            why.starts_with("one owner per key: node 1 is a voter of range 2's configuration")
                && why.contains("at its apply of 9 it holds no replica of the right half 6"),
            "{why}"
        );
    }

    #[test]
    fn a_restatement_past_a_split_traced_before_the_split_owes_the_right_half_when_it_is() {
        // #166's review, B2 (b): node 1 crashes after a durable apply of the split and
        // restates P past it without R, closing its restatement before any replica has
        // traced the split; nodes 2 and 3 trace it after. Read when it was traced, the
        // restatement owed nothing.
        let mut records = three_voters();
        records.extend([
            crashed(1),
            recovered(1, 2, 9),
            stated(1, 2, 9, b"a", b"m", 2),
            restated(1, &[2]),
        ]);
        records.extend(a_split_on(2, true));
        records.extend(a_split_on(3, true));
        let why = right_half_verdict_of(&records).unwrap_err();
        assert!(
            why.starts_with("one owner per key: node 1 is a voter of range 2's configuration")
                && why.contains("at its restatement it holds no replica of the right half 6"),
            "{why}"
        );
        // The same restatement with R restated beside it is what a correct node does.
        let mut whole = three_voters();
        whole.extend([
            crashed(1),
            recovered(1, 2, 9),
            stated(1, 2, 9, b"a", b"m", 2),
            recovered(1, 6, 9),
            stated(1, 6, 9, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ]);
        whole.extend(a_split_on(2, true));
        whole.extend(a_split_on(3, true));
        assert_eq!(right_half_verdict_of(&whole), Ok(()));
    }

    #[test]
    fn a_split_no_voter_creates_the_right_half_of_is_caught_at_the_first_apply() {
        // #166's review, B2 (c): no replica creates R, so a split known only from R's
        // creation was never known at all.
        let mut records = three_voters();
        for node in [1, 2, 3] {
            records.extend(a_split_on(node, false));
        }
        let why = right_half_verdict_of(&records).unwrap_err();
        assert!(
            why.contains("node 1 is a voter")
                && why.contains("at its apply of 9 it holds no replica of the right half 6"),
            "{why}"
        );
        // And with every voter creating R the clause holds.
        let mut records = three_voters();
        for node in [1, 2, 3] {
            records.extend(a_split_on(node, true));
        }
        assert_eq!(right_half_verdict_of(&records), Ok(()));
    }

    /// A right half's removal ends what its node owes for the split. The node's later starts
    /// each state the parent past the split, and do not open it again. A removal on another
    /// node ends nothing, and neither does one of another range.
    // D-218
    #[test]
    fn restating_the_parent_after_collection_does_not_repeat_the_split() {
        for (node, range, released) in [(3, 6, true), (2, 6, false), (3, 7, false)] {
            let mut records = three_voters();
            records.extend(a_split_on(3, true));
            records.push(removed(node, range));
            records.extend(node_3_restarts(500, false));
            records.extend(node_3_restarts(700, false));
            let verdict = right_half_verdict_of(&records);
            if released {
                assert_eq!(verdict, Ok(()));
            } else {
                let why = verdict.unwrap_err();
                assert!(why.contains("right half 6"), "{why}");
            }
        }
    }

    /// The same where the right half moved off its node before any replica traced the split:
    /// node 1's apply is cut from the trace and its restart states both halves. The control
    /// keeps the right half, and is caught at a restart without it.
    // D-218
    #[test]
    fn a_right_half_removed_before_its_split_is_traced_is_not_owed() {
        for moved_off in [true, false] {
            let mut records = three_voters();
            records.extend([
                crashed(1),
                recovered(1, 2, 9),
                stated(1, 2, 9, b"a", b"m", 2),
                recovered(1, 6, 9),
                stated(1, 6, 9, b"m", b"z", 2),
                restated(1, &[2, 6]),
            ]);
            if moved_off {
                records.push(removed(1, 6));
            }
            records.extend(a_split_on(2, true));
            records.extend([
                crashed(1),
                recovered(1, 2, 9),
                stated(1, 2, 9, b"a", b"m", 2),
                restated(1, &[2]),
            ]);
            let verdict = right_half_verdict_of(&records);
            if moved_off {
                assert_eq!(verdict, Ok(()));
            } else {
                let why = verdict.unwrap_err();
                assert!(why.contains("right half 6"), "{why}");
            }
        }
    }

    /// A split a node applies twice is owed twice. Range 2 moved off node 3 after its right
    /// half did, and came back in a checkpoint from below the split, so its new replica
    /// applies the split again. It creates no right half this time, and is caught at that
    /// apply, whether the trace holds the first replica's removal or a crash cut it.
    // D-218
    #[test]
    fn a_split_applied_again_owes_its_right_half_again() {
        for cut in [false, true] {
            let mut records = three_voters();
            records.extend(a_split_on(3, true));
            records.push(removed(3, 6));
            if cut {
                records.extend([crashed(3), restated(3, &[])]);
            } else {
                records.push(removed(3, 2));
            }
            records.push(installed_as_created(3, 2, 5, b"a", b"z", 1));
            assert_eq!(right_half_verdict_of(&records), Ok(()));
            records.extend(a_split_on(3, false));
            let why = right_half_verdict_of(&records).unwrap_err();
            assert!(
                why.contains("node 3 is a voter")
                    && why.contains("at its apply of 9 it holds no replica of the right half 6"),
                "{why}"
            );
        }
    }

    /// A node owes no right half from before its removal. Node 3 left range 6 at `left`, lost its
    /// engine and was given range 2 again from below the split. It applies the split again, makes
    /// no right half, and starts again without it. That is right if it left range 6 at a later
    /// generation than 2, the split's. The split's own is let in, so there the node owes the right
    /// half as before. What it left is read off its removal's record, or off a start, where a
    /// crash cut that record. Another node's removal and another range's excuse nothing. A crash
    /// can cut the second apply from the trace as well: the start after it then tells of it, and
    /// is asked the same.
    // D-211
    #[test]
    fn a_split_applied_again_owes_no_right_half_that_its_node_left_later() {
        let leaves = |node: u64, range: u64, at: u64| vec![removed_at(node, range, at)];
        let cut = |at: u64| {
            vec![
                crashed(3),
                recovered(3, 2, 12),
                stated(3, 2, 12, b"a", b"m", 2),
                restated_leaving(3, &[2], &[(6, at)]),
            ]
        };
        for (case, removal, owes) in [
            ("removed at 3", leaves(3, 6, 3), false),
            ("removed at 2", leaves(3, 6, 2), true),
            ("removed at 3, cut", cut(3), false),
            ("removed at 2, cut", cut(2), true),
            ("removed from node 2", leaves(2, 6, 3), true),
            ("range 7 removed", leaves(3, 7, 3), true),
            (
                "removed at 3 and then at 2",
                [leaves(3, 6, 3), leaves(3, 6, 2)].concat(),
                false,
            ),
        ] {
            for (second, asked) in [("traced", "apply of 9"), ("cut", "restatement")] {
                let case = format!("{case}, the second apply {second}");
                let mut records = three_voters();
                records.extend(a_split_on(3, true));
                records.extend(removal.clone());
                records.extend([crashed(3), refused(3), restated(3, &[])]);
                records.push(installed_as_created(3, 2, 5, b"a", b"z", 1));
                assert_eq!(right_half_verdict_of(&records), Ok(()), "{case}");
                if second == "traced" {
                    records.extend(a_split_on(3, false));
                }
                records.extend(node_3_restarts(500, false));
                let verdict = right_half_verdict_of(&records);
                if owes {
                    let why = verdict.expect_err(&case);
                    let words = format!("at its {asked} it holds no replica of the right half 6");
                    assert!(why.contains(&words), "{case}: {why}");
                } else {
                    assert_eq!(verdict, Ok(()), "{case}");
                }
            }
        }
    }

    /// A crash that cuts a right half's `RangeRemoved` from the trace loses nothing. The start
    /// after it names range 6 as left, at the generation of its removal, which is not below the
    /// one the replica stated last. A start that names no such removal has lost it: none at all,
    /// another range's, or the removal of an earlier replica, from before range 6 came back at
    /// generation 4.
    // D-211
    #[test]
    fn a_right_half_that_a_start_names_as_left_is_not_lost() {
        let back = || vec![removed(3, 6), installed_as_created(3, 6, 24, b"m", b"z", 4)];
        for (case, since, departed, lost) in [
            ("left later", vec![], (6, 3), false),
            ("left at its own generation", vec![], (6, 2), false),
            ("left before", vec![], (6, 1), true),
            ("another range left", vec![], (7, 3), true),
            ("an earlier replica left", back(), (6, 3), true),
            ("it came back and left again", back(), (6, 4), false),
        ] {
            let mut records = three_voters();
            records.extend(a_split_on(3, true));
            records.extend(since);
            records.extend([
                crashed(3),
                recovered(3, 2, 12),
                stated(3, 2, 12, b"a", b"m", 2),
                restated_leaving(3, &[2], &[departed]),
            ]);
            let verdict = right_half_verdict_of(&records);
            if lost {
                let why = verdict.expect_err(case);
                assert!(
                    why.contains("at its restatement it holds no replica of the right half 6"),
                    "{case}: {why}"
                );
            } else {
                assert_eq!(verdict, Ok(()), "{case}");
            }
        }
    }

    /// A range's own removal forgets what its replica there had applied, restated and had
    /// installed. Range 2 comes back to node 3 in a checkpoint from below the split, applies
    /// the split, and a crash cuts that apply from the trace: its restart states range 2
    /// past the split and no right half, and is caught, whether the first replica had
    /// applied the split or had been installed past it. And a wait is measured from the
    /// switch of the install that opened it, not from the deletion's before it, which names
    /// range 2's Raft keys too.
    // D-218
    #[test]
    fn a_parent_put_back_below_a_split_owes_what_its_new_replica_applied() {
        let mut applied = a_split_node_3_lags();
        applied.extend(a_split_on(3, true));
        let mut installed = a_split_node_3_lags();
        installed.extend(node_3_installed_past_the_split());
        installed.push(at_ms(200, installed_as_created(3, 6, 12, b"m", b"z", 2)));
        for (first, mut records) in [("applied", applied), ("installed", installed)] {
            records.extend([
                at_ms(300, removed(3, 6)),
                at_ms(310, removed(3, 2)),
                at_ms(400, switched(3, vec![raft_span(2), keys(b"a", b"z")])),
                at_ms(401, installed_as_created(3, 2, 5, b"a", b"z", 1)),
                at_ms(401, snapshot_installed(3, 2, 5)),
            ]);
            records.extend(node_3_restarts(500, false));
            let why = right_half_verdict_of(&records).expect_err(first);
            assert!(
                why.contains("its replica of range 2 has applied it")
                    && why.contains("at its restatement it holds no replica of the right half 6"),
                "{first}: {why}"
            );
        }
        let mut waiting = a_split_node_3_lags();
        waiting.extend([
            at_ms(300, deleted(3, vec![raft_span(2), keys(b"a", b"z")])),
            at_ms(300, removed(3, 2)),
            at_ms(400, switched(3, vec![raft_span(2), keys(b"a", b"m")])),
            at_ms(401, installed_as_created(3, 2, 12, b"a", b"m", 2)),
            at_ms(401, snapshot_installed(3, 2, 12)),
        ]);
        let owners = folded_owners(&waiting);
        assert_eq!(owners.installed_voters().len(), 1, "{owners:?}");
        assert_eq!(
            owners.installed_voters()[0].since,
            Instant::from_nanos(400_000_000)
        );
    }

    /// The switch of a deletion is no install that a crash can cut before its read-back. Node 3's
    /// apply of the split is cut from the trace with a switch of range 2 after it, and its start
    /// states range 2 past the split and no right half. An install of range 2 past the split
    /// explains that. Its deletion explains nothing: a crash undid it, and range 2 is as it was,
    /// so the right half is lost. Where the crash left the deletion in force, the start states no
    /// range 2 and says that the node left it, and nothing is owed. A switch that puts in a repair
    /// and no table is an install all the same.
    // D-167
    #[test]
    fn a_deletion_that_a_crash_undoes_is_no_install() {
        let spans = || vec![raft_span(2), keys(b"a", b"m")];
        let undone = || node_3_restarts(420, false);
        let kept = || vec![crashed(3), restated_leaving(3, &[], &[(2, 3)])];
        for (case, switch, start, lost, installs) in [
            ("an install, cut", switched(3, spans()), undone(), false, 1),
            ("a repair, cut", repaired(3, spans()), undone(), false, 1),
            ("a deletion, undone", deleted(3, spans()), undone(), true, 0),
            ("a deletion, kept", deleted(3, spans()), kept(), false, 0),
        ] {
            let mut records = a_split_node_3_lags();
            records.push(at_ms(400, switch));
            records.extend(start);
            let owners = folded_owners(&records);
            assert_eq!(owners.crash_cut_installs(), installs, "{case}");
            let verdict = owners.right_half_verdict();
            if lost {
                let why = verdict.expect_err(case);
                assert!(
                    why.contains("its replica of range 2 has applied it")
                        && why.contains("at its restatement it holds no replica of the right half"),
                    "{case}: {why}"
                );
            } else {
                assert_eq!(verdict, Ok(()), "{case}");
            }
        }
    }

    /// Node 1 restarts holding range 2 at `at`, past the split, and the right half where
    /// `with_right`.
    // D-218
    fn node_1_restarts(at: u64, with_right: bool) -> Vec<TraceRecord> {
        let mut records = vec![
            crashed(1),
            recovered(1, 2, at),
            stated(1, 2, at, b"a", b"m", 2),
        ];
        let mut ranges = vec![2];
        if with_right {
            records.extend([recovered(1, 6, 12), stated(1, 6, 12, b"m", b"z", 2)]);
            ranges.push(6);
        }
        records.push(restated(1, &ranges));
        records
    }

    /// A right half that another move puts back is owed as the first one was. Node 3 had it
    /// from its apply of the split, or from an install after one put range 2 past it, and
    /// removed it. Put back and lost across a restart, it is caught. Put back and kept, or
    /// never put back, it is not.
    // D-218
    #[test]
    fn a_right_half_put_back_is_owed_again() {
        let mut applied = a_split_node_3_lags();
        applied.extend(a_split_on(3, true));
        let mut installed = a_split_node_3_lags();
        installed.extend(node_3_installed_past_the_split());
        installed.push(at_ms(200, installed_as_created(3, 6, 12, b"m", b"z", 2)));
        for (voter, mut records) in [("applied", applied), ("installed", installed)] {
            records.push(at_ms(300, removed(3, 6)));
            let gone = [records.clone(), node_3_restarts(500, false)].concat();
            assert_eq!(right_half_verdict_of(&gone), Ok(()), "{voter}: gone");
            records.push(at_ms(400, installed_as_created(3, 6, 24, b"m", b"z", 6)));
            let kept = [records.clone(), node_3_restarts(500, true)].concat();
            assert_eq!(right_half_verdict_of(&kept), Ok(()), "{voter}: kept");
            records.extend(node_3_restarts(500, false));
            let why = right_half_verdict_of(&records).expect_err(voter);
            assert!(
                why.contains("node 3 is a voter")
                    && why.contains("at its restatement it holds no replica of the right half 6"),
                "{voter}: {why}"
            );
        }
    }

    /// What a restatement said of a replica goes with that replica. A crash cuts node 1's
    /// apply of the split from the trace, and its start states both halves. Both move off it,
    /// range 2 comes back in a checkpoint from below the split, and only then does node 2
    /// trace the split. Node 1 applies it again, which a crash cuts too, and starts without
    /// the right half: caught.
    // D-218
    #[test]
    fn a_parent_put_back_is_not_the_replica_an_earlier_start_stated() {
        let mut records = three_voters();
        records.extend(node_1_restarts(12, true));
        records.extend([
            removed(1, 6),
            removed(1, 2),
            installed_as_created(1, 2, 5, b"a", b"z", 1),
            snapshot_installed(1, 2, 5),
        ]);
        records.extend(a_split_on(2, true));
        assert_eq!(right_half_verdict_of(&records), Ok(()));
        records.extend(node_1_restarts(12, false));
        let why = right_half_verdict_of(&records).unwrap_err();
        assert!(
            why.contains("node 1 is a voter")
                && why.contains("its replica of range 2 has applied it")
                && why.contains("at its restatement it holds no replica of the right half 6"),
            "{why}"
        );
    }

    /// A split known late is asked of every start closed before it, each as it stood. A right
    /// half a start had lost stays lost where its parent then moves off the node, where the
    /// node's store is refused, and where another move puts it back. One that moved off before
    /// the start was not lost in it, and neither was one that went with the store.
    // D-218
    #[test]
    fn a_split_known_late_is_asked_of_each_restatement_as_it_stood() {
        let whole = || node_1_restarts(12, true);
        let without = || node_1_restarts(12, false);
        let off = |range: u64| vec![removed(1, range)];
        let emptied = || vec![crashed(1), refused(1), restated(1, &[])];
        let back = || vec![installed_as_created(1, 6, 24, b"m", b"z", 6)];
        for (case, node_1, lost) in [
            ("its parent moved off", vec![without(), off(2)], true),
            ("its store refused", vec![without(), emptied()], true),
            ("gone with its store", vec![whole(), emptied()], false),
            (
                "put back and stated",
                vec![without(), back(), whole()],
                true,
            ),
            ("stated once", vec![whole(), without(), back()], true),
            ("moved off", vec![whole(), off(6), without(), back()], false),
        ] {
            let records = [three_voters(), node_1.concat(), a_split_on(2, true)].concat();
            let verdict = right_half_verdict_of(&records);
            if lost {
                let why = verdict.expect_err(case);
                assert!(why.contains("node 1 is a voter"), "{case}: {why}");
            } else {
                assert_eq!(verdict, Ok(()), "{case}");
            }
        }
    }

    /// A right half lost before any replica has traced its split is caught once one has, and
    /// nothing that falls between hides it (#256). A crash cut node 3's apply of the split,
    /// and its start has no right half. Then a switch of range 2 that never landed, or an
    /// install, comes before another start. Or an install had put node 3 past the split, the
    /// right half was made there, and the start has lost it.
    // D-218
    #[test]
    fn a_right_half_lost_before_its_split_is_traced_is_caught_once_it_is() {
        let restarts = |at: u64, index: u64| {
            vec![
                at_ms(at, crashed(3)),
                at_ms(at, recovered(3, 2, index)),
                at_ms(at, stated(3, 2, index, b"a", b"m", 2)),
                at_ms(at, restated(3, &[2])),
            ]
        };
        let switch = at_ms(150, switched(3, vec![raft_span(2), keys(b"a", b"m")]));
        let landed = vec![
            switch.clone(),
            at_ms(151, snapshot_installed(3, 2, 20)),
            at_ms(151, stated(3, 2, 20, b"a", b"m", 2)),
        ];
        let made = at_ms(200, installed_as_created(3, 6, 12, b"m", b"z", 2));
        for (case, node_3) in [
            (
                "a switch that never landed",
                [restarts(50, 12), vec![switch], restarts(300, 12)],
            ),
            ("an install", [restarts(50, 12), landed, restarts(300, 20)]),
            (
                "made after an install",
                [
                    node_3_installed_past_the_split().to_vec(),
                    vec![made],
                    restarts(300, 12),
                ],
            ),
        ] {
            let mut records = three_voters();
            records.extend([1, 2, 3].map(|node| restated(node, &[2])));
            records.extend(node_3.concat());
            assert_eq!(right_half_verdict_of(&records), Ok(()), "{case}");
            records.extend(a_split_on(1, true));
            let why = right_half_verdict_of(&records).expect_err(case);
            assert!(
                why.contains("node 3 is a voter")
                    && why.contains("at its restatement it holds no replica of the right half 6"),
                "{case}: {why}"
            );
        }
    }

    /// What a start stated is not forgotten where a crash cuts it: it is asked with the next
    /// start that closes. A crash cuts node 3's apply of the split from the trace, its next
    /// start states range 2 past the split, and a second crash cuts that start. The one that
    /// closes after it has lost the right half. It is caught whatever it states of range 2: the
    /// same, an index below the split, or nothing. So it is where another start was cut between
    /// the two, and where the split is traced only after them. A start that has the right half
    /// is not caught, and one after a refusal of the store owes nothing.
    // D-218
    #[test]
    fn what_a_cut_start_stated_is_asked_with_the_next_that_closes() {
        // Node 3 crashes, and its start states range 2 at this index, if at all.
        let starts = |parent: Option<u64>| {
            let mut records = vec![crashed(3)];
            if let Some(at) = parent {
                let (end, generation) = if at < 9 { (b"z", 1) } else { (b"m", 2) };
                records.push(recovered(3, 2, at));
                records.push(stated(3, 2, at, b"a", end, generation));
            }
            records
        };
        // What the clause says of node 3's starts, the split traced before them, and after.
        let verdicts = |node_3: &[TraceRecord]| {
            let mut before = a_split_node_3_lags();
            before.extend_from_slice(node_3);
            let mut after = three_voters();
            after.extend([1, 2, 3].map(|node| restated(node, &[2])));
            after.extend_from_slice(node_3);
            assert_eq!(right_half_verdict_of(&after), Ok(()));
            after.extend(a_split_on(1, true));
            [before, after].map(|records| right_half_verdict_of(&records))
        };
        for closes in [Some(12), Some(5), None] {
            let ranges: Vec<u64> = closes.iter().map(|_| 2).collect();
            for cut in [vec![12], vec![12, 5], vec![12, 12]] {
                let case = format!("cut at {cut:?}, then closed at {closes:?}");
                let all = cut.into_iter().map(Some).chain([closes]);
                let mut node_3: Vec<TraceRecord> = all.flat_map(starts).collect();
                node_3.push(restated(3, &ranges));
                for verdict in verdicts(&node_3) {
                    let why = verdict.expect_err(&case);
                    assert!(
                        why.contains("node 3 is a voter")
                            && why.contains("its replica of range 2 has applied it")
                            && why.contains("it holds no replica of the right half 6"),
                        "{case}: {why}"
                    );
                }
            }
        }
        let kept = node_3_restarts(200, true);
        let refusal = vec![crashed(3), refused(3), restated(3, &[])];
        for sound in [kept, refusal] {
            let node_3 = [starts(Some(12)), sound].concat();
            assert_eq!(verdicts(&node_3), [Ok(()), Ok(())]);
        }
    }

    /// A cut start that states range 2 below the split does not hide the next one, which
    /// closes past it without the right half.
    // D-218
    #[test]
    fn a_cut_start_below_a_split_hides_no_later_statement_past_it() {
        let mut records = a_split_node_3_lags();
        records.extend([
            crashed(3),
            recovered(3, 2, 5),
            stated(3, 2, 5, b"a", b"z", 1),
            crashed(3),
            recovered(3, 2, 12),
            stated(3, 2, 12, b"a", b"m", 2),
            restated(3, &[2]),
        ]);
        let why = right_half_verdict_of(&records).unwrap_err();
        assert!(
            why.contains("its replica of range 2 has applied it"),
            "{why}"
        );
    }

    /// A step of one voter of range 2's split at 9 into 6, or of another voter.
    // D-218
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Step {
        /// It applies the split, and makes the right half, unless it has left it.
        Applies,
        /// It crashes, and its start states range 2 at this index, if at all, and the right
        /// half or not.
        Restarts(Option<u64>, bool),
        /// The same, but a crash cuts the start before it closes: the next step is a start too.
        StartCut(u64, bool),
        /// It removes its replica of this range.
        Removes(u64),
        /// It removes the right half, and a crash cuts that from the trace. Its start states range
        /// 2 at this index, if at all, and names the right half as left.
        // D-211
        RemovalCut(Option<u64>),
        /// An install puts its replica of this range at this index.
        Installs(u64, u64),
        /// An install puts range 2 at this index, and a crash cuts all but its switch. The
        /// start after it states range 2 there, and the right half or not.
        InstallCut(u64, bool),
        /// Another voter applies the split.
        AnotherApplies,
        /// Another voter splits range 2 again, at 20, which node 1 never reaches.
        AnotherSplits,
    }

    /// What node 1 has: range 2 at this index, if at all, and the right half or not. Then whether
    /// its start is still open, so that a crash has to cut it, and the generation at which it left
    /// the right half last, if it has. Each of its starts says that.
    // D-218
    // D-211: the last.
    type Has = (Option<u64>, bool, bool, Option<u64>);

    /// The generation of node 1's right half: the split's, or one above its last removal.
    // D-211
    fn right_at(left: Option<u64>) -> u64 {
        left.map_or(2, |left| left + 1)
    }

    /// Every step node 1 can take, with what it has after the step. The last says whether a
    /// correct node takes it, which loses no right half at a start.
    // D-218
    fn steps((parent, right, open, left): Has) -> Vec<(Step, Has, bool)> {
        let has = (parent, right, open, left);
        let mut steps = vec![
            (Step::AnotherApplies, has, true),
            (Step::AnotherSplits, has, true),
        ];
        // What its next start finds: what it has, or what a step that the crash cut left.
        let mut found = vec![(parent, right)];
        if !open {
            if right {
                let gone = (parent, false, false, Some(right_at(left) + 1));
                steps.push((Step::Removes(6), gone, true));
                steps.push((Step::RemovalCut(parent), gone, true));
            } else if parent != Some(5) {
                steps.push((Step::Installs(6, 12), (parent, true, false, left), true));
            }
            if parent.is_some() {
                steps.push((Step::Removes(2), (None, right, false, left), true));
                found.push((None, right));
            }
            if parent == Some(5) {
                let makes = left.is_none();
                steps.push((Step::Applies, (Some(12), makes, false, left), true));
                found.push((Some(12), makes));
            }
            let below = (parent.is_none() && !right).then_some(5);
            let past = (parent != Some(12)).then_some(12);
            for at in below.into_iter().chain(past) {
                let put = (Some(at), right, false, left);
                steps.push((Step::Installs(2, at), put, true));
                steps.push((Step::InstallCut(at, right), put, true));
            }
        }
        for (parent, right) in found {
            let (closed, cut) = ((parent, right, false, left), (parent, right, true, left));
            steps.push((Step::Restarts(parent, right), closed, true));
            if let Some(at) = parent {
                steps.push((Step::StartCut(at, false), cut, true));
            }
            if right {
                let lost = Step::Restarts(parent, false);
                steps.push((lost, (parent, false, false, left), false));
                if let Some(at) = parent {
                    steps.push((Step::StartCut(at, true), cut, true));
                }
            }
        }
        if open && right {
            // It has lost range 2 with it, or has it from below the split.
            for parent in [None, Some(5)] {
                let lost = Step::Restarts(parent, false);
                steps.push((lost, (parent, false, false, left), false));
            }
        }
        steps
    }

    /// What `step` traces, where node 1 has this before it.
    // D-218
    fn traced_by(step: Step, (had, _, _, left): Has) -> Vec<TraceRecord> {
        // Range 2 ends at the split's key once it is past the split.
        let span = |at: u64| if at < 9 { (b"z", 1) } else { (b"m", 2) };
        let start_leaving = |parent: Option<u64>, right: bool, left: Option<u64>| {
            let (mut records, mut ranges) = (vec![crashed(1)], Vec::new());
            if let Some(at) = parent {
                let (end, generation) = span(at);
                records.push(recovered(1, 2, at));
                records.push(stated(1, 2, at, b"a", end, generation));
                ranges.push(2);
            }
            if right {
                records.push(recovered(1, 6, 12));
                records.push(stated(1, 6, 12, b"m", b"z", right_at(left)));
                ranges.push(6);
            }
            let departed: Vec<(u64, u64)> = left.map(|at| (6, at)).into_iter().collect();
            records.push(restated_leaving(1, &ranges, &departed));
            records
        };
        let start = |parent: Option<u64>, right: bool| start_leaving(parent, right, left);
        match step {
            Step::Applies => a_split_on(1, left.is_none()),
            Step::AnotherApplies => a_split_on(2, true),
            Step::AnotherSplits => split_records(2, 2, 20, 2, b"g", b"a", b"m", 2, 8),
            Step::Restarts(parent, right) => start(parent, right),
            Step::StartCut(at, right) => {
                let mut records = start(Some(at), right);
                records.pop();
                records
            }
            Step::Removes(6) => vec![removed_at(1, 6, right_at(left) + 1)],
            Step::Removes(range) => vec![removed(1, range)],
            Step::RemovalCut(parent) => start_leaving(parent, false, Some(right_at(left) + 1)),
            Step::InstallCut(at, right) => {
                let switch = switched(1, vec![raft_span(2), keys(b"a", span(at).0)]);
                [vec![switch], start(Some(at), right)].concat()
            }
            Step::Installs(range, at) => {
                let (from, to, generation) = match (range, span(at)) {
                    (6, _) => (b"m", b"z", right_at(left)),
                    (_, (end, generation)) => (b"a", end, generation),
                };
                let mut records = vec![switched(1, vec![raft_span(range), keys(from, to)])];
                if range == 6 || had.is_none() {
                    records.push(installed_as_created(1, range, at, from, to, generation));
                }
                records.push(snapshot_installed(1, range, at));
                records.push(stated(1, range, at, from, to, generation));
                records
            }
        }
    }

    /// The right half's clause fails exactly the traces no correct node leaves. Every trace
    /// of up to five [`Step`]s of node 1 is asked, the split known from the first step that
    /// traces it: from then on the clause fails if a start lost a right half, however long
    /// before, and holds if none did. A start that names the right half as left has lost none,
    /// and a node that left it makes none when it applies the split again. Two things that can
    /// befall a node are no step here: a refused store, and an install of the right half that a
    /// crash cuts.
    ///
    /// Where no start lost it, node 1 waits for the right half once at most, whatever range 2
    /// is split into later, and waits for none that it has while it is up.
    // D-218
    // PROPOSED(D-141): the waits.
    #[test]
    fn the_right_halfs_clause_fails_exactly_where_a_start_lost_a_right_half() {
        let mut first = OneOwnerPerKey::default();
        for record in traced_by(Step::Restarts(Some(5), false), (None, false, false, None)) {
            first.push(&record);
        }
        let start = (
            first,
            (Some(5), false, false, None),
            true,
            false,
            Vec::new(),
        );
        let mut open = std::collections::VecDeque::from([start]);
        let (mut traces, mut caught) = (0, 0);
        while let Some((owners, has, sound, known, before)) = open.pop_front() {
            for (step, after, correct) in steps(has) {
                // Each split becomes known once, and the second after the first.
                let again = before.contains(&Step::AnotherSplits);
                if (step == Step::AnotherApplies && known)
                    || (step == Step::AnotherSplits && (again || !known))
                {
                    continue;
                }
                let mut owners = owners.clone();
                for record in traced_by(step, has) {
                    owners.push(&record);
                }
                let trace = [before.clone(), vec![step]].concat();
                let sound = sound && correct;
                let known = known || matches!(step, Step::Applies | Step::AnotherApplies);
                let verdict = owners.right_half_verdict();
                assert_eq!(verdict.is_ok(), sound || !known, "{trace:?}: {verdict:?}");
                let (_, right, starting, _) = after;
                let waits = owners.installed_voters().iter();
                let waits: Vec<_> = waits.filter(|wait| wait.right == 6).collect();
                let waiting = waits.iter().any(|wait| wait.ended.is_none());
                let once = waits.len() <= 1 && !(waiting && right && !starting);
                assert!(once || !sound, "{trace:?}: {waits:?}");
                traces += 1;
                caught += usize::from(verdict.is_err());
                if verdict.is_ok() && trace.len() < 5 {
                    open.push_back((owners, after, sound, known, trace));
                }
            }
        }
        assert_eq!((traces, caught), (35_459, 3_543));
    }

    /// The first index past a split that a replica was seen at says how it came past it.
    /// Installs put node 1's range 2 at 12 and then at 24, and only then is the split at 9
    /// traced: its wait is measured from the first. Where a start had stated range 2 at 12,
    /// the crash before it cut an apply, and the install at 24 makes node 1 no installed
    /// voter: no wait opens, and no start is one that reading R excused.
    // D-218
    #[test]
    fn a_replica_came_past_a_split_as_the_first_index_past_it_says() {
        let installed = |at: u64, index: u64| {
            [
                at_ms(at, switched(1, vec![raft_span(2), keys(b"a", b"m")])),
                at_ms(at, snapshot_installed(1, 2, index)),
                at_ms(at, stated(1, 2, index, b"a", b"m", 2)),
            ]
        };
        let mut waiting = three_voters();
        waiting.push(restated(1, &[2]));
        waiting.extend(installed(100, 12));
        waiting.extend(installed(200, 24));
        waiting.extend(a_split_on(2, true));
        let owners = folded_owners(&waiting);
        let opened = |wait: &InstalledVoter| (wait.installed_at, wait.since);
        let waits: Vec<_> = owners.installed_voters().iter().map(opened).collect();
        assert_eq!(waits, [(12, Instant::from_nanos(100_000_000))]);

        let mut applied = three_voters();
        applied.extend(node_1_restarts(12, true));
        applied.extend(installed(200, 24));
        applied.extend(node_1_restarts(24, true));
        applied.extend(a_split_on(2, true));
        let owners = folded_owners(&applied);
        assert_eq!(owners.right_half_verdict(), Ok(()));
        assert_eq!(owners.excused(), []);
        assert_eq!(owners.installed_voters(), []);
    }

    /// A split that becomes known opens waits for its own right half alone. Node 3, installed
    /// past range 2's split at 9, is given the right half 6 and crashes. Node 1 splits range 2
    /// again, at 20, while node 3 is down or part way through its start, where no span says
    /// that it has 6. Its wait for 6 ended at the creation and does not open again. It waits
    /// for the new right half, 8, where the install put it past that split too.
    // PROPOSED(D-141)
    #[test]
    fn a_later_split_opens_no_second_wait_for_a_right_half_its_node_has() {
        let created = (Instant::from_nanos(200_000_000), WaitEnded::Created);
        for (at, end, generation, waits) in [
            (12, b"m", 2, vec![(6, Some(created))]),
            (24, b"g", 3, vec![(6, Some(created)), (8, None)]),
        ] {
            for part_way in [false, true] {
                let parent = || stated(3, 2, at, b"a", end, generation);
                let mut records = a_split_node_3_lags();
                records.extend([
                    at_ms(100, switched(3, vec![raft_span(2), keys(b"a", end)])),
                    at_ms(101, snapshot_installed(3, 2, at)),
                    at_ms(101, parent()),
                    at_ms(200, installed_as_created(3, 6, 12, b"m", b"z", 2)),
                    at_ms(300, crashed(3)),
                ]);
                let mut start = vec![
                    recovered(3, 2, at),
                    parent(),
                    recovered(3, 6, 12),
                    stated(3, 6, 12, b"m", b"z", 2),
                    restated(3, &[2, 6]),
                ];
                if part_way {
                    records.extend(start.drain(..2));
                }
                records.extend(split_records(1, 2, 20, 3, b"g", b"a", b"m", 2, 8));
                records.extend(start.into_iter().map(|record| at_ms(400, record)));
                let owners = folded_owners(&records);
                assert_eq!(owners.right_half_verdict(), Ok(()));
                let seen: Vec<_> = owners
                    .installed_voters()
                    .iter()
                    .map(|wait| (wait.right, wait.ended))
                    .collect();
                assert_eq!(seen, waits, "installed at {at}, part way: {part_way}");
            }
        }
    }

    /// The split at 20 is traced first, and node 3, installed past both, is given its right
    /// half 8 and crashes. The split at 9 becomes known only then: node 3 waits for 6 from its
    /// install, and not for 8 again.
    // D-141
    #[test]
    fn an_earlier_split_known_late_opens_no_second_wait_for_a_later_ones_right_half() {
        for part_way in [false, true] {
            let mut records = three_voters();
            records.extend([1, 2, 3].map(|node| restated(node, &[2])));
            // A crash cuts node 1's apply of the split at 9 from the trace, not its right half.
            records.extend([
                at_ms(50, crashed(1)),
                at_ms(60, recovered(1, 2, 9)),
                at_ms(60, stated(1, 2, 9, b"a", b"m", 2)),
                at_ms(60, recovered(1, 6, 9)),
                at_ms(60, stated(1, 6, 9, b"m", b"z", 2)),
                at_ms(60, restated(1, &[2, 6])),
                at_ms(100, switched(3, vec![raft_span(2), keys(b"a", b"g")])),
                at_ms(101, snapshot_installed(3, 2, 24)),
                at_ms(101, stated(3, 2, 24, b"a", b"g", 3)),
            ]);
            let second = split_records(1, 2, 20, 3, b"g", b"a", b"m", 2, 8);
            records.extend(second.into_iter().map(|record| at_ms(150, record)));
            records.extend([
                at_ms(200, installed_as_created(3, 8, 22, b"g", b"m", 3)),
                at_ms(300, crashed(3)),
            ]);
            let mut start = vec![
                at_ms(400, recovered(3, 2, 24)),
                at_ms(400, stated(3, 2, 24, b"a", b"g", 3)),
                at_ms(400, recovered(3, 8, 22)),
                at_ms(400, stated(3, 8, 22, b"g", b"m", 3)),
                at_ms(400, restated(3, &[2, 8])),
            ];
            if part_way {
                records.extend(start.drain(..2));
            }
            records.extend(
                a_split_on(2, true)
                    .into_iter()
                    .map(|record| at_ms(350, record)),
            );
            records.extend(start);
            let owners = folded_owners(&records);
            assert_eq!(owners.right_half_verdict(), Ok(()));
            let seen: Vec<_> = owners
                .installed_voters()
                .iter()
                .map(|wait| (wait.right, wait.ended))
                .collect();
            let created = (Instant::from_nanos(200_000_000), WaitEnded::Created);
            assert_eq!(
                seen,
                [(8, Some(created)), (6, None)],
                "part way: {part_way}"
            );
        }
    }

    /// No wait opens for a right half its node removed. Node 3, installed past the split, is
    /// given its right half, which then moves off it. The parent's next install waits for
    /// nothing, and the restart after it is not one that reading R excused. A refusal of the
    /// node's store changes neither. Once another move has put the right half back, and it
    /// is lost with the store, the parent's install waits for it again.
    // D-218
    #[test]
    fn an_installed_voter_waits_for_no_right_half_it_removed() {
        let seen = |records: &[TraceRecord]| {
            let owners = folded_owners(records);
            assert_eq!(owners.right_half_verdict(), Ok(()));
            let ended = |wait: &InstalledVoter| wait.ended.map(|(_, how)| how);
            let waits: Vec<_> = owners.installed_voters().iter().map(ended).collect();
            (waits, owners.excused().len())
        };
        let store_lost = |at: u64| {
            [
                at_ms(at, crashed(3)),
                at_ms(at + 10, refused(3)),
                at_ms(at + 20, restated(3, &[])),
                at_ms(at + 30, installed_as_created(3, 2, 20, b"a", b"m", 2)),
                at_ms(at + 30, snapshot_installed(3, 2, 20)),
            ]
        };
        let mut records = a_split_node_3_lags();
        records.extend(node_3_installed_past_the_split());
        records.extend([
            at_ms(450, installed_as_created(3, 6, 12, b"m", b"z", 2)),
            at_ms(480, removed(3, 6)),
            at_ms(500, snapshot_installed(3, 2, 20)),
            at_ms(500, stated(3, 2, 20, b"a", b"m", 2)),
            at_ms(600, crashed(3)),
            at_ms(700, recovered(3, 2, 20)),
            at_ms(700, stated(3, 2, 20, b"a", b"m", 2)),
            at_ms(700, restated(3, &[2])),
        ]);
        assert_eq!(seen(&records), (vec![Some(WaitEnded::Created)], 0));
        records.extend(store_lost(800));
        assert_eq!(seen(&records), (vec![Some(WaitEnded::Created)], 0));
        records.push(at_ms(900, installed_as_created(3, 6, 14, b"m", b"z", 2)));
        records.extend(store_lost(1_000));
        assert_eq!(seen(&records), (vec![Some(WaitEnded::Created), None], 0));
    }

    /// A split whose right half's creation names voters other than P's plain
    /// configuration at `s`, and one whose P value at `s` names voters other than P's,
    /// are each caught, each in its own words (issue #150; D-100's item 8 listed the
    /// case and the tree had none).
    // D-106
    #[test]
    fn a_split_that_leaves_wrong_voters_on_either_half_is_caught() {
        let mut right = Checker::new(true);
        right.extend(&before_a_split());
        let mut records = split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        if let TraceEvent::RangeCreated { voters, .. } = &mut records[2].event {
            *voters = vec![1, 2, 4];
        }
        right.extend(&records);
        let verdict = right.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.starts_with("descriptor lineage: right half 6's creation at index 9"),
            "{verdict}"
        );
        assert!(verdict.contains("voters: [1, 2, 4]"), "{verdict}");

        let mut left = Checker::new(true);
        left.extend(&before_a_split());
        let mut records = split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        if let TraceEvent::RangeDescriptor { voters, .. } = &mut records[1].event {
            *voters = vec![1, 2, 5];
        }
        left.extend(&records);
        let verdict = left.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.starts_with("descriptor lineage: range 2's value at its split's index 9"),
            "{verdict}"
        );
        assert!(verdict.contains("voters: [1, 2, 5]"), "{verdict}");
    }

    /// A split of a right half: the half's core starts from its floor with P's
    /// configuration and traces no `RaftConfig` for it, so the configuration in force
    /// at its own split is the one its creation names (issue #138). Before
    /// D-106 the history held only traced configurations, and the second split failed
    /// the correct trace with "no plain configuration in force".
    // D-106
    #[test]
    fn a_split_of_a_right_half_reads_the_configuration_its_creation_names() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        checker.push(&record(
            1,
            TraceEvent::RaftLeader {
                server: 1,
                range: 6,
                term: 2,
                last_index: 14,
            },
        ));
        checker.extend(&split_records(1, 6, 15, 2, b"t", b"m", b"z", 2, 7));
        checker.extend(&split_records(2, 6, 15, 2, b"t", b"m", b"z", 2, 7));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
        assert_eq!(
            checker.descriptors().at(7, 15).map(|held| held.generation),
            Some(3)
        );
        // And what is read is the configuration in force at the half's own split: a
        // joint one the half committed below it refuses that split (Q23), as on any
        // range.
        let mut joint = Checker::new(true);
        joint.extend(&before_a_split());
        joint.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        joint.push(&record(
            1,
            TraceEvent::RaftLeader {
                server: 1,
                range: 6,
                term: 2,
                last_index: 14,
            },
        ));
        joint.push(&record(
            1,
            TraceEvent::RaftAppend {
                server: 1,
                range: 6,
                index: 12,
                entry_term: 2,
                hash: 31,
            },
        ));
        joint.push(&record(
            1,
            TraceEvent::RaftConfig {
                server: 1,
                range: 6,
                index: 12,
                old: vec![1, 2, 3],
                new: vec![1, 2, 4],
                joint: true,
                learners: vec![],
            },
        ));
        let mut entry = applied(1, 6, 12, b"q", ApplyEffect::None);
        if let TraceEvent::RaftApply {
            entry_term,
            hash,
            key,
            ..
        } = &mut entry.event
        {
            (*entry_term, *hash, *key) = (2, 31, None);
        }
        joint.push(&entry);
        joint.extend(&split_records(1, 6, 15, 2, b"t", b"m", b"z", 2, 7));
        let verdict = joint.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.starts_with("descriptor lineage: range 6's split at index 15 took effect"),
            "{verdict}"
        );
    }

    /// The configuration entries a trace shows at one index of range 2: server 3
    /// appends a joint configuration there in term 2, and `committed` is what the
    /// range's first apply of that index applied — that entry, or a no-op of term 3
    /// that replaced it after a truncation.
    fn a_joint_entry_at_5(committed: (u64, u64)) -> Vec<TraceRecord> {
        vec![
            record(
                3,
                TraceEvent::RaftAppend {
                    server: 3,
                    range: 2,
                    index: 5,
                    entry_term: 2,
                    hash: 77,
                },
            ),
            record(
                3,
                TraceEvent::RaftConfig {
                    server: 3,
                    range: 2,
                    index: 5,
                    old: vec![1, 2, 3],
                    new: vec![1, 2, 4],
                    joint: true,
                    learners: vec![],
                },
            ),
            record(
                3,
                TraceEvent::RaftTruncate {
                    server: 3,
                    range: 2,
                    from_index: 5,
                },
            ),
            // The revert to the configuration in force below it, traced with no
            // append before it: a restatement, which adds nothing.
            record(
                3,
                TraceEvent::RaftConfig {
                    server: 3,
                    range: 2,
                    index: 0,
                    old: vec![9],
                    new: vec![],
                    joint: false,
                    learners: vec![],
                },
            ),
            record(
                1,
                TraceEvent::RaftApply {
                    server: 1,
                    range: 2,
                    index: 5,
                    entry_term: committed.0,
                    hash: committed.1,
                    key: None,
                    effect: ApplyEffect::None,
                },
            ),
        ]
    }

    /// A configuration entry the core traced at its append and then truncated is not
    /// the configuration in force at its index: the core traces `RaftConfig` at
    /// append, committed or not, and before D-106 the first one traced at an
    /// index stood (issue #138). The pair: the same joint entry, committed, is in force
    /// and still refuses the split (Q23).
    // D-106
    #[test]
    fn a_configuration_truncated_at_its_index_is_not_the_one_in_force_and_a_committed_one_is() {
        let mut truncated = Checker::new(true);
        truncated.extend(&before_a_split());
        truncated.extend(&a_joint_entry_at_5((3, 55)));
        truncated.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(truncated.verdict().is_ok(), "{:?}", truncated.verdict());

        let mut committed = Checker::new(true);
        committed.extend(&before_a_split());
        committed.extend(&a_joint_entry_at_5((2, 77)));
        committed.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let verdict = committed.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.contains("with no plain configuration in force"),
            "{verdict}"
        );
    }

    #[test]
    fn an_install_statement_cannot_turn_a_split_append_at_its_floor_into_a_configuration() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.push(&record(
            3,
            TraceEvent::RaftAppend {
                server: 3,
                range: 2,
                index: 9,
                entry_term: 2,
                hash: 0,
            },
        ));
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));

        // Server 3 installs the split it never applied. Its core restates the
        // snapshot's voters at the floor, followed by recovery.
        checker.push(&record(
            3,
            TraceEvent::RaftSnapshot {
                server: 3,
                range: 2,
                last_index: 9,
                last_term: 2,
                taken: false,
            },
        ));
        checker.push(&record(
            3,
            TraceEvent::RaftConfig {
                server: 3,
                range: 2,
                index: 9,
                old: vec![1, 2, 3],
                new: vec![],
                joint: false,
                learners: vec![],
            },
        ));
        checker.push(&recovered(3, 2, 9));
        checker.push(&record(
            2,
            TraceEvent::RaftApply {
                server: 2,
                range: 2,
                index: 9,
                entry_term: 2,
                hash: 0,
                key: None,
                effect: ApplyEffect::Took,
            },
        ));
        assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));
    }

    #[test]
    fn a_take_or_another_replicas_install_keeps_a_real_configuration_append() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        let entry = a_committed_configuration(9, 77, &[1, 2, 3], &[1, 2, 4], true);
        checker.push(&entry[0]);
        checker.push(&record(
            1,
            TraceEvent::RaftSnapshot {
                server: 1,
                range: 2,
                last_index: 5,
                last_term: 1,
                taken: true,
            },
        ));
        checker.push(&snapshot_installed(1, 3, 5));
        checker.push(&snapshot_installed(2, 2, 5));
        checker.extend(&entry[1..]);
        assert_eq!(
            checker
                .lineage
                .history
                .at(2, 9)
                .map(|held| (held.joint, held.voters.clone())),
            Some((true, vec![1, 2, 3]))
        );
    }

    /// The records of a configuration entry of range 2 that node 1 appends and applies at
    /// `index` in term 2: its `RaftAppend`, the `RaftConfig` the append traces, and its
    /// first `RaftApply`, which commits it.
    fn a_committed_configuration(
        index: u64,
        hash: u64,
        old: &[u64],
        new: &[u64],
        joint: bool,
    ) -> Vec<TraceRecord> {
        vec![
            record(
                1,
                TraceEvent::RaftAppend {
                    server: 1,
                    range: 2,
                    index,
                    entry_term: 2,
                    hash,
                },
            ),
            record(
                1,
                TraceEvent::RaftConfig {
                    server: 1,
                    range: 2,
                    index,
                    old: old.to_vec(),
                    new: new.to_vec(),
                    joint,
                    learners: vec![],
                },
            ),
            record(
                1,
                TraceEvent::RaftApply {
                    server: 1,
                    range: 2,
                    index,
                    entry_term: 2,
                    hash,
                    key: None,
                    effect: ApplyEffect::None,
                },
            ),
        ]
    }

    /// A membership change the range committed — its joint entry at 5 and the plain
    /// `C_new` at 7 that ends it, each appended and applied — is what a split at 9 reads:
    /// R created with `C_new`'s voters is in shape, and R created with `C_old`'s is
    /// caught, naming `C_new`'s as what the split leaves (#163's review: no case read the
    /// voters of a plain configuration an append put in force, so emptying them passed
    /// every case). At `C_new` P takes its new voters and advances one generation.
    // D-106
    #[test]
    fn a_plain_configuration_committed_after_a_joint_one_is_the_one_a_later_split_reads() {
        let mut change = a_committed_configuration(5, 77, &[1, 2, 3], &[1, 2, 4], true);
        let mut final_config = a_committed_configuration(7, 88, &[1, 2, 4], &[], false);
        let final_apply = final_config.pop().unwrap();
        change.extend(final_config);
        let mut stale = Checker::new(true);
        stale.extend(&before_a_split());
        stale.extend(&change);
        stale.push(&final_apply);
        assert!(
            stale
                .verdict_of(Fold::SplitLineage)
                .unwrap_err()
                .contains("final configuration at index 7")
        );

        change.push(record(
            1,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 7,
                applied: 7,
                start: user_key(b"a"),
                end: user_key(b"z"),
                generation: 2,
                voters: vec![1, 2, 4],
                state: RangeState::Live,
            },
        ));
        change.push(final_apply);
        let mut in_force = Checker::new(true);
        in_force.extend(&before_a_split());
        in_force.extend(&change);
        let mut records = split_records(1, 2, 9, 2, b"m", b"a", b"z", 2, 6);
        if let TraceEvent::RangeDescriptor { voters, .. } = &mut records[1].event {
            *voters = vec![1, 2, 4];
        }
        let mut old = Checker::new(true);
        old.extend(&before_a_split());
        old.extend(&change);
        old.extend(&records);
        if let TraceEvent::RangeCreated { voters, .. } = &mut records[2].event {
            *voters = vec![1, 2, 4];
        }
        in_force.extend(&records);
        assert_eq!(in_force.verdict(), Ok(()));
        let verdict = old.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.starts_with("descriptor lineage: right half 6's creation at index 9"),
            "{verdict}"
        );
        assert!(verdict.contains("voters: [1, 2, 4]"), "{verdict}");
    }

    /// An install's creation puts no configuration in force: it names the descriptor's
    /// voters, which say nothing of whether the configuration at its floor is joint, and
    /// the snapshot's configuration is in the entries their own appends traced. A joint
    /// configuration the range committed at 5, an install of the range at 7 on node 3,
    /// and a split at 9 that took effect while joint: still caught (Q23). Holding the
    /// install's creation as a configuration in force would read it as plain and pass
    /// the split (#163's review).
    // D-106
    #[test]
    fn an_installs_creation_puts_no_configuration_in_force() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&a_committed_configuration(
            5,
            77,
            &[1, 2, 3],
            &[1, 2, 4],
            true,
        ));
        let mut install = created(3, 2, b"a", b"z", 1, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause,
            floor_index,
            floor_term,
            ..
        } = &mut install.event
        {
            (*cause, *floor_index, *floor_term) = (RangeCause::Snapshot, 7, 2);
        }
        checker.push(&install);
        checker.verdict().unwrap();
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let verdict = checker.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            verdict.contains("with no plain configuration in force"),
            "{verdict}"
        );
    }

    /// The history is a range's own: a joint configuration another range committed at the
    /// split's own index is not the splitting range's, and the split is in shape (Q23 asks
    /// it of P's configuration alone). With one range every configuration is P's and a
    /// history keyed by the index alone says the same; with two it refuses this split.
    // D-106
    #[test]
    fn a_configuration_another_range_committed_is_not_the_splitting_ranges() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.push(&created(1, 3, b"z", b"zz", 1, &[1, 2, 3]));
        checker.push(&record(
            1,
            TraceEvent::RaftAppend {
                server: 1,
                range: 3,
                index: 9,
                entry_term: 2,
                hash: 77,
            },
        ));
        checker.push(&record(
            1,
            TraceEvent::RaftConfig {
                server: 1,
                range: 3,
                index: 9,
                old: vec![1, 2, 3],
                new: vec![1, 2, 4],
                joint: true,
                learners: vec![],
            },
        ));
        checker.push(&record(
            1,
            TraceEvent::RaftApply {
                server: 1,
                range: 3,
                index: 9,
                entry_term: 2,
                hash: 77,
                key: None,
                effect: ApplyEffect::None,
            },
        ));
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert!(checker.verdict().is_ok(), "{:?}", checker.verdict());
    }

    /// The grants clause's violation leaves the split clause's own verdict what it is: a
    /// split whose right half lies in a block granted after the grants clause latched is
    /// in shape (D-106, #163's review). Before the fix the grants fold stopped
    /// at its violation, the blocks the split clause reads froze, and both splits below
    /// read "lies in no block". Once for each way the grants clause can latch that still
    /// leaves a grant of record behind it: another replica granting something else at an
    /// index, then a clean grant; and a grant over an earlier block's ids, which is a
    /// block granted all the same.
    // D-106
    #[test]
    fn the_grants_clause_keeps_folding_after_its_violation_for_the_split_clause() {
        let mut agreement = Checker::new(true);
        agreement.extend(&before_a_split());
        agreement.push(&leased(2, 2, 9, 30, 37, 1));
        agreement.push(&leased(1, 1, 7, 14, 21, 2));
        agreement.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 15));
        let grants = agreement.verdict_of(Fold::RangeIds).unwrap_err();
        assert!(
            grants.starts_with("range ids: index 1 of range 0 granted node 1's run 7"),
            "{grants}"
        );
        assert_eq!(agreement.verdict_of(Fold::SplitLineage), Ok(()));
        assert_eq!(agreement.verdict(), Err(grants));

        let mut overlap = Checker::new(true);
        overlap.extend(&before_a_split());
        overlap.push(&leased(1, 1, 7, 10, 17, 2));
        overlap.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 16));
        let grants = overlap.verdict_of(Fold::RangeIds).unwrap_err();
        assert!(
            grants.contains("shares ids with the block 6..=13"),
            "{grants}"
        );
        assert_eq!(overlap.verdict_of(Fold::SplitLineage), Ok(()));
        assert_eq!(overlap.ids.holders_of(12), vec![(1, 7), (1, 7)]);

        // And the split clause still judges the grants it reads: a right half in the
        // overlapping block granted to another node is the split clause's own violation.
        let mut elsewhere = Checker::new(true);
        elsewhere.extend(&before_a_split());
        elsewhere.push(&leased(1, 2, 9, 10, 17, 2));
        elsewhere.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 16));
        let split = elsewhere.verdict_of(Fold::SplitLineage).unwrap_err();
        assert!(
            split.contains("lies in a block granted to node 2"),
            "{split}"
        );
    }

    /// Two folds in violation on one record — a write applied in a range whose span no
    /// longer holds its key, to a key its sibling wrote at the same generation — are
    /// each reported by their own fold, and the checker's verdict names the first in
    /// check order. Read through that verdict alone, check 10's violation is never seen,
    /// which is how every catch of `ApplyIgnoresSpan` read as check 9's before
    /// D-106.
    // D-106
    #[test]
    fn each_fold_keeps_its_own_verdict_and_the_checker_names_the_first() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        checker.push(&applied(1, 6, 10, b"q", ApplyEffect::Applied));
        checker.verdict().unwrap();
        // Range 2, now `[a, m)` at generation 2, writes `q`, which its right half
        // wrote at generation 2: outside its span (check 9) and a sibling's write at a
        // generation not above it (check 10).
        checker.push(&applied(1, 2, 11, b"q", ApplyEffect::Applied));
        let nine = checker.verdict_of(Fold::ServingWithinSpan).unwrap_err();
        let ten = checker.verdict_of(Fold::GenerationsRise).unwrap_err();
        assert!(nine.starts_with(Fold::ServingWithinSpan.words()), "{nine}");
        assert!(ten.starts_with(Fold::GenerationsRise.words()), "{ten}");
        assert_eq!(checker.verdict(), Err(nine));
        for (fold, verdict) in checker.verdicts() {
            if !matches!(fold, Fold::ServingWithinSpan | Fold::GenerationsRise) {
                assert_eq!(verdict, Ok(()), "{fold}");
            }
        }
        assert_eq!(
            Fold::VERDICT.map(Fold::check),
            [
                7, 9, 10, 16, 17, 18, 18, 20, 8, 8, 8, 8, 22, 14, 15, 21, 23, 0, 19, 12, 22, 12,
                26, 9, 11, 13, 0,
            ],
            "the order the checker's verdict asks the folds in"
        );
        assert_eq!(
            Fold::ALL.map(Fold::check),
            [
                7, 9, 10, 16, 17, 18, 18, 20, 8, 8, 8, 8, 22, 14, 15, 21, 23, 0, 19, 12, 22, 12, 9,
                8, 24, 26, 11, 13, 0,
            ],
            "every fold: the verdict's but checks 26, 11 and 13, check 8's right half's clause, check 24, and those three, and the bound on a stall"
        );
        assert_eq!(
            Fold::GenerationsRise.to_string(),
            "check 10 (owners' generations)"
        );
        assert_eq!(Fold::MoveBound.to_string(), "the move bound");
        assert_eq!(Fold::StallBound.to_string(), "the stall bound");
    }

    /// Check 8's two clauses in the checker (D-107): the overlap clause is the
    /// verdict's third fold from last, after every fold but the install and created-twice
    /// clauses (D-128, D-116), so a violation an earlier fold reports on the same
    /// records is the one the verdict names; the right half's clause is its own verdict
    /// and not the checker's (PROPOSED D-141: asserted apart by the two sweeps).
    // D-107
    #[test]
    fn check_8s_overlap_clause_is_third_from_last_and_its_right_half_clause_is_not_in_it() {
        // Node 2 applies the split node 1 created R at, and creates no R itself.
        let mut right = Checker::new(true);
        right.extend(&before_a_split());
        right.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let mut records = split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        records.remove(2);
        right.extend(&records);
        let half = right.verdict_of(Fold::RightHalf).unwrap_err();
        assert!(half.starts_with(Fold::RightHalf.words()), "{half}");
        assert!(half.contains("at its apply of 9"), "{half}");
        assert_eq!(
            right.verdict(),
            Ok(()),
            "the right half's clause stops no run"
        );
        for (fold, verdict) in right.verdicts() {
            if fold != Fold::RightHalf {
                assert_eq!(verdict, Ok(()), "{fold}");
            }
        }
        // Node 3 holds range 2 over [a, z) and range 6 over [m, z): its two spans overlap,
        // and nothing else is wrong, so the verdict names check 8.
        let mut overlap = Checker::new(true);
        overlap.push(&created(3, 2, b"a", b"z", 1, &[1, 2, 3]));
        overlap.push(&created(3, 6, b"m", b"z", 2, &[1, 2, 3]));
        let both = overlap.verdict_of(Fold::Overlap).unwrap_err();
        assert!(both.starts_with(Fold::Overlap.words()), "{both}");
        assert_eq!(overlap.verdict(), Err(both));
        // A second value of range 6 at its floor beside the overlap: check 7, first.
        overlap.push(&created(4, 6, b"m", b"y", 2, &[1, 2, 3]));
        let seven = overlap.verdict_of(Fold::DescriptorAgreement).unwrap_err();
        assert!(overlap.verdict_of(Fold::Overlap).is_err());
        assert_eq!(overlap.verdict(), Err(seven));
        assert_eq!(
            Fold::Overlap.to_string(),
            "check 8 (one owner per key, the overlap clause)"
        );
        assert_eq!(
            Fold::RightHalf.to_string(),
            "check 8 (one owner per key, the right half's clause)"
        );
    }

    fn meta_applied(node: u64, index: u64, named: Vec<Named<'_>>) -> TraceRecord {
        record(
            node,
            TraceEvent::MetaApplied {
                index,
                descriptors: named
                    .into_iter()
                    .map(
                        |(range, start, end, generation, won)| ananke_env::MetaDescriptor {
                            range,
                            start: user_key(start),
                            end: user_key(end),
                            generation,
                            voters: vec![1, 2, 3],
                            won: won
                                .into_iter()
                                .map(|(s, e)| (user_key(s), user_key(e)))
                                .collect(),
                        },
                    )
                    .collect(),
            },
        )
    }

    #[test]
    fn a_meta_apply_names_only_descriptors_check_7_traced_before_it() {
        let mut checker = Checker::new(true);
        checker.push(&meta_applied(
            1,
            0,
            vec![(2, b"a", b"k", 1, vec![(b"a", b"k")])],
        ));
        assert!(
            checker
                .verdict()
                .unwrap_err()
                .contains("had not traced before it")
        );
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&meta_applied(
            1,
            0,
            vec![(2, b"a", b"k", 1, vec![(b"a", b"k")])],
        ));
        checker.push(&meta_applied(
            2,
            0,
            vec![(2, b"a", b"k", 1, vec![(b"a", b"k")])],
        ));
        checker.verdict().unwrap();
        checker.push(&meta_applied(
            3,
            0,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        assert!(
            checker
                .verdict()
                .unwrap_err()
                .contains("where check 7 holds")
        );
    }

    /// Meta's apply of `index` on `node`, naming `range` as `[start, end)` at `generation`
    /// with `voters`, over the whole span.
    fn meta_naming(
        node: u64,
        index: u64,
        range: u64,
        (start, end): (&[u8], &[u8]),
        generation: u64,
        voters: &[u64],
    ) -> TraceRecord {
        let mut named = meta_applied(
            node,
            index,
            vec![(range, start, end, generation, vec![(start, end)])],
        );
        if let TraceEvent::MetaApplied { descriptors, .. } = &mut named.event {
            descriptors[0].voters = voters.to_vec();
        }
        named
    }

    /// [`stated`] with `voters`.
    fn stated_with(
        node: u64,
        range: u64,
        applied: u64,
        (start, end): (&[u8], &[u8]),
        generation: u64,
        voters: &[u64],
    ) -> TraceRecord {
        let mut statement = stated(node, range, applied, start, end, generation);
        if let TraceEvent::RangeDescriptor { voters: held, .. } = &mut statement.event {
            *held = voters.to_vec();
        }
        statement
    }

    /// Check 16's counts: how many named descriptors waited, still wait, and agreed.
    fn waits(meta: &MetaNeverGoesBack) -> (usize, usize, usize) {
        (meta.waited(), meta.waiting(), meta.agreed())
    }

    /// Seed 1 of `restart_before_first_split_trace`, by hand (D-192): node 1, range 2's
    /// leader, applies the split at 9 durably and crashes before tracing it, restates both
    /// halves at 9, and resends range 2's descriptor, which meta applies before any
    /// replica has traced the split.
    fn a_split_restated_before_its_first_trace() -> Vec<TraceRecord> {
        let mut starts = Vec::new();
        for node in [1, 2] {
            starts.push(recovered(node, 2, 0));
            starts.push(stated(node, 2, 0, b"a", b"z", 1));
            starts.push(restated(node, &[2]));
        }
        let mut records = before_a_split_after(starts);
        records.extend([
            crashed(1),
            recovered(1, 2, 9),
            stated(1, 2, 9, b"a", b"m", 2),
            recovered(1, 6, 9),
            stated(1, 6, 9, b"m", b"z", 2),
            restated(1, &[2, 6]),
            meta_naming(3, 4, 2, (b"a", b"m"), 2, &[1, 2, 3]),
        ]);
        records
    }

    /// The never-landing schedule (D-192): node 3, range 2's leader after a crash, restates
    /// the parent at generation 2 as `[start, end)` with `voters`, and meta applies the
    /// descriptor it sends; nodes 1 and 2 are fed its snapshot, so generation 2 is only
    /// ever stated and no apply traces it.
    fn a_generation_no_apply_traces(start: &[u8], end: &[u8], voters: &[u64]) -> Vec<TraceRecord> {
        let mut records: Vec<TraceRecord> = [1, 2, 3]
            .into_iter()
            .map(|node| created(node, 2, b"a", b"z", 1, &[1, 2, 3]))
            .collect();
        records.extend([
            crashed(3),
            recovered(3, 2, 9),
            stated_with(3, 2, 9, (start, end), 2, voters),
            restated(3, &[2]),
            meta_naming(1, 4, 2, (start, end), 2, voters),
        ]);
        for node in [1, 2] {
            records.push(recovered(node, 2, 12));
            records.push(stated_with(node, 2, 12, (start, end), 2, voters));
        }
        records
    }

    // D-192: test 1.
    #[test]
    fn a_descriptor_meta_names_on_a_restatement_waits_for_the_split_and_agrees_with_it() {
        let mut checker = Checker::new(true);
        checker.extend(&a_split_restated_before_its_first_trace());
        assert_eq!(checker.verdict(), Ok(()));
        assert_eq!(waits(checker.meta()), (1, 1, 0));
        // Were the run to end here, no apply would have traced generation 2.
        let why = checker.ended().unwrap_err();
        assert!(
            why.contains(
                "node Some(3)'s meta apply of 4 names range 2 at generation 2, which no apply \
                 traced by the run's end; only a statement held it"
            ),
            "{why}"
        );
        // Node 2 applies the split: its `RangeSplit` puts no value, and the parent's
        // `RangeDescriptor` after it puts the first of generation 2, which the record
        // agrees with.
        let split = split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        checker.push(&split[0]);
        assert_eq!(waits(checker.meta()), (1, 1, 0));
        checker.push(&split[1]);
        assert_eq!(waits(checker.meta()), (1, 0, 1));
        checker.extend(&split[2..]);
        assert_eq!(checker.verdict(), Ok(()));
        assert_eq!(checker.ended(), Ok(()));
    }

    // D-192: test 2.
    #[test]
    fn a_descriptor_meta_names_on_a_wrong_restatement_fails_where_check_7_fails_it() {
        let (statement_first, split_first) =
            a_wrong_right_half_restated_before_its_split_is_traced();
        let named = meta_naming(3, 4, 6, (b"m", b"y"), 2, &[1, 2, 3]);
        // Named before node 2's split: it waits on node 1's wrong `[m, y)`, and fails on the
        // record that puts `[m, z)`, the one on which check 7 fails the statement.
        let mut records = statement_first;
        records.insert(9, named.clone());
        let mut checker = Checker::new(true);
        let (mut sixteen, mut seven) = (None, None);
        for (at, record) in records.iter().enumerate() {
            checker.push(record);
            if sixteen.is_none() && checker.verdict_of(Fold::MetaNeverGoesBack).is_err() {
                sixteen = Some(at);
            }
            if seven.is_none() && checker.verdict_of(Fold::DescriptorAgreement).is_err() {
                seven = Some(at);
            }
        }
        // The right half's `RangeCreated`, third of node 2's split records.
        assert_eq!(sixteen, Some(12));
        assert_eq!(sixteen, seven);
        let why = checker.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
        assert!(why.contains("first traced after the meta apply"), "{why}");
        assert_eq!(waits(checker.meta()), (1, 0, 0));
        // Named after it, at once.
        let mut after = Checker::new(true);
        after.extend(&split_first);
        after.push(&named);
        let why = after.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
        assert!(why.contains("where check 7 holds"), "{why}");
        assert_eq!(waits(after.meta()), (0, 0, 0));
        // The same crash restating the true span, named: it waits and agrees.
        let mut right = Checker::new(true);
        for node in [1, 2, 3] {
            right.push(&created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        }
        right.extend(&[
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
            meta_naming(3, 4, 6, (b"m", b"z"), 2, &[1, 2, 3]),
        ]);
        right.extend(&split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert_eq!(right.verdict_of(Fold::MetaNeverGoesBack), Ok(()));
        assert_eq!(right.verdict_of(Fold::DescriptorAgreement), Ok(()));
        assert_eq!(waits(right.meta()), (1, 0, 1));
        // The value holds the waiting descriptor to its start and its voters as well as
        // its end: a restatement wrong in either waits, and fails when `[m, z)` lands.
        for (what, (start, end), voters) in [
            (
                "another start",
                (b"l".as_slice(), b"z".as_slice()),
                [1, 2, 3],
            ),
            (
                "other voters",
                (b"m".as_slice(), b"z".as_slice()),
                [1, 2, 4],
            ),
        ] {
            let mut wrong = Checker::new(true);
            for node in [1, 2, 3] {
                wrong.push(&created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
            }
            wrong.extend(&[
                crashed(1),
                recovered(1, 6, 12),
                stated_with(1, 6, 12, (start, end), 2, &voters),
                restated(1, &[6]),
                meta_naming(3, 4, 6, (start, end), 2, &voters),
            ]);
            assert_eq!(wrong.verdict_of(Fold::MetaNeverGoesBack), Ok(()), "{what}");
            assert_eq!(waits(wrong.meta()), (1, 1, 0), "{what}");
            wrong.extend(&split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
            let why = wrong.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
            assert!(
                why.contains("first traced after the meta apply"),
                "{what}: {why}"
            );
        }
    }

    // D-192: test 3.
    #[test]
    fn a_descriptor_meta_names_that_no_statement_holds_fails_at_the_meta_apply() {
        let (statement_first, _) = a_wrong_right_half_restated_before_its_split_is_traced();
        // Node 1 has stated range 6 as `[m, y)` at generation 2, with voters 1, 2 and 3.
        let restatement = &statement_first[..9];
        for (what, named) in [
            (
                "the true span, where only [m, y) was stated",
                meta_naming(3, 4, 6, (b"m", b"z"), 2, &[1, 2, 3]),
            ),
            (
                "another start",
                meta_naming(3, 4, 6, (b"l", b"y"), 2, &[1, 2, 3]),
            ),
            (
                "other voters",
                meta_naming(3, 4, 6, (b"m", b"y"), 2, &[1, 2, 4]),
            ),
            (
                "another generation",
                meta_naming(3, 4, 6, (b"m", b"y"), 3, &[1, 2, 3]),
            ),
            (
                "a range nothing stated",
                meta_naming(3, 4, 7, (b"m", b"y"), 2, &[1, 2, 3]),
            ),
        ] {
            let mut checker = Checker::new(true);
            checker.extend(restatement);
            checker.push(&named);
            let why = checker.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
            assert!(
                why.contains(
                    "which check 7 had not traced before it and no replica had stated exactly"
                ),
                "{what}: {why}"
            );
            assert_eq!(waits(checker.meta()), (0, 0, 0), "{what}");
        }
    }

    // D-192: test 4.
    #[test]
    fn a_statement_traced_after_the_meta_apply_does_not_let_it_wait() {
        let mut checker = Checker::new(true);
        for node in [1, 2, 3] {
            checker.push(&created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        }
        checker.push(&meta_naming(3, 4, 6, (b"m", b"z"), 2, &[1, 2, 3]));
        checker.extend(&[
            crashed(1),
            recovered(1, 2, 12),
            stated(1, 2, 12, b"a", b"m", 2),
            recovered(1, 6, 12),
            stated(1, 6, 12, b"m", b"z", 2),
            restated(1, &[2, 6]),
        ]);
        checker.extend(&split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        let why = checker.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
        assert!(
            why.contains("meta apply of 4 names range 6 at generation 2 as"),
            "{why}"
        );
        assert!(
            why.contains(
                "which check 7 had not traced before it and no replica had stated exactly"
            ),
            "{why}"
        );
        assert_eq!(waits(checker.meta()), (0, 0, 0));
    }

    // D-192: test 5.
    #[test]
    fn an_install_lets_several_descriptors_wait_and_a_waiting_one_counts_in_never_falls() {
        let mut checker = Checker::new(true);
        for node in [1, 2, 3] {
            checker.push(&created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        }
        // Node 4, a learner of the right half, is fed its snapshot at 12 before any replica
        // has traced the split: an install, a statement at its floor.
        let mut install = created(4, 6, b"m", b"z", 2, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause, floor_index, ..
        } = &mut install.event
        {
            (*cause, *floor_index) = (RangeCause::Snapshot, 12);
        }
        checker.push(&install);
        // Meta's apply of 4 on two nodes, and of 5 on one, name the right half: each waits.
        checker.extend(&[
            meta_naming(1, 4, 6, (b"m", b"z"), 2, &[1, 2, 3]),
            meta_naming(2, 4, 6, (b"m", b"z"), 2, &[1, 2, 3]),
            meta_naming(1, 5, 6, (b"m", b"z"), 2, &[1, 2, 3]),
        ]);
        assert_eq!(checker.verdict_of(Fold::MetaNeverGoesBack), Ok(()));
        assert_eq!(waits(checker.meta()), (3, 3, 0));
        // A later index naming the parent's first generation over the right half's keys: the
        // waiting descriptors named generation 2 there from index 5, so meta's falls.
        let mut fallen = checker.clone();
        fallen.push(&meta_applied(
            1,
            6,
            vec![(2, b"a", b"z", 1, vec![(b"m", b"z")])],
        ));
        let why = fallen.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
        assert!(
            why.contains("at generation 2 before it: the generation meta names never falls"),
            "{why}"
        );
        // The split lands, and every waiting descriptor agrees with it.
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        assert_eq!(checker.verdict_of(Fold::MetaNeverGoesBack), Ok(()));
        assert_eq!(checker.verdict_of(Fold::DescriptorAgreement), Ok(()));
        assert_eq!(waits(checker.meta()), (3, 0, 3));
    }

    // D-192: test 6.
    #[test]
    fn a_statement_of_a_node_refused_later_only_delays_the_verdict() {
        let (statement_first, _) = a_wrong_right_half_restated_before_its_split_is_traced();
        // Node 1 states range 6 as `[m, y)` and is then refused; statements are never pruned
        // (D-136), so a descriptor meta names on it still waits.
        let mut checker = Checker::new(true);
        checker.extend(&statement_first[..9]);
        checker.push(&refused(1));
        checker.push(&meta_naming(3, 4, 6, (b"m", b"y"), 2, &[1, 2, 3]));
        assert_eq!(checker.verdict_of(Fold::MetaNeverGoesBack), Ok(()));
        assert_eq!(waits(checker.meta()), (1, 1, 0));
        // It is held to the value when one lands,
        let mut landed = checker.clone();
        landed.extend(&statement_first[9..]);
        let why = landed.verdict_of(Fold::MetaNeverGoesBack).unwrap_err();
        assert!(why.contains("first traced after the meta apply"), "{why}");
        // and fails where the run ends without one.
        let why = checker.meta().ended().unwrap_err();
        assert!(
            why.contains("which no apply traced by the run's end"),
            "{why}"
        );
    }

    // D-192: test 7.
    #[test]
    fn a_descriptor_still_waiting_where_a_run_ends_is_a_violation_there() {
        for (what, start, end, voters) in [
            ("wrong voters", b"a", b"m", [1, 2, 4]),
            ("a gappy span", b"a", b"k", [1, 2, 3]),
            // The trace cannot tell the true descriptor apart from the two above: no apply
            // traced it, and check 7 does not read the entries replicated (D-192's (a)).
            ("the true descriptor", b"a", b"m", [1, 2, 3]),
        ] {
            let records = a_generation_no_apply_traces(start, end, &voters);
            let mut checker = Checker::new(true);
            for (at, record) in records.iter().enumerate() {
                checker.push(record);
                assert_eq!(checker.verdict(), Ok(()), "{what}: at record {at}");
                assert_eq!(
                    folded(&records[..=at]).verdict(),
                    Ok(()),
                    "{what}: over the records to {at}"
                );
            }
            assert_eq!(waits(checker.meta()), (1, 1, 0), "{what}");
            let why = checker.ended().unwrap_err();
            assert_eq!(
                why,
                "meta never goes back: node Some(1)'s meta apply of 4 names range 2 at \
                 generation 2, which no apply traced by the run's end; only a statement held it \
                 (SHARD.md §8, check 16)",
                "{what}"
            );
            assert_eq!(all(&records), Err(why.clone()), "{what}");
            // D-168: and so does the form a scenario with moves asks.
            assert_eq!(all_for_moves(&records), Err(why), "{what}");
        }
    }

    // D-192: test 8, beside `a_meta_apply_names_only_descriptors_check_7_traced_before_it`,
    // whose assertions stand. A prefix's verdict never asks the clause for a run's end:
    // over seed 1's shape the verdict is `Ok` at every prefix, and `ended` is `Err` on
    // exactly the prefixes where the descriptor waits. A checker fed in pieces carries
    // the waiting set across them, and says at each what the fold over the prefix says.
    #[test]
    fn check_16_and_its_waiting_set_hold_under_the_prefix_equivalence() {
        let mut agreed = a_split_restated_before_its_first_trace();
        // The meta apply is the last of those records. Node 2's split puts generation 2's
        // first value on its second record, the parent's `RangeDescriptor`.
        let (named, landed) = (agreed.len(), agreed.len() + 2);
        agreed.extend(split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        for n in 1..=agreed.len() {
            let whole = folded(&agreed[..n]);
            let waiting = (named..landed).contains(&n);
            assert_eq!(whole.verdict(), Ok(()), "over the first {n}");
            assert_eq!(
                whole.meta().waiting(),
                usize::from(waiting),
                "over the first {n}"
            );
            assert_eq!(whole.ended().is_err(), waiting, "over the first {n}");
        }
        let (mut wrong, _) = a_wrong_right_half_restated_before_its_split_is_traced();
        wrong.insert(9, meta_naming(3, 4, 6, (b"m", b"y"), 2, &[1, 2, 3]));
        for records in [
            agreed,
            wrong,
            a_generation_no_apply_traces(b"a", b"m", &[1, 2, 3]),
        ] {
            for piece in 1..=3 {
                let mut checker = Checker::new(true);
                let mut fed = 0;
                for chunk in records.chunks(piece) {
                    checker.extend(chunk);
                    fed += chunk.len();
                    let whole = folded(&records[..fed]);
                    let at = format!("in pieces of {piece}, at {fed}");
                    assert_eq!(
                        checker.verdict_of(Fold::MetaNeverGoesBack),
                        whole.verdict_of(Fold::MetaNeverGoesBack),
                        "{at}"
                    );
                    assert_eq!(checker.verdict(), whole.verdict(), "{at}");
                    assert_eq!(checker.ended(), whole.ended(), "{at}");
                    assert_eq!(waits(checker.meta()), waits(whole.meta()), "{at}");
                }
            }
        }
    }

    #[test]
    fn a_meta_apply_that_names_a_lower_generation_for_a_key_is_a_violation() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"z", 1, &[1, 2, 3]));
        checker.push(&meta_applied(
            1,
            0,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        // On another node: one node holding the parent's whole span beside it is check
        // 8's (D-107). The parent shrinks there first, as a split's apply traces
        // it: two latest spans that overlap are check 19's (PROPOSED D-140).
        checker.push(&record(
            2,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 7,
                applied: 7,
                start: user_key(b"a"),
                end: user_key(b"k"),
                generation: 2,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        let mut higher = created(2, 3, b"k", b"z", 2, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause, floor_index, ..
        } = &mut higher.event
        {
            *cause = RangeCause::Split;
            *floor_index = 7;
        }
        checker.push(&higher);
        checker.push(&meta_applied(
            1,
            5,
            vec![(3, b"k", b"z", 2, vec![(b"k", b"z")])],
        ));
        // A resend of the parent's record wins nothing, and names no regression.
        checker.push(&meta_applied(1, 6, vec![(2, b"a", b"z", 1, vec![])]));
        checker.verdict().unwrap();
        // The variant: the stale parent takes the span back.
        checker.push(&meta_applied(
            1,
            7,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        assert!(checker.verdict().unwrap_err().contains("never falls"));
    }

    #[test]
    fn a_meta_apply_of_an_index_below_one_folded_is_compared_as_the_earlier_index() {
        // D-109: a re-seeded replica of the meta range restates the bootstrap's
        // index 0 after the split's update at index 5 was applied elsewhere; index 0
        // naming the parent's first generation is no fall from 5, and leaves 5's halves
        // standing.
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"z", 1, &[1, 2, 3]));
        checker.push(&meta_applied(
            1,
            0,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        // The split's two values at 5, traced on node 2: on node 1, which holds range 2
        // from its bootstrap, a second creation of it is check 8's (D-116).
        let mut left = created(2, 2, b"a", b"k", 2, &[1, 2, 3]);
        if let TraceEvent::RangeCreated { floor_index, .. } = &mut left.event {
            *floor_index = 5;
        }
        let mut right = created(2, 3, b"k", b"z", 2, &[1, 2, 3]);
        if let TraceEvent::RangeCreated {
            cause, floor_index, ..
        } = &mut right.event
        {
            *cause = RangeCause::Split;
            *floor_index = 5;
        }
        checker.push(&left);
        checker.push(&right);
        checker.push(&meta_applied(
            1,
            5,
            vec![
                (2, b"a", b"k", 2, vec![(b"a", b"k")]),
                (3, b"k", b"z", 2, vec![(b"k", b"z")]),
            ],
        ));
        checker.push(&meta_applied(
            3,
            0,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        checker.verdict().unwrap();
        // The re-seeded replica's own apply of 5 follows, as it catches up.
        checker.push(&meta_applied(
            3,
            5,
            vec![
                (2, b"a", b"k", 2, vec![(b"a", b"k")]),
                (3, b"k", b"z", 2, vec![(b"k", b"z")]),
            ],
        ));
        checker.verdict().unwrap();
        // 5's halves stand: a later index naming the parent's first generation over the
        // right half is still a fall.
        checker.push(&meta_applied(
            1,
            8,
            vec![(2, b"a", b"z", 1, vec![(b"k", b"z")])],
        ));
        assert!(checker.verdict().unwrap_err().contains("never falls"));
        // And an earlier index naming a higher generation than a later one folded is a
        // fall read the other way.
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"z", 1, &[1, 2, 3]));
        checker.push(&right);
        checker.push(&meta_applied(
            1,
            6,
            vec![(2, b"a", b"z", 1, vec![(b"a", b"z")])],
        ));
        checker.push(&meta_applied(
            2,
            5,
            vec![(3, b"k", b"z", 2, vec![(b"k", b"z")])],
        ));
        assert!(
            checker
                .verdict()
                .unwrap_err()
                .contains("from one meta index to the next")
        );
    }

    #[test]
    fn a_read_served_by_a_system_range_is_a_lookup_and_check_9_holds_it_to_nothing() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&read(1, 1, b"q", 3));
        checker.push(&read(1, 0, b"", 3));
        checker.verdict().unwrap();
    }

    fn pre_vote_granted(node: u64, range: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::RaftVote {
                server: node,
                range,
                term: 2,
                candidate: 1,
                granted: true,
                pre: true,
            },
        )
    }

    fn placeholder(node: u64, range: u64) -> TraceRecord {
        record(node, TraceEvent::RangeReplicaCreated { range })
    }

    fn removed(node: u64, range: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::RangeRemoved {
                range,
                generation: 4,
                incarnation: 9,
                cause: ananke_env::RangeRemovedCause::Collected,
                kept: None,
            },
        )
    }

    /// [`removed`], by a node that keeps the generation `at` of the answer.
    // D-211
    fn removed_at(node: u64, range: u64, at: u64) -> TraceRecord {
        let mut removal = removed(node, range);
        let TraceEvent::RangeRemoved { kept, .. } = &mut removal.event else {
            unreachable!()
        };
        *kept = Some(ananke_env::RemovalKept {
            seq: 1,
            excluded_at: at,
            term: 2,
            vote: None,
        });
        removal
    }

    fn readmission(server: u64, range: u64, term: u64) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftChangeAccepted {
                range,
                term,
                applied: 7,
                voters: vec![1, 2, 4],
            },
        )
    }

    fn readd_leader(server: u64, range: u64, term: u64) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                last_index: 7,
            },
        )
    }

    /// `server`'s configuration of `range`, a joint one if it has a new side.
    fn configured(server: u64, range: u64, old: &[u64], new: Option<&[u64]>) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftConfig {
                server,
                range,
                index: 8,
                old: old.to_vec(),
                new: new.unwrap_or(&[]).to_vec(),
                joint: new.is_some(),
                learners: vec![5],
            },
        )
    }

    fn in_role(server: u64, range: u64, term: u64, role: &'static str) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                received: None,
            },
        )
    }

    /// Check 15's own verdict on `records`.
    fn factor_kept(records: &[TraceRecord]) -> Result<(), String> {
        folded_for_moves(records).verdict_of(Fold::ReplicationFactor)
    }

    /// Check 15 on its shapes (Q32). Range 2 starts with three voters and node 1 leads it.
    /// A joint entry that replaces a voter keeps three on both sides. A follower's own
    /// undersized entry and another range's two voters are not judged. The same entry is a
    /// violation once node 1 holds it in office, or once the follower is elected with it.
    // D-168
    #[test]
    fn only_a_leaders_configuration_in_force_must_keep_the_factor_on_both_sides() {
        let full = [1, 2, 3];
        let short = [1, 2];
        let mut good = vec![
            created(1, 2, b"a", b"b", 1, &full),
            readd_leader(1, 2, 3),
            configured(1, 2, &full, Some(&[1, 2, 4])),
            configured(2, 2, &full, Some(&short)),
            configured(1, 9, &short, None),
        ];
        assert_eq!(factor_kept(&good), Ok(()));
        for change in [
            configured(1, 2, &full, Some(&short)),
            configured(1, 2, &full, Some(&[1, 2, 2])),
            configured(1, 2, &short, Some(&full)),
            configured(1, 2, &short, None),
            readd_leader(2, 2, 4),
        ] {
            let mut observed = folded_for_moves(&good);
            observed.push(&change);
            let error = observed.verdict_of(Fold::ReplicationFactor).unwrap_err();
            assert!(error.contains("of range 2"), "{error}");
            assert_eq!(observed.verdict(), Err(error.clone()));
            // Latched: neither a full configuration after it nor another short one changes it.
            observed.push(&configured(1, 2, &full, None));
            observed.push(&configured(1, 2, &[1], None));
            assert_eq!(observed.verdict_of(Fold::ReplicationFactor), Err(error));
        }
        // The leader crashes, and node 2 states two voters at its start and is elected:
        // the range had three, whoever led it.
        good.truncate(3);
        good.extend([
            crashed(1),
            configured(2, 2, &short, None),
            readd_leader(2, 2, 4),
        ]);
        assert!(factor_kept(&good).is_err());
        // A range that never had three may grow to them.
        let growing = [
            configured(1, 7, &short, None),
            readd_leader(1, 7, 1),
            configured(1, 7, &short, Some(&full)),
            configured(1, 7, &full, None),
        ];
        assert_eq!(factor_kept(&growing), Ok(()));
    }

    /// Office and history are a range's own. Node 1 leads range 2 with three voters. It also
    /// leads range 9 with two, and range 9 never had three. In range 5, which node 2 leads with
    /// three, node 1 only holds two. None of that is a violation.
    // D-168
    #[test]
    fn check_15_judges_each_range_by_its_own_leader_and_its_own_history() {
        let records = [
            configured(1, 2, &[1, 2, 3], None),
            readd_leader(1, 2, 3),
            configured(1, 9, &[1, 2], None),
            readd_leader(1, 9, 3),
            configured(2, 5, &[1, 2, 3], None),
            readd_leader(2, 5, 3),
            configured(1, 5, &[1, 2], None),
        ];
        assert_eq!(factor_kept(&records), Ok(()));
    }

    /// Node 1 leads range 2 with three voters, and then holds two. In office that is a
    /// violation. Once it has stepped down, started again, lost its replica, crashed or had its
    /// store refused, the two are only its own, and a violation if it is elected with them.
    /// The same events of another node, or of node 1 in another range, end nothing here, and
    /// neither does node 1's own term record as leader.
    // D-168
    #[test]
    fn check_15_judges_a_replica_for_as_long_as_it_is_in_office() {
        let office = [
            created(1, 2, b"a", b"b", 1, &[1, 2, 3]),
            readd_leader(1, 2, 3),
        ];
        let short = configured(1, 2, &[1, 2], None);
        for end in [
            in_role(1, 2, 4, "follower"),
            recovered(1, 2, 7),
            removed(1, 2),
            crashed(1),
            refused(1),
        ] {
            let mut records = [&office[..], &[end.clone(), short.clone()]].concat();
            assert_eq!(factor_kept(&records), Ok(()), "{end:?}");
            records.push(readd_leader(1, 2, 5));
            assert!(factor_kept(&records).is_err(), "{end:?}");
        }
        for other in [
            in_role(1, 2, 3, "leader"),
            in_role(1, 9, 4, "follower"),
            in_role(3, 2, 4, "follower"),
            recovered(1, 9, 7),
            recovered(3, 2, 7),
            removed(1, 9),
            removed(3, 2),
            crashed(3),
            refused(3),
        ] {
            let records = [&office[..], &[other.clone(), short.clone()]].concat();
            assert!(factor_kept(&records).is_err(), "{other:?}");
        }
    }

    /// A removal, a crash and a refused store also end what a replica held. Node 2 held three
    /// voters of range 2, and its replica is created again after that with two. Elected, it is
    /// judged by the two. What another node loses, or node 2 of another range, leaves node 2
    /// with what it holds. So do its own candidacy, which every election traces first, and its
    /// start, which end an office and nothing else.
    // D-168
    #[test]
    fn check_15_judges_a_replica_made_again_by_its_new_creation() {
        let full = [1, 2, 3];
        let led = [created(1, 2, b"a", b"b", 1, &full), readd_leader(1, 2, 3)];
        for end in [removed(2, 2), crashed(2), refused(2)] {
            let again = [
                created(2, 2, b"a", b"b", 1, &full),
                end.clone(),
                created(2, 2, b"a", b"b", 1, &[1, 2]),
                readd_leader(2, 2, 4),
            ];
            let error = factor_kept(&[&led[..], &again].concat()).expect_err("two voters");
            assert!(error.contains("leader 2 of range 2"), "{end:?}: {error}");
        }
        for other in [
            removed(2, 9),
            removed(3, 2),
            crashed(3),
            refused(3),
            in_role(2, 2, 4, "candidate"),
            recovered(2, 2, 7),
        ] {
            let held = [
                configured(2, 2, &[1, 2], None),
                other.clone(),
                readd_leader(2, 2, 4),
            ];
            let error = factor_kept(&[&led[..], &held].concat()).expect_err("two voters");
            assert!(error.contains("leader 2 of range 2"), "{other:?}: {error}");
        }
    }

    /// The first word on range 2 is a joint entry from three voters to two. The three were in
    /// force before it, so it is a violation on the leader that appends it, and on a follower
    /// that is elected with it.
    // D-168
    #[test]
    fn check_15_reads_the_three_voters_off_a_joint_entrys_old_side() {
        let shrinks = configured(1, 2, &[1, 2, 3], Some(&[1, 2]));
        let elected = readd_leader(1, 2, 3);
        for records in [[elected.clone(), shrinks.clone()], [shrinks, elected]] {
            assert!(factor_kept(&records).is_err(), "{records:?}");
        }
    }

    /// A checker that was not built for moves says `Ok` for check 15 having judged nothing,
    /// and says that it did not ask.
    // D-168
    #[test]
    fn check_15_is_asked_only_by_a_checker_for_moves() {
        let shrunk = [
            created(1, 2, b"a", b"b", 1, &[1, 2, 3]),
            readd_leader(1, 2, 3),
            configured(1, 2, &[1, 2], None),
        ];
        let (plain, moves) = (folded(&shrunk), folded_for_moves(&shrunk));
        assert_eq!(plain.verdict_of(Fold::ReplicationFactor), Ok(()));
        assert!(!plain.asks(Fold::ReplicationFactor));
        assert!(moves.verdict_of(Fold::ReplicationFactor).is_err());
        for fold in Fold::ALL {
            assert!(moves.asks(fold), "{fold}");
            assert!(!Checker::new(false).asks(fold), "{fold}");
            assert_eq!(plain.asks(fold), fold != Fold::ReplicationFactor, "{fold}");
        }
    }

    fn match_on(server: u64, range: u64, incarnation: u64) -> TraceRecord {
        record(
            server,
            TraceEvent::RaftMatchStarted {
                range,
                follower: 4,
                incarnation,
                matched: 7,
            },
        )
    }

    #[test]
    fn a_delayed_match_can_reach_the_readmitting_leader_before_the_new_replica_exists() {
        let history = [
            readd_leader(1, 2, 5),
            removed(4, 2),
            match_on(1, 2, 9),
            readmission(1, 2, 5),
        ];
        let mut checker = folded(&history);
        assert_eq!(checker.readd_window().first_delayed(), None);
        checker.push(&match_on(1, 3, 9));
        checker.push(&match_on(2, 2, 9));
        checker.push(&match_on(1, 2, 10));
        checker.readd_window().verdict().unwrap();
        let reset = record(
            1,
            TraceEvent::RaftProgressReset {
                range: 2,
                server: 1,
                follower: 4,
                incarnation: 9,
            },
        );
        checker.push(&reset);
        let first = checker.readd_window().first_delayed().unwrap();
        assert!(first.reset);
        assert_eq!((first.term, first.follower, first.incarnation), (5, 4, 9));
        checker.readd_window().verdict().unwrap();
        let delayed = match_on(1, 2, 9);
        checker.push(&delayed);
        let violation = checker.readd_window().verdict().unwrap_err();
        assert!(violation.contains("leader 1 in term 5 matched node 4 on collected incarnation 9"));
        let whole = folded(&[history.as_slice(), &[reset, delayed]].concat());
        assert_eq!(whole.readd_window().verdict(), Err(violation));
        assert_eq!(whole.readd_window().first_delayed(), Some(first));
    }

    #[test]
    fn election_uses_the_configuration_in_force_and_each_collection_closes_old_admissions() {
        let config = record(
            2,
            TraceEvent::RaftConfig {
                server: 2,
                range: 2,
                index: 8,
                old: vec![1, 2, 3],
                new: vec![1, 2, 4],
                joint: true,
                learners: vec![],
            },
        );
        let mut checker = folded(&[removed(4, 2), config, readd_leader(2, 2, 6)]);
        let mut collected_again = removed(4, 2);
        let TraceEvent::RangeRemoved { incarnation, .. } = &mut collected_again.event else {
            unreachable!()
        };
        *incarnation = 10;
        checker.push(&collected_again);
        checker.push(&readmission(2, 2, 5));
        checker.push(&match_on(2, 2, 9));
        checker.readd_window().verdict().unwrap();
        checker.push(&readd_leader(2, 2, 7));
        checker.push(&match_on(2, 2, 9));
        assert!(
            checker
                .readd_window()
                .verdict()
                .unwrap_err()
                .contains("term 7")
        );
        assert!(!checker.readd_window().first_delayed().unwrap().reset);
    }

    #[test]
    fn a_recreated_replica_cannot_reuse_any_of_its_collected_incarnations() {
        let retired = removed(4, 2);
        let mut born = created(4, 2, b"a", b"z", 5, &[1, 2, 3]);
        let fresh = folded(&[retired.clone(), born.clone()]);
        fresh.readd_window().verdict().unwrap();
        let TraceEvent::RangeCreated { incarnation, .. } = &mut born.event else {
            unreachable!()
        };
        *incarnation = 9;
        folded(&[removed(4, 3), removed(3, 2), born.clone()])
            .readd_window()
            .verdict()
            .unwrap();
        let reused = folded(&[retired, born]);
        assert!(
            reused
                .readd_window()
                .verdict()
                .unwrap_err()
                .contains("created with collected incarnation 9")
        );
    }

    #[test]
    fn deriving_the_stream_again_reuses_the_collected_incarnation_after_restart() {
        use crate::range_variant::{RangeVariant, RangeVariants};
        use ananke_env::sim::{Sim, SimConfig};
        let reset = RangeVariants::of(&[RangeVariant::IncarnationFromRangeStream]);
        let continuing = RangeVariants::of(&[RangeVariant::IncarnationPerRangeStream]);
        for seed in 0..20 {
            for variants in [RangeVariants::correct(), continuing, reset] {
                let mut sim = Sim::new(SimConfig::new(seed));
                let node = sim.add_node();
                let first = variants.new_incarnation(&sim.env(node), 2);
                sim.crash(node);
                sim.restart(node);
                let second = variants.new_incarnation(&sim.env(node), 2);
                let mut retired = removed(1, 2);
                let TraceEvent::RangeRemoved { incarnation, .. } = &mut retired.event else {
                    unreachable!()
                };
                *incarnation = first;
                let mut birth = created(1, 2, b"a", b"z", 5, &[1, 2, 3]);
                let TraceEvent::RangeCreated { incarnation, .. } = &mut birth.event else {
                    unreachable!()
                };
                *incarnation = second;
                let history = [retired, birth];
                let whole = folded(&history);
                let mut incremental = Checker::new(true);
                for event in &history {
                    incremental.push(event);
                }
                assert_eq!(whole.readd_window().collections(), (1, 1));
                let verdict = whole.readd_window().verdict();
                assert_eq!(incremental.readd_window().verdict(), verdict);
                if variants == reset {
                    assert_eq!(first, second);
                    assert!(
                        verdict
                            .unwrap_err()
                            .contains("created with collected incarnation")
                    );
                } else {
                    assert_ne!(first, second);
                    verdict.unwrap();
                }
            }
        }
    }

    /// Check 20 over `records`, the fold alone.
    fn check_20(records: &[TraceRecord]) -> Result<(), String> {
        let mut fold = PlaceholderVotesOnce::default();
        for record in records {
            fold.push(record);
        }
        fold.verdict()
    }

    /// A restart's `RangesRestated` is a replica's evidence where no `RangeCreated` is in
    /// the trace (seed 3291, D-113 §5), and of that node and those ranges alone.
    // D-113
    #[test]
    fn check_20_takes_a_range_a_restart_restated_as_held_and_no_other() {
        check_20(&[restated(3, &[2, 30]), pre_vote_granted(3, 30)])
            .expect("node 3 restated a replica of 30, durable before its creation was traced");

        let unnamed = check_20(&[restated(3, &[2]), pre_vote_granted(3, 30)]).unwrap_err();
        assert!(
            unnamed.contains("from a node that holds no replica of it"),
            "a restatement that does not name 30 is no evidence of it: {unnamed}"
        );
        let elsewhere = check_20(&[restated(2, &[30]), pre_vote_granted(3, 30)]).unwrap_err();
        assert!(
            elsewhere.contains("node 3 granted range 30's"),
            "another node's restatement is no evidence of this one's replica: {elsewhere}"
        );
    }

    /// The pair's other half on hand-written records: what the variant does, a placeholder
    /// granting, is still a violation beside a restatement, before it and after it.
    // D-113
    #[test]
    fn check_20_names_a_placeholders_grant_whatever_was_restated() {
        let after = check_20(&[
            restated(3, &[2]),
            placeholder(3, 30),
            pre_vote_granted(3, 30),
        ])
        .unwrap_err();
        assert!(after.contains("from its placeholder"), "{after}");
        // Node 3 made a placeholder and then restated the replica the split left durable:
        // the replica holds it now, and the placeholder went with the crash.
        check_20(&[
            placeholder(3, 30),
            restated(3, &[30]),
            pre_vote_granted(3, 30),
        ])
        .expect("the replica grants, not the placeholder before it");
        // Nor does a restatement outlive the replica's removal.
        let gone = check_20(&[
            restated(3, &[30]),
            removed(3, 30),
            placeholder(3, 30),
            pre_vote_granted(3, 30),
        ])
        .unwrap_err();
        assert!(gone.contains("from its placeholder"), "{gone}");
    }

    fn refused(node: u64) -> TraceRecord {
        record(
            node,
            TraceEvent::RaftRefused {
                server: node,
                reason: "the store lost state".to_owned(),
            },
        )
    }

    /// Issue #221's plant on hand-written records: a refused node's placeholder of a range
    /// it held before its loss, granting. Held by a restatement before the refusal and by a
    /// creation before it, the grant is a placeholder's and caught; the fold kept the range
    /// held across the refusal until PROPOSED D-136, and was `Ok` on both.
    // PROPOSED(D-136)
    #[test]
    fn check_20_names_a_refused_nodes_placeholders_grant_for_a_range_it_held_before_its_loss() {
        let restated_before = check_20(&[
            restated(3, &[2, 30]),
            refused(3),
            restated(3, &[2]),
            placeholder(3, 30),
            pre_vote_granted(3, 30),
        ])
        .unwrap_err();
        assert!(
            restated_before.contains("node 3 granted range 30's pre-vote")
                && restated_before.contains("from its placeholder"),
            "a restatement before the refusal is no evidence of a replica after it: \
             {restated_before}"
        );
        let created_before = check_20(&[
            created(3, 30, b"m", b"z", 2, &[1, 2, 3]),
            refused(3),
            placeholder(3, 30),
            pre_vote_granted(3, 30),
        ])
        .unwrap_err();
        assert!(
            created_before.contains("from its placeholder"),
            "nor is a creation before it: {created_before}"
        );
        // Only the refused node's: another node's refusal ends nothing on node 3.
        check_20(&[restated(3, &[30]), refused(2), pre_vote_granted(3, 30)])
            .expect("node 2's loss is not node 3's");
    }

    /// The pair's other half: what the correct node does after its refusal. Its re-seed's
    /// start restates the system ranges it writes a descriptor for, and an install traces a
    /// re-seeded user range's `RangeCreated` anew; each is held again from there.
    // PROPOSED(D-136)
    #[test]
    fn check_20_takes_what_a_refused_node_restates_or_creates_after_its_loss_as_held() {
        check_20(&[
            restated(3, &[0, 1, 30]),
            refused(3),
            restated(3, &[0, 1]),
            pre_vote_granted(3, 1),
        ])
        .expect("the re-seed restated range 1 after the refusal");
        check_20(&[
            restated(3, &[0, 1, 30]),
            refused(3),
            restated(3, &[0, 1]),
            created(3, 30, b"m", b"z", 2, &[1, 2, 3]),
            pre_vote_granted(3, 30),
        ])
        .expect("the install created range 30 after the refusal");
        // A crash, unlike a refusal, ends no replica.
        check_20(&[restated(3, &[30]), crashed(3), pre_vote_granted(3, 30)])
            .expect("a replica outlives its node's crash");
    }

    /// A split's records on node `on` with its right half written as `SplitLeavesGap`
    /// writes it, one key past the split key: `[succ(key), end)` (PROPOSED D-140).
    #[allow(clippy::too_many_arguments)]
    fn a_split_leaving_a_gap(
        on: u64,
        parent: u64,
        index: u64,
        term: u64,
        key: &[u8],
        start: &[u8],
        end: &[u8],
        generation: u64,
        right: u64,
    ) -> Vec<TraceRecord> {
        let mut records =
            split_records(on, parent, index, term, key, start, end, generation, right);
        if let TraceEvent::RangeCreated { start, .. } = &mut records[2].event {
            let mut past = start.to_vec();
            past.push(0);
            *start = Bytes::from(past);
        }
        records
    }

    /// Check 19's pair on records written by hand (PROPOSED D-140): a split in shape
    /// tiles the keyspace on every replica, and the same split with its right half
    /// written one key short leaves the split key in no range, which the fold sees at the
    /// split's apply — the first `RaftApply` of a range command after the gap — and not
    /// before it, at a client command's apply. Check 18's split clause sees the short
    /// right half at that same apply, and the checker's verdict names it, check 19 being
    /// asked last.
    // PROPOSED(D-140)
    #[test]
    fn a_split_that_leaves_a_key_in_no_range_is_caught_by_check_19_at_its_apply() {
        let mut tiled = Checker::new(true);
        tiled.extend(&before_a_split());
        tiled.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        tiled.extend(&split_records(2, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        tiled.push(&applied(1, 6, 10, b"q", ApplyEffect::Applied));
        assert_eq!(tiled.verdict_of(Fold::Tiling), Ok(()));
        tiled.verdict().unwrap();

        let mut gap = Checker::new(true);
        gap.extend(&before_a_split());
        let records = a_split_leaving_a_gap(1, 2, 9, 2, b"m", b"a", b"z", 1, 6);
        gap.extend(&records[..3]);
        assert_eq!(
            gap.verdict_of(Fold::Tiling),
            Ok(()),
            "a gap is judged at a range command's apply and not before it"
        );
        gap.push(&applied(1, 2, 8, b"c", ApplyEffect::Applied));
        assert_eq!(
            gap.verdict_of(Fold::Tiling),
            Ok(()),
            "a client command's apply is not a range command's"
        );
        gap.push(&records[3]);
        let nineteen = gap.verdict_of(Fold::Tiling).unwrap_err();
        assert!(nineteen.starts_with(Fold::Tiling.words()), "{nineteen}");
        assert!(
            nineteen.contains(&format!("{:?}..", user_key(b"m"))),
            "the gap begins at the split key: {nineteen}"
        );
        assert!(nineteen.contains("index 9"), "{nineteen}");
        let eighteen = gap.verdict_of(Fold::SplitLineage).unwrap_err();
        assert_eq!(gap.verdict(), Err(eighteen), "check 19 is asked last");
        for (fold, verdict) in gap.verdicts() {
            if !matches!(fold, Fold::Tiling | Fold::SplitLineage) {
                assert_eq!(verdict, Ok(()), "{fold}");
            }
        }
        assert_eq!(
            Fold::Tiling.to_string(),
            "check 19 (ranges tile the keyspace)"
        );
    }

    /// The keyspace is what the bootstrap's creations cover, and a span between two of
    /// them is no range's to hold: two user ranges apart, a refused range command applied
    /// beside them, no gap; one of them shrunk by a change of its descriptor, the next
    /// range command's apply finds the part it let go (PROPOSED D-140).
    // PROPOSED(D-140)
    #[test]
    fn check_19_asks_the_keyspace_the_bootstrap_made_addressable_and_no_more() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"c", 1, &[1, 2, 3]));
        checker.push(&created(1, 3, b"x", b"z", 1, &[1, 2, 3]));
        checker.push(&applied(1, 2, 1, b"a", ApplyEffect::Refused));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
        checker.push(&record(
            1,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 2,
                applied: 2,
                start: user_key(b"a"),
                end: user_key(b"b"),
                generation: 2,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        checker.push(&applied(1, 3, 1, b"x", ApplyEffect::Took));
        let gap = checker.verdict_of(Fold::Tiling).unwrap_err();
        assert!(
            gap.contains(&format!("{:?}..{:?}", user_key(b"b"), user_key(b"c"))),
            "{gap}"
        );
    }

    /// A range's latest value is the one at the highest index check 7's map holds, not
    /// the last one traced: a lagging replica's first apply of an index below a split,
    /// traced after the split, puts a value there that is not the range's descriptor now,
    /// and its span would set the parent back over its right half (PROPOSED D-140).
    // PROPOSED(D-140)
    #[test]
    fn a_value_traced_late_below_a_split_does_not_move_its_ranges_latest_span() {
        let mut checker = Checker::new(true);
        checker.extend(&before_a_split());
        checker.extend(&split_records(1, 2, 9, 2, b"m", b"a", b"z", 1, 6));
        // Node 3's first apply of range 2's index 5, after node 1 traced the split at 9:
        // a change of range 2's descriptor at 5 that kept its span.
        checker.push(&record(
            3,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 5,
                applied: 5,
                start: user_key(b"a"),
                end: user_key(b"z"),
                generation: 1,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        checker.push(&applied(1, 6, 10, b"q", ApplyEffect::Took));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
    }

    /// Two ranges whose latest spans overlap, each on a node of its own so that check 8
    /// sees nothing: check 19 sees it at the record that made the overlap, and the
    /// checker's verdict names it, no other fold having anything (PROPOSED D-140).
    // PROPOSED(D-140)
    #[test]
    fn two_latest_spans_that_overlap_are_caught_by_check_19_where_no_other_fold_sees_it() {
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"z", 1, &[1, 2, 3]));
        checker.verdict().unwrap();
        checker.push(&created(2, 3, b"k", b"z", 1, &[1, 2, 3]));
        let nineteen = checker.verdict_of(Fold::Tiling).unwrap_err();
        assert!(nineteen.contains("overlaps range 2's"), "{nineteen}");
        assert_eq!(checker.verdict(), Err(nineteen));
        assert_eq!(checker.verdict_of(Fold::Overlap), Ok(()), "one node each");
    }

    /// A range merged away leaves the tiling at the first `RangeMerged` that names it
    /// as `right`, so the left range's grown span overlaps nothing; a later new value of
    /// it brings it back (SHARD.md §8, check 19). Merge is Stage E's, and these records
    /// stand in for what its apply will trace (PROPOSED D-140).
    // PROPOSED(D-140)
    #[test]
    fn a_range_merged_away_leaves_the_tiling_until_a_later_value_of_it() {
        let grown = |index: u64| {
            record(
                1,
                TraceEvent::RangeDescriptor {
                    range: 2,
                    index,
                    applied: index,
                    start: user_key(b"a"),
                    end: user_key(b"z"),
                    generation: 2,
                    voters: vec![1, 2, 3],
                    state: RangeState::Live,
                },
            )
        };
        let merged = record(
            1,
            TraceEvent::RangeMerged {
                range: 2,
                right: 3,
                begun: 4,
                index: 5,
                right_index: 3,
                right_generation: 1,
                right_applied: 3,
            },
        );
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&created(1, 3, b"k", b"z", 1, &[1, 2, 3]));
        checker.push(&merged);
        checker.push(&grown(5));
        checker.push(&applied(1, 2, 5, b"a", ApplyEffect::Took));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
        // Range 3 traced anew: back in the tiling, over range 2's grown span.
        checker.push(&record(
            2,
            TraceEvent::RangeDescriptor {
                range: 3,
                index: 9,
                applied: 9,
                start: user_key(b"k"),
                end: user_key(b"z"),
                generation: 2,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        let back = checker.verdict_of(Fold::Tiling).unwrap_err();
        assert!(back.contains("range 3's latest span"), "{back}");
        // Without the merge, the grown span overlaps range 3 at once.
        let mut unmerged = Checker::new(true);
        unmerged.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        unmerged.push(&created(1, 3, b"k", b"z", 1, &[1, 2, 3]));
        unmerged.push(&grown(5));
        assert!(unmerged.verdict_of(Fold::Tiling).is_err());
    }

    /// A merged range's value traced late for an index below the merge — a replica of it
    /// tracing its first apply of an entry after another node's `RangeMerged` — is not the
    /// range's descriptor now and does not bring it back, as a late value below a split
    /// does not move its parent's span: only a value above the `Subsume` index the merge
    /// names does (PROPOSED D-140).
    // PROPOSED(D-140)
    #[test]
    fn a_value_traced_late_below_a_merge_does_not_bring_its_range_back() {
        let right = |node: u64, index: u64| {
            record(
                node,
                TraceEvent::RangeDescriptor {
                    range: 3,
                    index,
                    applied: index,
                    start: user_key(b"k"),
                    end: user_key(b"z"),
                    generation: 1,
                    voters: vec![1, 2, 3],
                    state: RangeState::Live,
                },
            )
        };
        let mut checker = Checker::new(true);
        checker.push(&created(1, 2, b"a", b"k", 1, &[1, 2, 3]));
        checker.push(&created(1, 3, b"k", b"z", 1, &[1, 2, 3]));
        checker.push(&right(1, 4));
        checker.push(&record(
            1,
            TraceEvent::RangeMerged {
                range: 2,
                right: 3,
                begun: 4,
                index: 5,
                right_index: 4,
                right_generation: 1,
                right_applied: 4,
            },
        ));
        checker.push(&record(
            1,
            TraceEvent::RangeDescriptor {
                range: 2,
                index: 5,
                applied: 5,
                start: user_key(b"a"),
                end: user_key(b"z"),
                generation: 2,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        ));
        checker.push(&applied(1, 2, 5, b"a", ApplyEffect::Took));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
        // Node 2's first apply of range 3's index 2, traced after the merge: a new value in
        // check 7's map, below the merge.
        checker.push(&right(2, 2));
        assert_eq!(checker.verdict_of(Fold::DescriptorAgreement), Ok(()));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
        checker.push(&applied(1, 2, 6, b"a", ApplyEffect::Took));
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
    }

    #[test]
    fn an_inactive_checker_folds_nothing() {
        let mut checker = Checker::new(false);
        checker.push(&applied(1, 3, 1, b"q", ApplyEffect::Applied));
        checker.verdict().unwrap();
        assert!(checker.descriptors().is_empty());
    }
}

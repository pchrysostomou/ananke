//! The safety properties of Figure 3 of the paper, as folds over the trace (RAFT.md
//! §2). Each takes every event of a run so far and returns the first violation, so a
//! sweep can run them after every crash and at the end, and a unit test over a
//! handful of cores can run them over the outputs it collected.
//!
//! Three more folds make the rules behind the properties visible in the trace. A
//! server traces `RaftAppend` only once the entry is durable, so [`commit_majority`]
//! can ask whether every entry a leader committed was durable on a majority when it
//! did, which is what a server that sends before it persists breaks. It asks for
//! stores and not for servers: a store that a re-seed built stands in for the one
//! its server lost only once a leader has committed an entry made after the loss
//! (D-212), which is what a leader that counts such a follower at once breaks. A server's
//! commit index only ever covers entries every later leader holds, so
//! [`committed_never_truncated`] asks that no server truncates below its own commit
//! index, which is what a follower that truncates on every append breaks. And a
//! leader advances its commit index only to an entry of its own term (§5.4.2), so
//! [`commit_by_current_term`] asks exactly that of every leader's commit, which is
//! what a leader that commits by count alone breaks: the Figure 8 window, between a
//! follower matching older entries and matching the leader's own, is a few
//! milliseconds wide and needs no crash to be seen.
//!
//! Two more ask what a leader rests on when it counts a server that lost its store (D-212):
//! [`no_vote_after_a_loss`], that such a server votes in no group again and leads none
//! (D-035), and [`settled_once`], that no store is told twice that its loss is settled.
//!
//! # Every check is keyed by its group
//!
//! A node runs a Raft group per range (SHARD.md §4), and one trace holds every
//! group's events: each names its group, as [`TraceEvent::RaftLeader`]'s `range`
//! does. Every property of Figure 3 is a property *of one group*, so every map
//! below is keyed by [`Group`] first (SHARD.md §8, checks 1 to 4): the leader of
//! each (group, term), the log and snapshot floor of each (group, server), the
//! committed set of each group, and what each group's index applied as. A check
//! keyed by term, server or index alone would read two groups electing in one term
//! as two leaders of it, two replicas' unrelated logs as one, and two groups'
//! entries at index 1 as the same entry — and with one group per trace it would
//! never say so, since every event carries the same group. The crate names no
//! range: a group is an opaque id here, [`crate::node::SINGLE_GROUP`] while a
//! server runs one, and what a range's replicas hold when a node runs many
//! (SHARD.md §11, raft 12).
//!
//! Two of the events a group's state is keyed by name their range and no server —
//! `RangeCreated` and `RangeRemoved` are recorded with their node, as every record
//! is (SHARD.md §8) — so the checker is fed [`Traced`], the event with the node
//! that traced it beside it. A `&TraceEvent` converts into one with no node, which
//! is every caller that has only the events: a `RangeCreated` fed that way names no
//! replica and is skipped.
//!
//! # The checker keeps its state
//!
//! A sweep that folds every check over the whole trace every few slices pays for
//! the whole trace at every look, and a run costs time quadratic in its length
//! (issue #25, D-046). [`Checker`] is the same folds with their state kept
//! across calls — the reconstructed logs, the leaders per term, the committed set,
//! the applied map, the snapshot floors, the configuration in force — so a slice
//! costs only its own new events. It is the one implementation: every function in
//! this module but two drives a [`Checker`] and reads one of its verdicts, so what the
//! sweep sees at a slice boundary and what [`all`] says over the whole trace are
//! the same fold reporting the same violation in the same words. The two are
//! [`no_vote_after_a_loss`] and [`settled_once`], which are asked of a whole run and never
//! at a slice.
//!
//! # What a record costs
//!
//! A record about one replica costs a check as much in a run of a thousand ranges as in a run
//! of one: the check looks at that range's replicas and at no other's, and at no entry of a
//! log that it has looked at before for the same reason. The state is kept in the counting
//! maps of [`crate::steps`], and `sim/tests/steps.rs` holds the count at 10, 100 and 1,000
//! ranges (D-248). Three kinds of record cost more, by what they say:
//!
//! - `NodeCrashed` and `RaftRefused` speak of every replica of a node. They walk every replica
//!   there is.
//! - `RaftLeader` asks about every entry that its group has committed.
//! - `RaftRecovered` accounts for every entry that the restart applied unseen.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{ApplyEffect, TraceEvent};

use crate::message::Message;
use crate::steps::{Map, Set};
use crate::types::{Index, Term};

/// The group a check's state is keyed by (SHARD.md §8): the `range` every
/// `Raft*` event about a replica carries. This crate names no range — the group is
/// an opaque id, [`crate::node::SINGLE_GROUP`] while a server runs one group and a
/// range id when a node runs many (SHARD.md §11, raft 12).
// PROPOSED(D-071): checks 1 to 4 keyed by group.
pub type Group = u64;

/// One trace record as the checks read it: the event, and the node that traced it.
///
/// Every `Raft*` event about a replica names its server. The two range events the
/// checks fold — `RangeCreated`, which sets a replica's floor, and `RangeRemoved`,
/// which ends a replica's memory — name their range and their node alone
/// (SHARD.md §8), so the checker is given the node beside the event. A
/// `&TraceEvent` converts into a `Traced` with no node, which is what every caller
/// holding only the events gets; the two range events are skipped there, since
/// without a node they name no replica.
// PROPOSED(D-071): checks 1 to 4 keyed by group.
#[derive(Clone, Copy, Debug)]
pub struct Traced<'a> {
    /// The node that traced the event, where the trace records one.
    pub node: Option<u64>,
    /// The event.
    pub event: &'a TraceEvent,
}

impl<'a> Traced<'a> {
    /// The event as `node` traced it.
    #[must_use]
    pub fn new(node: Option<u64>, event: &'a TraceEvent) -> Self {
        Self { node, event }
    }
}

impl<'a> From<&'a TraceEvent> for Traced<'a> {
    fn from(event: &'a TraceEvent) -> Self {
        Self { node: None, event }
    }
}

/// One server's log as the trace shows it: index to (term, payload hash).
type Log = Map<Index, (Term, u64)>;

/// A configuration in force on one replica: the voters, and the new voters while it
/// is joint.
type Config = (Vec<u64>, Option<Vec<u64>>);

/// Every replica's log and snapshot floor as the trace shows them (RAFT.md §2),
/// keyed by (group, server): an installed snapshot replaces the log prefix at or
/// below its last index, and either kind of snapshot means the replica durably
/// holds the committed prefix through it. A `RangeCreated` sets the floor the same
/// way (SHARD.md §8, check 2), so a group born at a split starts at its floor with
/// no log below it.
#[derive(Default)]
struct Logs {
    // D-248: one group's replicas stand together in both maps, so what asks about a group
    // reads its own part ([`replicas_of`]).
    logs: Map<(Group, u64), Log>,
    /// Per replica, the last snapshot's (last index, last term).
    floor: Map<(Group, u64), (Index, Term)>,
}

/// The keys of a group's replicas, in a map keyed by (group, server).
// D-248
fn replicas_of(group: Group) -> std::ops::RangeInclusive<(Group, u64)> {
    (group, 0)..=(group, u64::MAX)
}

impl Logs {
    /// Replays one append, truncation, snapshot or creation into the logs. A
    /// snapshot must agree with any entry another replica of the same group holds
    /// at its last index, the log-matching check at the boundary the prefix no
    /// longer shows.
    fn replay(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            } => {
                self.logs
                    .entry((*range, *server))
                    .or_default()
                    .insert(*index, (*entry_term, *hash));
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                self.logs
                    .entry((*range, *server))
                    .or_default()
                    .cut_from(from_index);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                taken,
            } => {
                self.snapshot(*range, *server, *last_index, *last_term, !*taken)?;
            }
            // SHARD.md §8, check 2: a `RangeCreated` sets its replica's floor as an
            // installed snapshot does, so a range born at a split has a log that
            // starts at the floor its creation names and nothing below it. The node
            // the record carries is the replica's; a creation fed without one names
            // no replica and sets no floor.
            TraceEvent::RangeCreated {
                range,
                floor_index,
                floor_term,
                ..
            } => {
                if let Some(server) = traced.node {
                    // A creation is a new store: whatever the view held of the replica was
                    // the store a refusal lost (D-077), and a re-seed's floor can lie below
                    // an entry of it. The sharded sweep's seed 707 re-seeds node 1 at 112
                    // over a log that stopped at 120, whose prefix the restart had already
                    // compacted to 119: the view kept 120 and lost what is below it, so the
                    // next leader's 120 read as agreeing with a neighbour that differs at
                    // 119. Nothing is compared against a store that no longer exists.
                    // PROPOSED(D-131)
                    self.logs.remove(&(*range, server));
                    self.snapshot(*range, server, *floor_index, *floor_term, true)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// One replica's floor moving to `(last_index, last_term)`. `replaces` is an
    /// install's or a creation's: the store is the checkpoint now, so the floor is
    /// exactly the new one, lower or higher than before — a re-seeded server's
    /// earlier floor belonged to the store it lost (the nightly's seed 7381,
    /// D-030) — and the log prefix it covers is gone with the old store. A
    /// snapshot the replica took itself only ever raises the floor.
    fn snapshot(
        &mut self,
        group: Group,
        server: u64,
        last_index: Index,
        last_term: Term,
        replaces: bool,
    ) -> Result<(), String> {
        // Two snapshots of one group cover committed prefixes, so at one index
        // their terms agree: the log-matching check at a boundary the logs no
        // longer show. An uncommitted entry another log holds at this index may
        // legitimately differ; the applied entries may not, which state machine
        // safety checks. Two *groups* share nothing at an index, so the comparison
        // is within the group.
        for (&(_, other), &(index, term)) in self.floor.range(replicas_of(group)) {
            if index == last_index && term != last_term {
                return Err(format!(
                    "log matching: server {server}'s snapshot at index {last_index} of group {group} has term {last_term} but server {other}'s snapshot there has term {term}"
                ));
            }
        }
        let floor = self.floor.entry((group, server)).or_default();
        if replaces {
            *floor = (last_index, last_term);
            self.logs
                .entry((group, server))
                .or_default()
                .cut_through(&last_index);
        } else if last_index >= floor.0 {
            *floor = (last_index, last_term);
        }
        Ok(())
    }

    fn log(&self, group: Group, server: u64) -> Option<&Log> {
        self.logs.get(&(group, server))
    }

    /// The replica's snapshot floor: it durably holds the committed prefix through
    /// this index.
    fn floor_of(&self, group: Group, server: u64) -> Index {
        self.floor
            .get(&(group, server))
            .map_or(0, |&(index, _)| index)
    }

    /// Whether `server` durably holds `entry` at `index` of `group`: in its log, or
    /// inside its snapshot, which carries the committed prefix by construction.
    fn holds(&self, group: Group, server: u64, index: Index, entry: (Term, u64)) -> bool {
        if self.floor_of(group, server) >= index {
            return true;
        }
        self.logs
            .get(&(group, server))
            .is_some_and(|log| log.get(&index) == Some(&entry))
    }

    /// What the trace shows of `server`'s replica of `group` at `index`: the entry,
    /// the compacted prefix standing in for it, or nothing. Index 0 counts as
    /// covered: every log agrees before its first entry.
    fn at(&self, group: Group, server: u64, index: Index) -> Cell {
        if index <= self.floor_of(group, server) || index == 0 {
            return Cell::Covered;
        }
        match self
            .logs
            .get(&(group, server))
            .and_then(|log| log.get(&index))
        {
            Some(&entry) => Cell::Entry(entry),
            None => Cell::Absent,
        }
    }

    /// Every server the trace shows a log or a snapshot of `group` for.
    fn servers(&self, group: Group) -> BTreeSet<u64> {
        let logs = self.logs.range(replicas_of(group)).map(|(on, _)| on);
        let floors = self.floor.range(replicas_of(group)).map(|(on, _)| on);
        logs.chain(floors).map(|&(_, server)| server).collect()
    }
}

/// One position of one replica's log as [`Logs::at`] shows it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cell {
    /// The entry, as (term, hash).
    Entry((Term, u64)),
    /// Inside the replica's compacted prefix: committed there by construction, so
    /// it agrees with anything.
    Covered,
    /// Not held.
    Absent,
}

impl Cell {
    /// Whether two positions can belong to logs that agree: an entry against an
    /// entry must be the same one; a compacted prefix agrees with anything; a
    /// missing entry disagrees with a held one.
    fn agrees(self, other: Cell) -> bool {
        match (self, other) {
            (Cell::Covered, _) | (_, Cell::Covered) => true,
            (Cell::Entry(a), Cell::Entry(b)) => a == b,
            (Cell::Absent, Cell::Absent) => true,
            (Cell::Entry(_), Cell::Absent) | (Cell::Absent, Cell::Entry(_)) => false,
        }
    }
}

/// Whether a store with this log and this snapshot floor holds `entry` at `index`. Where the
/// view still shows an entry inside a prefix that the replica compacted itself, that entry is
/// compared like any other. Such a prefix was committed, but the commit check may ask about
/// another entry at the same index: a deposed leader's, that it commits beside the one the
/// group has (#348). A prefix that came as a snapshot shows no entries, and is taken to hold
/// what is asked for.
// D-212
fn held(log: Option<&Log>, floor: Index, index: Index, entry: (Term, u64)) -> bool {
    log.and_then(|log| log.get(&index))
        .map_or(floor >= index, |&shown| shown == entry)
}

/// What one index of one group applied as (SHARD.md §8, check 4): the entry, and
/// what applying it did. `effect` is `None` for an apply the trace shows no effect
/// for — the entries a restart's recovered applied index accounts for are read from
/// the replica's log, which holds the entry and not what applying it did — and a
/// `None` agrees with anything and is filled in by the first apply that names one.
#[derive(Clone, Copy, PartialEq, Eq)]
struct AppliedEntry {
    term: Term,
    hash: u64,
    effect: Option<ApplyEffect>,
}

/// What state machine safety has seen applied: per group, each index once per
/// replica, in order, and the same entry to the same effect on every replica of
/// that group.
#[derive(Default)]
struct Applied {
    by_index: Map<(Group, Index), AppliedEntry>,
    last: Map<(Group, u64), Index>,
}

impl Applied {
    fn record(
        &mut self,
        group: Group,
        server: u64,
        index: Index,
        entry: AppliedEntry,
    ) -> Result<(), String> {
        let previous = self.last.get(&(group, server)).copied().unwrap_or(0);
        if index != previous + 1 {
            return Err(format!(
                "state machine safety: server {server} applied index {index} of group {group} after {previous}"
            ));
        }
        self.last.insert((group, server), index);
        let Some(other) = self.by_index.get(&(group, index)).copied() else {
            self.by_index.insert((group, index), entry);
            return Ok(());
        };
        if (other.term, other.hash) != (entry.term, entry.hash) {
            // The comparison is of (term, payload), so the message names both: a
            // disagreement over the payload alone read as "term 1 ... and term 1".
            return Err(format!(
                "state machine safety: index {index} of group {group} was applied as term {} payload {:#x} on one server and term {} payload {:#x} on server {server}",
                other.term, other.hash, entry.term, entry.hash
            ));
        }
        match (other.effect, entry.effect) {
            (Some(one), Some(another)) if one != another => {
                return Err(format!(
                    "state machine safety: index {index} of group {group} was applied to effect {} on one server and {} on server {server}",
                    one.as_str(),
                    another.as_str()
                ));
            }
            (None, Some(_)) => {
                self.by_index.insert((group, index), entry);
            }
            _ => {}
        }
        Ok(())
    }
}

/// One store of a replica, as the trace showed it when a refusal took it: its entries, and
/// the index that its snapshot reached.
// D-212
struct Held {
    log: Log,
    floor: Index,
}

/// A replica that lost its store, for the commit check.
///
/// The first store is the one that voted. What it held when it was lost stays counted: the
/// replica may have acknowledged an entry before the loss, its answer may still be on the
/// way, and every vote it gave after it had the entry went to a log that has the entry too.
///
/// What a later store of the same replica holds is another matter. The first one may have
/// voted for a candidate of a higher term, which the committing leader has not heard of and
/// whose log lacks the entry (#348). So a later store counts only from the commit, without
/// it, of an entry that a leader made after the loss. No candidate that the lost store voted
/// for holds that entry, so none of them can win any more.
///
/// The check asks for that reason and not for the way a leader sees to it: it does not read
/// [`TraceEvent::RaftFenced`].
// D-212
#[derive(Default)]
struct Loss {
    /// Whether the first of `stores` could vote. A replica that came to a server after that
    /// server's first refusal stands on an engine that a re-seed built and is quarantined
    /// from its start (D-109, D-130), so the loss of such a store takes no vote with it.
    could_vote: bool,
    /// What each store held when it was lost, the first one first. No store after the first
    /// ever voted (D-035), so what one of those had acknowledged is counted as if it were
    /// still there, once the later ones count at all.
    stores: Vec<Held>,
    /// Per leader, its term and the first entry that it appended after the loss.
    since: Map<u64, (Term, Index)>,
    /// The lowest term in which a leader has committed such an entry. The later stores count
    /// for the leaders of that term and of every later one. For the leader of an older term
    /// a vote of the lost store in between is as dangerous as before.
    cleared: Option<Term>,
}

/// One check's verdict: `None` while it holds, and its first violation once it
/// fails. A fold returns at its first violation, so no later event can change a
/// check's answer: once it has one, the check consumes no more events, and the
/// message it holds is the one it would report over any longer prefix.
type Verdict = Option<String>;

/// Where each check stands, in the order [`all`] runs them, the commit-majority
/// check last.
#[derive(Default)]
struct Verdicts {
    election_safety: Verdict,
    log_matching: Verdict,
    leader_completeness: Verdict,
    commit_by_current_term: Verdict,
    committed_never_truncated: Verdict,
    state_machine_safety: Verdict,
    commit_majority: Verdict,
    incoming_voters: Verdict,
    message_too_large: Verdict,
}

/// Per term, how far a log reached with entries of that term.
type Reach = Map<Term, Index>;

/// What one node's replicas of one group took into their logs, by the term of the entries. The
/// node can have several, one after the other: each is a store of its own, with its own
/// incarnation.
///
/// Two things are left out, since neither can be what a leader heard. What a store took at a
/// later term than the entry's came from another leader. And what any store took before a leader
/// accepted a change answers nothing of that change, so an acceptance empties the leader's own
/// term ([`IncomingVoters::accepted`]).
// D-216
#[derive(Default)]
struct Took {
    /// The term the replica is at. `None` until the trace names one, for each store anew.
    now: Option<Term>,
    /// The incarnation that a creation or a recovery named last. Each store has one of its own
    /// (Q26), so a recovery at another one speaks of another store.
    incarnation: Option<u64>,
    /// The store that is there.
    here: Reach,
    /// What was in `here` when the node crashed, until the next start has stated the replica.
    /// A crash can cut a later term, and the cut of the log under it, from the trace once both
    /// are durable. The start then states the shorter log first and the later term after it. A
    /// crash can cut a removal too, and then the start states another store.
    crashed: Option<Reach>,
    /// The stores that have ended, in their order, each with the incarnation that the trace
    /// named last. The longest reach counts, since a leader may have heard any of them, until
    /// it has heard a later one ([`Self::heard`]).
    gone: Vec<(Option<u64>, Reach)>,
    /// The terms whose leader has heard last from this node that it has no store.
    no_store: Set<Term>,
    /// The same two by the answers that were delivered to the leader, whatever it says that it
    /// heard ([`Self::answered`]): per term, how many of `gone` stand before a store that has
    /// answered, and the terms in which the last answer said that there is no store.
    // D-237
    before_an_answer: Map<Term, usize>,
    last_answer_from_none: Set<Term>,
}

impl Took {
    /// The store holds its leader's log through `index`, whose entry is of `term`. What a start
    /// states comes before the term it states, so it is all taken, and [`Self::recovered`] sorts
    /// it out.
    fn took(&mut self, term: Term, index: Index) {
        if self.crashed.is_some() || self.now.is_none_or(|now| now <= term) {
            let reach = self.here.entry(term).or_default();
            *reach = index.max(*reach);
        }
    }

    /// The store cuts its log from `from` on. A cut at a later term takes nothing back from the
    /// leader of an earlier one, which has heard its answer. A cut at the leader's own term
    /// counts against it, since no leader cuts what it has matched.
    fn cut(&mut self, from: Index) {
        for (_, reach) in self.here.range_mut(self.now.unwrap_or(0)..) {
            *reach = from.saturating_sub(1).min(*reach);
        }
    }

    /// The node crashes. A crash in the middle of a restatement leaves the first crash's.
    fn crash(&mut self) {
        let here = std::mem::take(&mut self.here);
        self.crashed.get_or_insert(here);
    }

    /// The store is gone: the node refuses it, or removes the replica, or speaks of another one.
    fn ended(&mut self) {
        let here = std::mem::take(&mut self.here);
        let took = self.crashed.take().unwrap_or(here);
        self.gone.push((self.incarnation, took));
        self.now = None;
    }

    /// The node has stated the whole log of the store at `incarnation`, and says that it is at
    /// `term`. Entries of a term that the store has left say nothing: the later leader may have
    /// sent them. For such a term the reach at the crash stands, if it is the same store.
    fn recovered(&mut self, term: Term, incarnation: u64) {
        if self.crashed.is_some() || self.now.is_none() {
            self.here.retain(|of, _| *of >= term);
        }
        if let Some(crashed) = self.crashed.take() {
            if self.incarnation.is_some_and(|last| last != incarnation) {
                self.gone.push((self.incarnation, crashed));
            } else {
                let left = crashed.into_iter().filter(|(of, _)| *of < term);
                self.here.extend(left);
            }
        }
        self.now = Some(term);
        self.incarnation = Some(incarnation);
    }

    /// A leader of `term` accepts a change. No store has answered it yet. The leader's own
    /// record of a learner begins anew here, so its first answer, whatever it says of a store,
    /// is not traced as another one's. What the leader heard before is its last word no more.
    fn forget(&mut self, term: Term) {
        self.here.remove(&term);
        for (_, reach) in &mut self.gone {
            reach.remove(&term);
        }
        if let Some(crashed) = &mut self.crashed {
            crashed.remove(&term);
        }
        self.no_store.remove(&term);
        self.last_answer_from_none.remove(&term);
    }

    /// The leader of `term` hears the store at `incarnation`. So it knows that the server's
    /// earlier stores are gone, and what they had taken counts no more.
    ///
    /// The incarnation 0 is that of a server with no store (RAFT.md §1). Such an answer does not
    /// say when that was, and it can come late: a placeholder's can arrive behind the first
    /// answers of the store that took its place. So it takes nothing from a store that the
    /// leader hears after it. While it is the leader's last word, no store that has ended counts.
    fn heard(&mut self, term: Term, incarnation: u64) {
        if incarnation == 0 {
            self.no_store.insert(term);
            return;
        }
        self.no_store.remove(&term);
        let earlier = self.before(incarnation);
        for (_, reach) in &mut self.gone[..earlier] {
            reach.remove(&term);
        }
    }

    /// How many of the stores that have ended stand before the one at `incarnation`: all of them
    /// where that one is still there.
    fn before(&self, incarnation: u64) -> usize {
        let ended = |(store, _): &(Option<u64>, Reach)| *store == Some(incarnation);
        let ended = self.gone.iter().position(ended);
        ended.unwrap_or(self.gone.len())
    }

    /// An answer of the store at `incarnation` was delivered to the leader of `term`, long enough
    /// ago that the leader has taken it in. It says what [`Self::heard`] says. It is kept apart
    /// from the leader's own word, so that the check can say which of the two names a voter.
    // D-237
    fn answered(&mut self, term: Term, incarnation: u64) {
        if incarnation == 0 {
            self.last_answer_from_none.insert(term);
            return;
        }
        self.last_answer_from_none.remove(&term);
        let earlier = self.before(incarnation);
        let before = self.before_an_answer.entry(term).or_default();
        *before = earlier.max(*before);
    }

    /// How far a store of this node took the log of the leader of `term`, by what that leader
    /// says that it heard.
    fn reach(&self, term: Term) -> Index {
        self.reach_of(term, 0, self.no_store.contains(&term))
    }

    /// The same by the answers that were delivered to the leader too.
    // D-237
    fn reach_by_answers(&self, term: Term) -> Index {
        let before = self.before_an_answer.get(&term).copied().unwrap_or(0);
        let none = [&self.no_store, &self.last_answer_from_none];
        self.reach_of(term, before, none.iter().any(|terms| terms.contains(&term)))
    }

    /// How far a store of this node took the log of the leader of `term`. Of the stores that have
    /// ended the first `skip` count for nothing, and none does where `none` says so.
    fn reach_of(&self, term: Term, skip: usize, none: bool) -> Index {
        let there = [Some(&self.here), self.crashed.as_ref()];
        let gone = self.gone.iter().skip(skip).map(|(_, reach)| reach);
        let gone = gone.filter(|_| !none);
        there
            .into_iter()
            .flatten()
            .chain(gone)
            .filter_map(|reach| reach.get(&term))
            .fold(0, |longest, &index| index.max(longest))
    }
}

/// How often check 13 had something to judge ([`Checker::incoming_judged`]).
// D-216
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IncomingJudged {
    /// The incoming voters whose log was compared with their round's target.
    pub voters: usize,
    /// Those that were at a later term than the leader's by then, so the log compared was
    /// the one they had when they left the leader's.
    pub gone_on: usize,
    /// The answers, delivered to a leader, that the check was given
    /// ([`Checker::delivered`]). Without one it had the leader's word alone.
    // D-237
    pub answers: usize,
}

/// One answer to an append, as check 13 reads it at the leader's node
/// ([`Checker::delivered`]): which server gave it, in which term, and on which store.
// D-237
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answer {
    /// The group it is about.
    pub group: Group,
    /// The server that answered.
    pub from: u64,
    /// The term it answered in.
    pub term: Term,
    /// The incarnation of the store that answered (RAFT.md §3), and 0 for a server that has
    /// none.
    pub incarnation: u64,
}

impl Answer {
    /// `message`, which `from` sent about `group`, if a leader of its term learns from it which
    /// store `from` has. An answer to an append says that, unless the append was of an earlier
    /// term: from such an answer the leader takes nothing
    /// ([`Message::answers_an_earlier_term`]).
    #[must_use]
    pub fn of(group: Group, from: u64, message: &Message) -> Option<Self> {
        match message {
            Message::AppendEntriesResponse {
                term, incarnation, ..
            } if !message.answers_an_earlier_term() => Some(Self {
                group,
                from,
                term: *term,
                incarnation: *incarnation,
            }),
            _ => None,
        }
    }
}

impl std::ops::AddAssign for IncomingJudged {
    fn add_assign(&mut self, other: Self) {
        self.voters += other.voters;
        self.gone_on += other.gone_on;
        self.answers += other.answers;
    }
}

impl std::fmt::Display for IncomingJudged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 13 compared the logs of {} incoming voters with their round's target, {} of \
             them as they were before a later term, and had {} answers that were delivered to \
             their leaders",
            self.voters, self.gone_on, self.answers
        )
    }
}

/// The change that a leader has under way, from its first acceptance to the next plain
/// configuration.
// D-216
struct Accepted {
    term: Term,
    voters: Vec<u64>,
    /// Per learner, the target of the last short round that the leader ended since.
    rounds: Map<u64, Index>,
}

/// Check 13's fold (SHARD.md §8). A leader names a new voter in a joint entry once an answer of
/// that voter has ended a short round of catch-up (D-029). The check asks for what such an
/// answer rests on:
///
/// - The round belongs to the change that the leader has under way, in its own term.
/// - The answer says that a store of the voter holds the leader's log through the round's
///   target. The target is an entry of the leader's own term, and the leader appends it as it
///   accepts the change or later (D-196). So a store of the voter took the leader's entry there
///   into its log, and it did so after the acceptance and while it was at no later term.
///
/// So a store that was gone before the leader accepted the change counts for nothing, whatever it
/// had answered. Neither does a log that reaches the target with another leader's entries.
///
/// What happens to the voter after its answer takes nothing back, as long as the leader has not
/// heard of it. The voter can go on to a later term, whose leader cuts the log (#354). Its node
/// can refuse the store, or remove the replica and make another one. Only a cut at the leader's
/// own term counts, since no leader cuts what it has matched.
///
/// The leader hears of another store by its first answer, and traces that it forgets what it
/// knew of the voter (`RaftProgressReset`, D-042). From then on the earlier stores count for
/// nothing. If the voter answers that it has no store, no store that has ended counts until the
/// leader hears one again.
///
/// For all of that the check believes the leader about what it has heard. A leader that ignores
/// the answer of another store never says that it heard one, and the lost store would go on
/// counting. So the check has a second question, in one of two forms:
///
/// - **By the answers that were delivered**, where the caller has them
///   ([`Checker::with_deliveries`]). An answer that was delivered to the leader counts as heard,
///   whatever the leader says. So a store that has ended counts until an answer of a later one
///   has reached the leader. This form passes every correct leader, and it names one that had the
///   answer and did not go by it.
/// - **By the voter's own log**, the strict question, everywhere else. There the check believes
///   nobody: as the joint entry is traced, the new voter's own log holds the round's target. A
///   correct learner can have lost its log by then, unheard. So this form can fail a correct
///   run, and it is for traces that have no deliveries.
///
/// **A change that is given up.** The leader can give a change up before its joint entry
/// (`RaftChangeGivenUp`, D-245). The check holds the leader to its word. The change that it
/// gives up is the one it accepted and has open. No round of it counts for a later joint entry,
/// which needs an acceptance of its own. The silent server is one that the change asked for. And
/// the leader takes no answer any more of any server that the change was to add, silent or not,
/// until it accepts a change that names it again. A voter in force that the change was to keep
/// (D-317) stays a follower, and its answers count.
// D-164
// D-216: the log is the learner's under that leader, since the change began. The question of
// D-164, which is the strict one, is asked beside it.
#[derive(Default)]
struct IncomingVoters {
    minimum_ticks: u64,
    /// Whether the caller gives the answers that were delivered to leaders. The strict question
    /// is asked where it does not.
    // D-237
    has_deliveries: bool,
    /// Per leader.
    // D-216
    changes: Map<(Group, u64), Accepted>,
    /// Per leader, the term it leads in and the servers that a change was to add which it gave up.
    // D-245: a change whose new server is silent is given up.
    dropped: Map<(Group, u64), (Term, Set<u64>)>,
    /// Per replica.
    // D-216
    took: Map<(Group, u64), Took>,
    // D-216
    judged: IncomingJudged,
}

impl IncomingVoters {
    /// Follows what every replica takes into its log.
    // D-216
    fn follow(&mut self, traced: Traced<'_>) {
        match traced.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } => self.replica(*range, *server).took(*entry_term, *index),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                ..
            } => self.replica(*range, *server).took(*last_term, *last_index),
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => self.replica(*range, *server).cut(*from_index),
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                ..
            } => self.replica(*range, *server).now = Some(*term),
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                incarnation,
                ..
            } => self.replica(*range, *server).recovered(*term, *incarnation),
            TraceEvent::NodeCrashed { node } => {
                self.each_of(u64::from(node.get())).for_each(Took::crash);
            }
            // The whole node's store (D-077), with every replica of it.
            TraceEvent::RaftRefused { server, .. } => self.each_of(*server).for_each(Took::ended),
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.replica(*range, server).ended();
                }
            }
            // Another store, whether or not the trace said that the last one ended.
            TraceEvent::RangeCreated {
                range,
                incarnation,
                floor_index,
                floor_term,
                ..
            } => {
                if let Some(server) = traced.node {
                    let replica = self.replica(*range, server);
                    replica.ended();
                    replica.incarnation = Some(*incarnation);
                    replica.took(*floor_term, *floor_index);
                }
            }
            _ => {}
        }
    }

    fn replica(&mut self, group: Group, server: u64) -> &mut Took {
        self.took.entry((group, server)).or_default()
    }

    /// The replicas of every group on one node.
    fn each_of(&mut self, node: u64) -> impl Iterator<Item = &mut Took> {
        self.took
            .iter_mut()
            .filter(move |((_, server), _)| *server == node)
            .map(|(_, took)| took)
    }

    /// `leader` accepts a change to `voters` in `term`. The same request again leaves a change
    /// under way as it is (D-029). With a new one no round has ended yet, and no replica has
    /// taken anything that an answer to it can speak of.
    // D-216
    fn accepted(&mut self, group: Group, leader: u64, term: Term, voters: &[u64]) {
        if let Some((_, dropped)) = self.dropped.get_mut(&(group, leader)) {
            dropped.retain(|server| !voters.contains(server));
        }
        let change = self.changes.get(&(group, leader));
        if change.is_some_and(|change| change.term == term && change.voters == voters) {
            return;
        }
        let change = Accepted {
            term,
            voters: voters.to_vec(),
            rounds: Map::new(),
        };
        self.changes.insert((group, leader), change);
        for (_, took) in self.took.range_mut((group, 0)..=(group, u64::MAX)) {
            took.forget(term);
        }
    }

    /// `leader` gives up the change to `voters` in `term`, for the silence of `silent`. It has the voters `in_force`, and the
    /// others of the change were its learners. It forgets all of these.
    // D-245: a change whose new server is silent is given up.
    fn given_up(
        &mut self,
        (group, leader): (Group, u64),
        term: Term,
        voters: &[u64],
        silent: u64,
        in_force: &[u64],
    ) -> Result<(), String> {
        let open = self.changes.remove(&(group, leader));
        if !open.is_some_and(|change| change.term == term && change.voters == voters) {
            return Err(format!(
                "incoming voters: leader {leader} gave up a change of group {group} to {voters:?} in term {term} that it had not accepted"
            ));
        }
        // D-317: a wait for a silent voter has an end.
        if !voters.contains(&silent) {
            return Err(format!(
                "incoming voters: leader {leader} gave up a change of group {group} to {voters:?} in term {term} for the silence of {silent}, which is none of them"
            ));
        }
        let (of, dropped) = self.dropped.entry((group, leader)).or_default();
        if *of != term {
            *of = term;
            dropped.clear();
        }
        // Where the trace does not say who is in force, the silent one alone is known to be a learner.
        let is_known = in_force.contains(&leader);
        let added = |id: &&u64| !in_force.contains(id) && (is_known || **id == silent);
        dropped.extend(voters.iter().filter(added).copied());
        Ok(())
    }

    /// The leader that traced the record took an answer of `follower`.
    // D-245: a change whose new server is silent is given up.
    fn answered(
        &self,
        (group, leader): (Group, Option<u64>),
        follower: u64,
        leaders: &Map<(Group, u64), Term>,
    ) -> Result<(), String> {
        let Some(key) = leader.map(|leader| (group, leader)) else {
            return Ok(());
        };
        match self.dropped.get(&key) {
            Some((term, dropped))
                if leaders.get(&key) == Some(term) && dropped.contains(&follower) =>
            {
                Err(format!(
                    "incoming voters: leader {} took an answer of {follower} in group {group} in term {term} after it had given up the change that was to add it",
                    key.1
                ))
            }
            _ => Ok(()),
        }
    }

    /// Whether a store of `learner` took the log of the leader of `term` through `target` since
    /// that leader accepted its change.
    // D-216
    fn reached(&mut self, group: Group, learner: u64, term: Term, target: Index) -> bool {
        let took = self.took.get(&(group, learner));
        self.judged.voters += 1;
        self.judged.gone_on +=
            usize::from(took.and_then(|took| took.now).is_some_and(|now| now > term));
        took.is_some_and(|took| took.reach(term) >= target)
    }

    /// The same with the answers that were delivered to that leader, whatever it says of them.
    // D-237
    fn reached_by_answers(&self, group: Group, learner: u64, term: Term, target: Index) -> bool {
        let took = self.took.get(&(group, learner));
        took.is_some_and(|took| took.reach_by_answers(term) >= target)
    }

    /// `logs` is every replica's log as it is now.
    fn push(
        &mut self,
        traced: Traced<'_>,
        leaders: &Map<(Group, u64), Term>,
        logs: &Logs,
        in_force: &[u64],
    ) -> Result<(), String> {
        self.follow(traced);
        if let TraceEvent::RaftMatchStarted {
            range, follower, ..
        }
        | TraceEvent::RaftProgressReset {
            range, follower, ..
        }
        | TraceEvent::RaftFenced {
            range, follower, ..
        }
        | TraceEvent::RaftLearnerRound {
            range,
            learner: follower,
            ..
        } = traced.event
        {
            self.answered((*range, traced.node), *follower, leaders)?;
        }
        match traced.event {
            TraceEvent::RaftChangeGivenUp {
                range,
                voters,
                silent,
                term,
            } => {
                if let Some(leader) = traced.node {
                    self.given_up((*range, leader), *term, voters, *silent, in_force)?;
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                if let Some(leader) = traced.node {
                    self.accepted(*range, leader, *term, voters);
                }
            }
            TraceEvent::RaftLearnerRound {
                range,
                learner,
                to_index,
                ticks,
                caught_up: true,
                ..
            } if *ticks < self.minimum_ticks => {
                if let Some(leader) = traced.node
                    && let Some(change) = self.changes.get_mut(&(*range, leader))
                    && leaders.get(&(*range, leader)) == Some(&change.term)
                {
                    change.rounds.insert(*learner, *to_index);
                }
            }
            TraceEvent::RaftProgressReset {
                server,
                range,
                follower,
                incarnation,
            } => {
                if let Some(change) = self.changes.get(&(*range, *server)) {
                    let term = change.term;
                    self.replica(*range, *follower).heard(term, *incarnation);
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                old,
                new,
                joint: true,
                ..
            } => {
                let key = (*range, *server);
                let Some(&term) = leaders.get(&key) else {
                    return Ok(());
                };
                for learner in new.iter().filter(|v| !old.contains(v)) {
                    let Some(&target) = self
                        .changes
                        .get(&key)
                        .filter(|change| change.term == term)
                        .and_then(|change| change.rounds.get(learner))
                    else {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} without a completed catch-up round"
                        ));
                    };
                    if !self.reached(*range, *learner, term, target) {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} before the learner's log reached its round target {target}"
                        ));
                    }
                    // D-237
                    if self.has_deliveries {
                        if !self.reached_by_answers(*range, *learner, term, target) {
                            return Err(format!(
                                "incoming voters: leader {server} added {learner} to group {range} in term {term} though it had the learner's answer that the store which reached its round target {target} was gone"
                            ));
                        }
                        continue;
                    }
                    // D-164
                    if logs.at(*range, *learner, target) == Cell::Absent {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} when the learner's own log no longer held its round target {target}"
                        ));
                    }
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                joint: false,
                ..
            } => {
                self.changes.remove(&(*range, *server));
            }
            _ => {}
        }
        Ok(())
    }
}

/// Every check of this module, folded over the events it is given, with the state
/// of each kept across calls (D-046): feeding a run's new events costs
/// only those events, where folding from the first record costs the run's whole
/// trace at every look. Feeding it one event at a time, a slice at a time or a
/// whole trace at once gives the same verdict, which the sweep's
/// `the_incremental_checker_agrees_with_the_fold_over_the_whole_trace` asserts
/// over a hundred seeds.
///
/// Every check is keyed by the group each event names, so two groups are two
/// unrelated sets of logs, leaders, committed entries and applies (SHARD.md §8).
///
/// ```
/// use ananke_env::TraceEvent;
/// use ananke_raft::invariants::Checker;
/// use ananke_raft::node::SINGLE_GROUP;
///
/// let leader = |server, range, term| TraceEvent::RaftLeader {
///     server,
///     range,
///     term,
///     last_index: 0,
/// };
/// let mut checker = Checker::new(3);
/// checker.push(&leader(1, SINGLE_GROUP, 7));
/// // Another group's leader of the same term is another election.
/// checker.push(&leader(2, SINGLE_GROUP + 1, 7));
/// assert!(checker.verdict().is_ok());
/// checker.push(&leader(2, SINGLE_GROUP, 7));
/// assert_eq!(
///     checker.verdict().unwrap_err(),
///     "election safety: servers 1 and 2 both led term 7 of group 2"
/// );
/// ```
pub struct Checker {
    /// The voters of the initial configuration of a group whose creation the trace
    /// does not hold, or holds naming no voters: servers 1 through `servers`.
    initial: Vec<u64>,
    /// Each group's first configuration, from the first `RangeCreated` of it that
    /// names voters (SHARD.md §8, check 3; PROPOSED D-125).
    born_with: Map<Group, Vec<u64>>,
    /// Whether the commit-majority check runs; [`all`] does not ask for it.
    checks_majority: bool,
    /// The logs as the trace shows them, replayed once for every check that reads
    /// them rather than once per check.
    logs: Logs,
    incoming: Option<IncomingVoters>,
    /// Whether the replay has reported a violation, after which no check that
    /// survives it reads the logs again.
    logs_stopped: bool,
    /// Who leads each group, as `RaftTerm` and `RaftLeader` say: shared by the
    /// three checks that ask whether a commit is a leader's.
    is_leader: Map<(Group, u64), Term>,
    /// Election safety: the leader of each (group, term).
    leaders: Map<(Group, Term), u64>,
    /// Leader completeness: each group's committed entries as (term, hash, the term
    /// it was committed in), by the first leader whose commit index reached it.
    committed: Map<(Group, Index), (Term, u64, Term)>,
    /// Leader completeness: through which index every entry that a replica's log shows is in
    /// `committed`, for the replicas that have committed as a leader. The next commit goes on
    /// from there.
    // D-248
    put_down: Map<(Group, u64), Index>,
    /// Committed entries stay: the highest commit index each replica has reached.
    commit: Map<(Group, u64), Index>,
    /// State machine safety: what has been applied, and where.
    applied: Applied,
    /// Commit on a majority: how far each leader's commits have been checked, and
    /// the configuration in force on each replica.
    checked: Map<(Group, u64), Index>,
    configs: Map<(Group, u64), Config>,
    /// Commit on a majority: whether a re-seeded store stands in for the lost one at once,
    /// as the check took it before D-212 ([`Self::counting_servers`]).
    counts_servers: bool,
    /// Commit on a majority: the replicas that lost a store.
    // D-212
    lost: Map<(Group, u64), Loss>,
    /// Commit on a majority: the servers that a refusal has taken a store from.
    // D-212
    refused: Set<u64>,
    /// Commit on a majority: the replicas that gave a vote. One whose log is empty may have
    /// given one too.
    // D-212
    voted: Set<(Group, u64)>,
    /// Where each check stands.
    verdicts: Verdicts,
}

impl Checker {
    /// A checker for a cluster of `servers` servers, running every check this
    /// module offers: what [`all`] covers, and [`commit_majority`], which needs
    /// the cluster size for the initial configuration of a group whose
    /// `RangeCreated` the trace does not hold.
    #[must_use]
    pub fn new(servers: usize) -> Self {
        Self {
            initial: (1..=servers as u64).collect(),
            checks_majority: true,
            ..Self::without_majority()
        }
    }

    /// Also check SHARD.md §8 rule 13, using the minimum election timeout in
    /// ticks from the servers' configuration. Supply the recording node on
    /// learner rounds so the checker can identify their leader.
    ///
    /// The rule asks two questions of a new voter: how far one of its stores had taken the
    /// leader's log, and whether its own log holds the round's target as the joint entry is
    /// traced. The second one is the strict question. It can fail a correct run, and a caller
    /// that knows which answers were delivered asks a better one ([`Self::with_deliveries`]).
    #[must_use]
    pub fn for_membership(servers: usize, minimum_ticks: u64) -> Self {
        Self {
            incoming: Some(IncomingVoters {
                minimum_ticks,
                ..IncomingVoters::default()
            }),
            ..Self::new(servers)
        }
    }

    /// The same checker for a caller that gives it, beside the trace, every answer that was
    /// delivered to a leader ([`Self::delivered`]). Rule 13 then goes by these answers, and does
    /// not ask what the new voter's own log holds as the joint entry is traced. That is the
    /// strict question, which a correct learner fails that has lost its log unheard: its node
    /// refuses the store or removes the replica, or a later leader cuts the log.
    ///
    /// A caller that asks for this and gives no answer leaves the check with the leader's word
    /// alone, and that passes a leader that ignores the answer of a new store
    /// ([`crate::core::Variant::IgnoreIncarnation`]). [`IncomingJudged::answers`] says how many
    /// it was given.
    // D-216
    // D-237: by the answers that were delivered.
    #[must_use]
    pub fn with_deliveries(self) -> Self {
        let incoming = self.incoming.map(|incoming| IncomingVoters {
            has_deliveries: true,
            ..incoming
        });
        Self { incoming, ..self }
    }

    /// `answer` was delivered to the node `to`, and `to` has had the time to take it in. If `to`
    /// leads the answer's term, rule 13 takes the answer as heard from here on, whatever `to`
    /// traces about it.
    ///
    /// The caller knows how long an answer can wait between its delivery and the leader's step.
    /// It gives the answer once that time has passed, and before the joint entry that it has to
    /// count for. Where the leader steps with the delivery, that is at once.
    ///
    /// The rule knows a store by its number. So the trace has to say which store each server runs
    /// on, as a start does (`RaftRecovered`) and a creation (`RangeCreated`). An answer whose
    /// number no store in the trace has counts as one of a store that came after them all.
    // D-237
    pub fn delivered(&mut self, to: u64, answer: Answer) {
        let leads = self.is_leader.get(&(answer.group, to)) == Some(&answer.term);
        if let Some(incoming) = self.incoming.as_mut().filter(|_| leads) {
            incoming.judged.answers += 1;
            let from = incoming.replica(answer.group, answer.from);
            from.answered(answer.term, answer.incarnation);
        }
    }

    /// The same checker with the commit check as it was before D-212: a server holds an entry
    /// if any store it ever had holds it. It is for the runs of a leader that counts a
    /// re-seeded follower at once ([`crate::core::Variant::ReseededCountsAtOnce`]). Those
    /// runs show the server as it was then, and they are asked what was asked of it then.
    // D-212
    #[must_use]
    pub fn counting_servers(self) -> Self {
        Self {
            counts_servers: true,
            ..self
        }
    }

    /// The checker [`all`] drives: every check but the commit-majority one, which
    /// needs a cluster size [`all`] is not given.
    fn without_majority() -> Self {
        Self {
            initial: Vec::new(),
            born_with: Map::new(),
            checks_majority: false,
            logs: Logs::default(),
            incoming: None,
            logs_stopped: false,
            is_leader: Map::new(),
            leaders: Map::new(),
            committed: Map::new(),
            put_down: Map::new(),
            commit: Map::new(),
            applied: Applied::default(),
            checked: Map::new(),
            configs: Map::new(),
            counts_servers: false,
            lost: Map::new(),
            refused: Set::new(),
            voted: Set::new(),
            verdicts: Verdicts::default(),
        }
    }

    /// Folds one more event into every check. A `&TraceEvent` is the event with no
    /// node; [`Traced::new`] carries the node the record holds, which the two range
    /// events need ([`Traced`]).
    ///
    /// It returns nothing, because a slice of events has no verdict of its own:
    /// [`all`] reports the first violation in *its* order of the checks, not the
    /// earliest violation in the trace — an election safety violation at the last
    /// event outranks a log matching violation at the first — so only
    /// [`verdict`](Self::verdict), which sees every check at once, can answer.
    pub fn push<'a>(&mut self, traced: impl Into<Traced<'a>>) {
        let traced = traced.into();
        self.replay(traced);
        self.track_leader(traced.event);
        let in_force = self.in_force_at_a_give_up(traced);
        if self.verdicts.incoming_voters.is_none()
            && let Some(incoming) = &mut self.incoming
            && let Err(why) = incoming.push(traced, &self.is_leader, &self.logs, &in_force)
        {
            self.verdicts.incoming_voters = Some(why);
        }
        self.note_group(traced.event);
        // D-329: an append is cut to fit, and nothing that cannot travel gets into a log.
        if let TraceEvent::RaftMessageTooLarge {
            server,
            range,
            to,
            len,
        } = traced.event
        {
            (self.verdicts.message_too_large).get_or_insert_with(|| {
                format!(
                    "every message fits a frame: server {server} made one of {len} bytes for server {to} \
                     about range {range}"
                )
            });
        }
        if self.verdicts.election_safety.is_none()
            && let Err(why) = self.election_safety(traced.event)
        {
            self.verdicts.election_safety = Some(why);
        }
        if self.verdicts.log_matching.is_none()
            && let Err(why) = self.log_matching(traced.event)
        {
            self.verdicts.log_matching = Some(why);
        }
        if self.verdicts.leader_completeness.is_none()
            && let Err(why) = self.leader_completeness(traced.event)
        {
            self.verdicts.leader_completeness = Some(why);
        }
        if self.verdicts.commit_by_current_term.is_none()
            && let Err(why) = self.commit_by_current_term(traced.event)
        {
            self.verdicts.commit_by_current_term = Some(why);
        }
        if self.verdicts.committed_never_truncated.is_none()
            && let Err(why) = self.committed_never_truncated(traced)
        {
            self.verdicts.committed_never_truncated = Some(why);
        }
        if self.verdicts.state_machine_safety.is_none()
            && let Err(why) = self.state_machine_safety(traced)
        {
            self.verdicts.state_machine_safety = Some(why);
        }
        if self.checks_majority
            && self.verdicts.commit_majority.is_none()
            && let Err(why) = self.commit_majority(traced.event)
        {
            self.verdicts.commit_majority = Some(why);
        }
    }

    /// The voters in force at the leader where this record gives up a change, and nobody for any other record.
    // D-317: each wait for a voter has an end.
    fn in_force_at_a_give_up(&self, traced: Traced<'_>) -> Vec<u64> {
        let TraceEvent::RaftChangeGivenUp { range, .. } = traced.event else {
            return Vec::new();
        };
        let at_the_leader = traced.node.and_then(|on| self.configs.get(&(*range, on)));
        match at_the_leader {
            Some((voters, _)) => voters.clone(),
            None => self.initial_voters(*range),
        }
    }

    /// Folds a slice of events into every check, in order.
    pub fn extend<'a, I, T>(&mut self, events: I)
    where
        I: IntoIterator<Item = T>,
        T: Into<Traced<'a>>,
    {
        for event in events {
            self.push(event);
        }
    }

    /// The first violation the checker holds, in the order [`all`] runs the checks
    /// and then the commit-majority check: exactly what
    /// `all(events).and_then(|()| commit_majority(events, servers))` says of the
    /// events fed so far.
    ///
    /// # Errors
    ///
    /// See each check.
    pub fn verdict(&self) -> Result<(), String> {
        let unsent = self.verdicts.message_too_large.as_deref();
        let first = self.verdicts().into_iter().flatten().chain(unsent).next();
        first.map_or(Ok(()), |why| Err(why.to_owned()))
    }

    /// The first violation of each check by itself, and `None` for one that holds, in the order
    /// in which [`Self::verdict`] asks them: election safety, log matching, leader completeness,
    /// commit by the current term, committed entries stay, state machine safety, commit on a
    /// majority, incoming voters.
    // D-248
    #[must_use]
    pub fn verdicts(&self) -> [Option<&str>; 8] {
        [
            &self.verdicts.election_safety,
            &self.verdicts.log_matching,
            &self.verdicts.leader_completeness,
            &self.verdicts.commit_by_current_term,
            &self.verdicts.committed_never_truncated,
            &self.verdicts.state_machine_safety,
            &self.verdicts.commit_majority,
            &self.verdicts.incoming_voters,
        ]
        .map(Option::as_deref)
    }

    /// Check 13's own verdict (SHARD.md §8), which [`Self::verdict`] gives last, behind any
    /// other check's. Only a checker made [`Self::for_membership`] asks the check.
    ///
    /// # Errors
    ///
    /// The first voter that a leader's joint entry took on without a completed catch-up
    /// round, or before one of its stores had taken that leader's log through the round's target
    /// since the change began, or when its own log did not hold that target. A checker made
    /// [`Self::with_deliveries`] asks in place of the last whether the store that had taken the
    /// log was gone, and the leader had the answer that says so.
    // D-169
    // D-216: under that leader, since the change began. And the voter's own log beside it.
    // D-237: the answers that were delivered.
    pub fn incoming_voters(&self) -> Result<(), String> {
        verdict(&self.verdicts.incoming_voters)
    }

    /// How often check 13 compared a log with a round's target so far, and nothing where the
    /// check is not asked. A run that adds no voter gives it nothing to judge.
    // D-216
    #[must_use]
    pub fn incoming_judged(&self) -> IncomingJudged {
        self.incoming
            .as_ref()
            .map(|incoming| incoming.judged)
            .unwrap_or_default()
    }

    /// Replays one event into the shared view of the logs, which is the first
    /// thing every check that reads them does. A replay error is therefore the
    /// first violation of each of those checks that has not already failed, and
    /// the view stops there: no check that survives it will read the logs again.
    fn replay(&mut self, traced: Traced<'_>) {
        if self.logs_stopped {
            return;
        }
        let Err(why) = self.logs.replay(traced) else {
            return;
        };
        self.logs_stopped = true;
        for verdict in [
            &mut self.verdicts.log_matching,
            &mut self.verdicts.leader_completeness,
            &mut self.verdicts.commit_by_current_term,
            &mut self.verdicts.state_machine_safety,
        ] {
            if verdict.is_none() {
                *verdict = Some(why.clone());
            }
        }
        if self.checks_majority && self.verdicts.commit_majority.is_none() {
            self.verdicts.commit_majority = Some(why);
        }
    }

    /// Follows who leads each group, which three of the checks ask of every commit.
    fn track_leader(&mut self, event: &TraceEvent) {
        match event {
            // A restart restates its configuration before its recovery record.
            // A joint entry there was already in force when the old leader crashed.
            TraceEvent::NodeCrashed { node } => {
                self.is_leader
                    .retain(|&(_, server), _| server != u64::from(node.get()));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                term,
                ..
            } => {
                if *role == "leader" {
                    self.is_leader.insert((*range, *server), *term);
                } else {
                    self.is_leader.remove(&(*range, *server));
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                self.is_leader.insert((*range, *server), *term);
            }
            _ => {}
        }
    }

    /// A group's first configuration, which the commit-majority check takes from
    /// its `RangeCreated` where today it takes servers 1 through `servers`
    /// (SHARD.md §8, check 3): the voters of the first creation traced of the group
    /// that names any. A creation with no voters states that its node holds an empty
    /// replica of the group, and nothing about the group's voters; read as the birth,
    /// it would report every commit the fallback reads short of a majority of nobody,
    /// since `0 * 2 > 0` is false (issue #105). Which node's creation the trace holds
    /// first is the scheduler's, not the configuration's, so the first that names
    /// voters is taken whichever order the two were traced in. No creation of this
    /// tree names none — a bootstrap's names the bootstrap nodes (D-097), a
    /// split's the voters its parent has in force, an install's the descriptor its
    /// snapshot carried, and a node that joins holds nothing at its start
    /// (D-109) — so this is what the check says of a trace the sweeps do not reach, not
    /// a path they run. Only the first that names voters counts: a later creation is
    /// another node's of the same birth, or an install's, which names the descriptor
    /// its snapshot carried.
    // PROPOSED(D-125): a creation with no voters is no birth.
    fn note_group(&mut self, event: &TraceEvent) {
        if let TraceEvent::RangeCreated { range, voters, .. } = event
            && !voters.is_empty()
        {
            self.born_with
                .entry(*range)
                .or_insert_with(|| voters.clone());
        }
    }

    /// The voters a group started with: its first `RangeCreated`'s that names any, or
    /// the initial configuration for a group whose creation the trace does not hold
    /// or holds naming none.
    fn initial_voters(&self, group: Group) -> Vec<u64> {
        self.born_with
            .get(&group)
            .cloned()
            .unwrap_or_else(|| self.initial.clone())
    }

    /// Election safety, one event at a time: see [`election_safety`].
    fn election_safety(&mut self, event: &TraceEvent) -> Result<(), String> {
        if let TraceEvent::RaftLeader {
            server,
            range,
            term,
            ..
        } = event
            && let Some(other) = self.leaders.insert((*range, *term), *server)
            && other != *server
        {
            return Err(format!(
                "election safety: servers {other} and {server} both led term {term} of group {range}"
            ));
        }
        Ok(())
    }

    /// Log matching, one event at a time: see [`log_matching`].
    fn log_matching(&self, event: &TraceEvent) -> Result<(), String> {
        let TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term,
            hash,
        } = event
        else {
            return Ok(());
        };
        let below = self.logs.at(*range, *server, index - 1);
        for other in self.logs.servers(*range) {
            if other == *server {
                continue;
            }
            let Cell::Entry((term, other_hash)) = self.logs.at(*range, other, *index) else {
                continue;
            };
            if term != *entry_term {
                continue;
            }
            if other_hash != *hash {
                return Err(format!(
                    "log matching: servers {server} and {other} hold index {index} of group {range} in term {entry_term} with different payloads"
                ));
            }
            if !below.agrees(self.logs.at(*range, other, index - 1)) {
                return Err(format!(
                    "log matching: servers {server} and {other} agree at index {index} of group {range} term {entry_term} but differ at index {}",
                    index - 1
                ));
            }
        }
        Ok(())
    }

    /// Leader completeness, one event at a time: see [`leader_completeness`].
    fn leader_completeness(&mut self, event: &TraceEvent) -> Result<(), String> {
        match event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                // The rescan is of this group's committed set: what another group
                // committed is no business of this one's leader.
                for (&(_, index), &(entry_term, hash, in_term)) in
                    self.committed.range((*range, 0)..=(*range, Index::MAX))
                {
                    if in_term < *term
                        && !self.logs.holds(*range, *server, index, (entry_term, hash))
                    {
                        return Err(format!(
                            "leader completeness: index {index} of group {range} (term {entry_term}) was committed in term {in_term} but server {server}, leader of term {term}, does not hold it"
                        ));
                    }
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } if self.is_leader.get(&(*range, *server)) == Some(term) => {
                // An entry that is in the set stays there as it is, so to put it down again
                // changes nothing. What this replica's log showed at its last commit is in.
                let down = self.put_down.entry((*range, *server)).or_default();
                if let Some(log) = self.logs.log(*range, *server)
                    && *down < *index
                {
                    for (i, (entry_term, hash)) in log.range(*down + 1..=*index) {
                        self.committed
                            .entry((*range, *i))
                            .or_insert((*entry_term, *hash, *term));
                    }
                    *down = *index;
                }
            }
            // An entry that comes at an index that was put down may be another one, or stand
            // where the log showed none: a log that was cut and grew again, or a store that
            // was made anew with a lower floor.
            // D-248
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } => {
                if let Some(down) = self.put_down.get_mut(&(*range, *server))
                    && *down >= *index
                {
                    *down = index.saturating_sub(1);
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Commit by the current term, one event at a time: see
    /// [`commit_by_current_term`].
    fn commit_by_current_term(&self, event: &TraceEvent) -> Result<(), String> {
        let TraceEvent::RaftCommit {
            server,
            range,
            term,
            index,
        } = event
        else {
            return Ok(());
        };
        if self.is_leader.get(&(*range, *server)) != Some(term) {
            return Ok(());
        }
        let entry_term = self
            .logs
            .log(*range, *server)
            .and_then(|log| log.get(index))
            .map(|e| e.0);
        if entry_term != Some(*term) {
            return Err(format!(
                "commit by current term: leader {server} of term {term} committed index {index} of group {range}, whose entry has term {entry_term:?}"
            ));
        }
        Ok(())
    }

    /// Committed entries stay, one event at a time: see
    /// [`committed_never_truncated`].
    fn committed_never_truncated(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let known = self.commit.entry((*range, *server)).or_default();
                *known = (*known).max(*index);
            }
            // A node's refusal takes its store with it, and with it every group on
            // it (SHARD.md §8).
            TraceEvent::RaftRefused { server, .. } => {
                self.commit.retain(|&(_, s), _| s != *server);
            }
            // A replica's removal ends that (group, server)'s memory the way a
            // refusal ends a store's, so a group removed and later added to the same
            // node starts clean (SHARD.md §8, check 4).
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.commit.remove(&(*range, server));
                }
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                let known = self.commit.get(&(*range, *server)).copied().unwrap_or(0);
                if *from_index <= known {
                    return Err(format!(
                        "committed entries stay: server {server} truncated group {range} from index {from_index} with commit index {known}"
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// State machine safety, one event at a time: see [`state_machine_safety`].
    fn state_machine_safety(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                hash,
                effect,
                ..
            } => self.applied.record(
                *range,
                *server,
                *index,
                AppliedEntry {
                    term: *entry_term,
                    hash: *hash,
                    effect: Some(*effect),
                },
            )?,
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                // An installed snapshot is the state at its last index: applies
                // resume from there. The entries it covers were applied on the
                // servers whose applies fed the checkpoint, and stay in
                // `by_index` for the applies that follow to agree with.
                let floor = self.applied.last.entry((*range, *server)).or_default();
                *floor = (*floor).max(*last_index);
            }
            // A creation sets the replica's applied floor as an install does: a
            // group born at a split applies from the index its creation names
            // (SHARD.md §8, check 4).
            TraceEvent::RangeCreated {
                range, floor_index, ..
            } => {
                if let Some(server) = traced.node {
                    let floor = self.applied.last.entry((*range, server)).or_default();
                    *floor = (*floor).max(*floor_index);
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.applied.last.retain(|&(_, s), _| s != *server);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.applied.last.remove(&(*range, server));
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied: through,
                ..
            } => {
                let from = self
                    .applied
                    .last
                    .get(&(*range, *server))
                    .copied()
                    .unwrap_or(0)
                    + 1;
                for index in from..=*through {
                    let Cell::Entry((term, hash)) = self.logs.at(*range, *server, index) else {
                        return Err(format!(
                            "state machine safety: server {server} recovered an applied index of {through} in group {range} but its log does not hold index {index}"
                        ));
                    };
                    // The log holds the entry and not what applying it did, so the
                    // effect is unknown here and agrees with whatever the replicas
                    // that traced their applies recorded.
                    self.applied.record(
                        *range,
                        *server,
                        index,
                        AppliedEntry {
                            term,
                            hash,
                            effect: None,
                        },
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Whether `other`'s replica counts for an entry that `leader` commits in `term`: it holds
    /// the entry, and it does so in its first store, or in a later one that no vote of the
    /// first can turn against this leader any more ([`Loss`]).
    // D-212
    fn counts(
        &self,
        group: Group,
        other: u64,
        (leader, term): (u64, Term),
        index: Index,
        entry: (Term, u64),
    ) -> bool {
        if self.counts_servers {
            return self.logs.holds(group, other, index, entry);
        }
        let holds = held(
            self.logs.log(group, other),
            self.logs.floor_of(group, other),
            index,
            entry,
        );
        let Some(loss) = self.lost.get(&(group, other)).filter(|_| other != leader) else {
            return holds;
        };
        let had = |store: &Held| held(Some(&store.log), store.floor, index, entry);
        let mut stores = loss.stores.iter();
        if !loss.could_vote {
            return holds || stores.any(had);
        }
        stores.next().is_some_and(had)
            || (loss.cleared.is_some_and(|since| since <= term) && (holds || stores.any(had)))
    }

    /// Commit on a majority, one event at a time: see [`commit_majority`].
    fn commit_majority(&mut self, event: &TraceEvent) -> Result<(), String> {
        match event {
            // A refusal takes every replica of its server, and each may have voted: one that
            // shows a log, a floor or a vote is there to lose. One that shows none of them
            // gave no vote and held nothing, so its loss asks for nothing.
            // D-212
            TraceEvent::RaftRefused { server, .. } => {
                let there: Set<Group> = self
                    .logs
                    .logs
                    .keys()
                    .chain(self.logs.floor.keys())
                    .chain(&self.voted)
                    .filter(|(_, on)| on == server)
                    .map(|&(group, _)| group)
                    .collect();
                let first = self.refused.insert(*server);
                // D-315: a store that was built after a loss can lead, and it does not hold the configuration that the
                // lost one did. It starts from the group's first one, as its core does.
                self.configs.retain(|(_, on), _| on != server);
                for group in there {
                    let could_vote = first || self.voted.contains(&(group, *server));
                    let store = Held {
                        log: self.logs.log(group, *server).cloned().unwrap_or_default(),
                        floor: self.logs.floor_of(group, *server),
                    };
                    self.lost
                        .entry((group, *server))
                        .or_insert_with(|| Loss {
                            could_vote,
                            ..Loss::default()
                        })
                        .stores
                        .push(store);
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                granted: true,
                pre: false,
                ..
            } => {
                self.voted.insert((*range, *server));
            }
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } if self.is_leader.get(&(*range, *server)) == Some(entry_term) => {
                for (_, loss) in self.lost.range_mut((*range, 0)..=(*range, u64::MAX)) {
                    let since = loss.since.entry(*server).or_insert((*entry_term, *index));
                    if since.0 != *entry_term {
                        *since = (*entry_term, *index);
                    }
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                joint,
                ..
            } => {
                self.configs
                    .insert((*range, *server), (old.clone(), joint.then(|| new.clone())));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } if self.is_leader.get(&(*range, *server)) == Some(term) => {
                let from = self
                    .checked
                    .get(&(*range, *server))
                    .copied()
                    .unwrap_or(0)
                    .max(self.logs.floor_of(*range, *server))
                    + 1;
                let (old, new) = self
                    .configs
                    .get(&(*range, *server))
                    .cloned()
                    .unwrap_or((self.initial_voters(*range), None));
                for i in from..=*index {
                    let entry = match self.logs.at(*range, *server, i) {
                        Cell::Entry(entry) => entry,
                        Cell::Covered => continue,
                        Cell::Absent => {
                            return Err(format!(
                                "commit majority: leader {server} committed index {i} of group {range} in term {term} without holding it"
                            ));
                        }
                    };
                    let on: Vec<u64> = self
                        .logs
                        .servers(*range)
                        .iter()
                        .filter(|&&other| self.counts(*range, other, (*server, *term), i, entry))
                        .copied()
                        .collect();
                    let majority_of =
                        |set: &[u64]| set.iter().filter(|s| on.contains(s)).count() * 2 > set.len();
                    if !(majority_of(&old) && new.as_deref().is_none_or(majority_of)) {
                        // Who holds the entry and does not count, so that the message says why.
                        let rebuilt: Vec<u64> = self
                            .logs
                            .servers(*range)
                            .into_iter()
                            .filter(|&other| self.logs.holds(*range, other, i, entry))
                            .filter(|other| self.lost.contains_key(&(*range, *other)))
                            .filter(|other| !on.contains(other))
                            .collect();
                        return Err(format!(
                            "commit majority: leader {server} committed index {i} of group {range} (term {}) in term {term} with it durable on {on:?} of voters {old:?}{}{}",
                            entry.0,
                            new.as_ref()
                                .map_or(String::new(), |n| format!(" joint with {n:?}")),
                            if rebuilt.is_empty() {
                                String::new()
                            } else {
                                format!(
                                    ", and on {rebuilt:?} only in a store built after its first was lost"
                                )
                            }
                        ));
                    }
                    // A majority without the replicas whose loss is older than the entry:
                    // their first stores cannot have held it, and their later ones did not
                    // count. From here on they do.
                    for (_, loss) in self.lost.range_mut((*range, 0)..=(*range, u64::MAX)) {
                        let made_after = loss
                            .since
                            .get(server)
                            .is_some_and(|&(in_term, first)| in_term == *term && first <= i);
                        if made_after && loss.cleared.is_none_or(|since| since > *term) {
                            loss.cleared = Some(*term);
                        }
                    }
                }
                self.checked.insert((*range, *server), *index);
            }
            _ => {}
        }
        Ok(())
    }
}

/// One check's verdict, as a `Result`.
fn verdict(check: &Verdict) -> Result<(), String> {
    check.clone().map_or(Ok(()), Err)
}

/// Every check but the commit-majority one, folded over `events`: the checker
/// [`all`] and the single-check functions read their answer from.
fn folded<'a, I, T>(events: I) -> Checker
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    let mut checker = Checker::without_majority();
    checker.extend(events);
    checker
}

/// Election safety: at most one leader per term *of one group*. Two groups electing
/// in one term are two elections (SHARD.md §8, check 1).
///
/// # Errors
///
/// The first (group, term) with two leaders.
pub fn election_safety<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.election_safety)
}

/// Log matching: if two logs *of one group* hold an entry with the same index and
/// term, they are identical up to that index. Checked at every append, over the
/// logs as they then were, in its inductive form: the new entry's payload agrees
/// with every other replica of that group holding that index and term, and so does
/// the entry below it. Every earlier append was checked the same way in trace
/// order, so agreement at the entry below carries agreement of the whole prefix. A
/// compacted prefix stands in for the entries it covers (RAFT.md §2): it holds only
/// committed entries, so it agrees with anything at the entry below, and two
/// snapshots of one group that end at the same index must carry the same term,
/// which the replay checks at every snapshot event. A `RangeCreated` sets its
/// replica's floor the same way (SHARD.md §8, check 2).
///
/// Two replicas of *different* groups share nothing: one server holding two groups
/// whose logs differ at index 1 is two logs, not one that disagrees with itself.
///
/// That inductive form is also what lets [`Checker`] carry the logs from one call
/// to the next rather than rebuild them: the check at an append reads the logs as
/// they stand, and no earlier append is ever re-examined.
///
/// # Errors
///
/// The first pair of servers and the index of a group that disagree.
pub fn log_matching<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.log_matching)
}

/// Leader completeness: an entry committed in some term of a group is in the log of
/// every later leader *of that group*, at the moment it becomes leader. An entry
/// counts as committed when a leader's commit index reaches it. A leader whose
/// compacted prefix reaches an entry holds it (RAFT.md §2): a snapshot carries every
/// committed entry at or below its last index by construction. The rescan at every
/// `RaftLeader` is of that group's committed set (SHARD.md §8, check 3).
///
/// # Errors
///
/// The first later leader of a group missing an entry committed in it.
pub fn leader_completeness<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.leader_completeness)
}

/// State machine safety: the same index of one group applies the same entry, to the
/// same effect, on every replica of that group, and each replica applies indices
/// once, in order, from the floor its creation or an install sets (SHARD.md §8,
/// check 4). An apply that was durable at a crash but not traced shows at the
/// restart as a recovered applied index past the last traced apply; the entries
/// between are what the replica's log holds at those indices, and they are checked
/// like any other apply, save that a log shows the entry and not what applying it
/// did.
///
/// Snapshots move the applied floor (RAFT.md §2): an installed snapshot puts the
/// replica at its last index, so applies resume from there; a snapshot the replica
/// took itself moves nothing, since it was taken at an index already applied. A
/// refusal ([`TraceEvent::RaftRefused`]) resets every group's floor on that node:
/// its store is gone, and the re-seed that brings it back re-states the snapshot it
/// stands on and legitimately re-applies the entries after it, which must equal what
/// every other replica applied there. A removal ([`TraceEvent::RangeRemoved`]) ends
/// one (group, server)'s memory the same way, so a group removed and later added to
/// the same node starts clean. A store switched to without its repair, the
/// `SnapshotWithoutCurrentLast` install, re-states a *taken* snapshot, the leader's
/// own record, and a recovered applied index its restated log cannot account for,
/// which is exactly what this check reports.
///
/// # Errors
///
/// The first index of a group applied twice or applied differently.
pub fn state_machine_safety<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.state_machine_safety)
}

/// Commit on a majority of the configuration in force (RAFT.md §2 check 3): every
/// entry a leader's commit index covers was appended, durably as the trace reports
/// it, on a majority of the voters in force on that leader when it committed, with
/// the leader's term and payload at that index — a majority of both voter sets
/// while the configuration is joint (thesis §4.3). The configuration in force is
/// followed through `RaftConfig` events, per (group, server); a replica that has
/// emitted none yet is on its group's first configuration, the voters of the
/// group's first `RangeCreated` that names any, or servers 1 through `servers` for a
/// group whose creation the trace does not hold or holds naming none (SHARD.md §8,
/// check 3; PROPOSED D-125). A replica whose compacted prefix reaches the index
/// holds the entry (RAFT.md §2): a snapshot is the durable committed prefix through
/// its last index. A leader's own compacted prefix likewise stands in for entries
/// below its first index, which arises when a restarted leader re-commits from its
/// snapshot's floor.
///
/// A replica that lost its store ([`TraceEvent::RaftRefused`]) counts for what the lost store
/// held, whenever the leader commits it: its answer may have been on the way when the store
/// went. For what a store built after that one holds it counts only once a leader has
/// committed, without it, an entry made after the loss. Until then the lost store may have
/// voted for a leader of a higher term whose log lacks the entry (#348, D-212).
///
/// # Errors
///
/// The first committed index short of a majority.
pub fn commit_majority<'a, I, T>(events: I, servers: usize) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    let mut checker = Checker::new(servers);
    checker.extend(events);
    verdict(&checker.verdicts.commit_majority)
}

/// Commit by the current term (§5.4.2): a leader's commit index only ever lands on
/// an entry of its own term in its own group; older entries commit by being below
/// one.
///
/// # Errors
///
/// The first leader commit at an index of an older term.
pub fn commit_by_current_term<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.commit_by_current_term)
}

/// Committed entries stay: no replica truncates its group's log at or below its own
/// commit index in that group. Compaction is not truncation: it deletes entries a
/// snapshot stands in for and traces [`TraceEvent::RaftCompacted`], not
/// [`TraceEvent::RaftTruncate`]. A refusal resets the commit memory of every group
/// on the node: its store is gone, and the re-seed restart legitimately re-states a
/// log shorter than what it had once committed, the snapshot standing in for the
/// prefix and the leader re-sending the rest (RAFT.md §3). A `RangeRemoved` resets
/// that one replica's the same way.
///
/// # Errors
///
/// The first truncation that removes a committed entry.
pub fn committed_never_truncated<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    verdict(&folded(events).verdicts.committed_never_truncated)
}

/// A server that lost its store votes no more (D-035): once a server has traced
/// [`TraceEvent::RaftRefused`], no replica on it grants a vote or a pre-vote, in any
/// group, and none of them leads, to the end of the run. The store it runs on now cannot
/// know which votes the lost one gave, so a second vote in one term can elect a second
/// leader of that term (RAFT.md §3).
///
/// The fence of D-212 rests on it. Its proof takes every vote of a lost store for one that
/// was given before the loss. The checks above see such a vote only by what follows from
/// it, a second leader or a committed entry that is gone, and most runs that hold one never
/// get that far. This asks for the vote itself.
///
/// It is asked of a whole run, and [`Checker`] does not ask it: a scenario asks it after
/// its other checks, so a run that breaks one of those still names that one.
///
/// # Errors
///
/// The first vote, pre-vote or leader of a server after it lost its store.
///
/// Where such a store votes again (D-315) it is silent from the loss to its [`TraceEvent::RaftVotesAgain`], and
/// [`votes_again_behind_a_fence`] asks whether that one came too early. The next loss of the server ends it.
///
/// The right half of a split has no word of its own where it was made after the loss: the split's entry lies behind the
/// index that the word of its parent names (D-316). It votes from its first moment, unless its store says that it was
/// built after a loss. The split is known by the record of any node, since a crash can cut the one of the node that is
/// asked. Without a word in the trace nothing of this applies.
// D-212
pub fn no_vote_after_a_loss<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    let events: Vec<Traced<'a>> = events.into_iter().map(Into::into).collect();
    // D-316: of each right half its parent, and the index of the split.
    let mut splits: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    for traced in &events {
        if let TraceEvent::RangeSplit {
            range,
            right,
            index,
            ..
        } = traced.event
        {
            splits.insert(*right, (*range, *index));
        }
    }
    let mut lost: BTreeSet<u64> = BTreeSet::new();
    let mut voices = Voices {
        splits,
        again: BTreeMap::new(),
        marked: BTreeSet::new(),
    };
    for traced in events {
        match traced.event {
            TraceEvent::RaftRefused { server, .. } => {
                lost.insert(*server);
                voices.again.retain(|(replica, _), _| replica != server);
                voices.marked.retain(|(replica, _)| replica != server);
            }
            TraceEvent::RaftVotesAgain {
                server,
                range,
                last_index,
                restored,
                ..
            } => {
                let told_at = voices.again.entry((*server, *range)).or_default();
                // D-316: what a start reads from its disk makes no word older than its leader said it.
                let least = if *restored { *told_at } else { 0 };
                *told_at = least.max(*last_index);
            }
            TraceEvent::RaftReseeded { server, range } => voices.states((*server, *range)),
            TraceEvent::RangeSplit { right, .. } => {
                if let Some(node) = traced.node
                    && voices.of(node, *right).is_some()
                {
                    voices.again.entry((node, *right)).or_insert(0);
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = traced.node {
                    voices.again.remove(&(node, *range));
                    voices.marked.remove(&(node, *range));
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted: true,
                pre,
            } if lost.contains(server) && voices.of(*server, *range).is_none() => {
                let what = if *pre { "pre-vote" } else { "vote" };
                return Err(format!(
                    "a lost store: server {server} lost its store and then gave server {candidate} its {what} in term {term} of group {range}"
                ));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if lost.contains(server) && voices.of(*server, *range).is_none() => {
                return Err(format!(
                    "a lost store: server {server} lost its store and then led term {term} of group {range}"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Which replicas vote again on the stores that their servers have built since a loss.
// D-315, D-316
struct Voices {
    /// Of each right half its parent, and the index of the split.
    splits: BTreeMap<u64, (u64, u64)>,
    /// The replicas that vote again, each with the index at which its log ended as it was told. It is 0 for one that a
    /// split made after the loss: that one has no word, and each entry of its log is behind the loss.
    again: BTreeMap<(u64, u64), u64>,
    /// The replicas whose store says that it was built after a loss.
    marked: BTreeSet<(u64, u64)>,
}

impl Voices {
    /// The index behind which each entry in the log of `range` on `server` was made after the loss. None where the
    /// replica does not vote.
    fn of(&self, server: u64, range: u64) -> Option<u64> {
        self.of_a_half(server, range, self.splits.len())
    }

    /// The same, by no more than `splits` steps from a right half to its parent. The numbers do not say which of the two
    /// is older: each node takes those of its splits from a lease of its own, and the next split can be under a leader
    /// on another node. So the end is counted. No range stands twice on the way up, and where one does, since a trace
    /// that is wrong can say so, nobody voted.
    fn of_a_half(&self, server: u64, range: u64, splits: usize) -> Option<u64> {
        let replica = (server, range);
        if let Some(told_at) = self.again.get(&replica) {
            return Some(*told_at);
        }
        let (parent, index) = self.splits.get(&range)?;
        if self.marked.contains(&replica) {
            return None;
        }
        let told_at = self.of_a_half(server, *parent, splits.checked_sub(1)?)?;
        (*index > told_at).then_some(0)
    }

    /// `replica` says that its store was built after a loss. One that has been told says so again at each start.
    fn states(&mut self, replica: (u64, u64)) {
        self.marked.insert(replica);
        if self.again.get(&replica) == Some(&0) {
            self.again.remove(&replica);
        }
    }
}

/// A re-seeded store is told once that its loss is settled (D-212). The word is durable
/// before [`TraceEvent::RaftReseedSettled`] says that it was taken, and it belongs to the
/// store: a restart keeps it, and so does an install into that store. A second one for the
/// same store says that something lost the first. The replica's answers carried the mark
/// again in between, and a new leader would have waited for one more fence.
///
/// The memory of a replica ends with the store: at the server's next
/// [`TraceEvent::RaftRefused`], and at a [`TraceEvent::RangeRemoved`] of the range on it.
///
/// # Errors
///
/// The first store that is told a second time.
// D-212
pub fn settled_once<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    let mut told: BTreeMap<(u64, u64), Term> = BTreeMap::new();
    for traced in events {
        let traced = traced.into();
        match traced.event {
            TraceEvent::RaftRefused { server, .. } => {
                told.retain(|&(replica, _), _| replica != *server);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = traced.node {
                    told.remove(&(node, *range));
                }
            }
            TraceEvent::RaftReseedSettled {
                server,
                range,
                term,
            } => {
                if let Some(first) = told.insert((*server, *range), *term) {
                    return Err(format!(
                        "a lost store: server {server} was told in term {first} that the loss of group {range} is settled, and again in term {term} on the same store"
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// A store that was built after a loss gets its vote back only behind its fence (D-315): a leader of that term has put a
/// fence behind the loss, that entry is committed, and the store holds it. A store that votes with less can elect a
/// leader that lacks a committed entry.
///
/// It goes by the trace alone. The commit is the one of the leader that raised the fence. What the store holds is what it
/// has appended since the loss, or a snapshot that it has installed. A fence that was raised for the store before the last
/// loss is none for the next one, so the server's [`TraceEvent::RaftRefused`] ends what was known of both. That such a
/// store is silent before the word is asked by [`no_vote_after_a_loss`].
///
/// A start that restores the word from its disk is asked the same (D-316), so one that makes a word up is caught. The
/// term of the leader that said it is not on the disk. So the fence may be of any term up to the store's own, and lies
/// no further than the index that the store keeps with the word. Where the trace has the word itself, the index is that
/// one's.
///
/// # Errors
///
/// The first store that votes again too early, with what was missing.
// D-315: a store that was built after a loss votes again.
pub fn votes_again_behind_a_fence<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    type Replica = (u64, u64);
    type Log = (u64, BTreeMap<u64, u64>);
    // Of each replica since its server's last loss: the fences, each by its leader, term and index, and the log, through
    // where a snapshot covers it and the term of each entry.
    let mut fences: BTreeMap<Replica, Vec<(u64, u64, u64)>> = BTreeMap::new();
    let mut logs: BTreeMap<Replica, Log> = BTreeMap::new();
    let mut commits: BTreeMap<(u64, u64, u64), u64> = BTreeMap::new();
    // D-316: the index of the word that a leader said to each replica, until its store goes.
    let mut words: BTreeMap<Replica, u64> = BTreeMap::new();
    for traced in events {
        let traced = traced.into();
        match traced.event {
            TraceEvent::RaftRefused { server, .. } => {
                fences.retain(|&(replica, _), _| replica != *server);
                logs.retain(|&(replica, _), _| replica != *server);
                words.retain(|&(replica, _), _| replica != *server);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = traced.node {
                    words.remove(&(node, *range));
                }
            }
            TraceEvent::RaftFenced {
                server,
                range,
                term,
                follower,
                index,
            } => {
                let of = fences.entry((*follower, *range)).or_default();
                of.push((*server, *term, *index));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                let known = commits.entry((*server, *range, *term)).or_default();
                *known = (*known).max(*index);
            }
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } => {
                let log = logs.entry((*server, *range)).or_default();
                log.1.insert(*index, *entry_term);
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                let log = logs.entry((*server, *range)).or_default();
                log.1.retain(|index, _| index < from_index);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                let log = logs.entry((*server, *range)).or_default();
                log.0 = log.0.max(*last_index);
            }
            TraceEvent::RaftVotesAgain {
                server,
                range,
                term,
                last_index,
                restored,
            } => {
                let of = (*server, *range);
                let raised = fences.get(&of).into_iter().flatten();
                let its = |&&(_, at, index): &&(u64, u64, u64)| match restored {
                    true => at <= *term && index <= *last_index,
                    false => at == *term,
                };
                let raised: Vec<_> = raised.filter(its).collect();
                let word = words
                    .get(&of)
                    .filter(|word| *restored && *word != last_index);
                if let Some(word) = word {
                    return Err(format!(
                        "a lost store: server {server} says that the word of group {range} on its disk was said at index {last_index}, and its leader said it at {word}"
                    ));
                }
                if !restored {
                    words.insert(of, *last_index);
                }
                let committed = |&(leader, at, index): &(u64, u64, u64)| {
                    let known = commits.get(&(leader, *range, at));
                    known.is_some_and(|&known| known >= index)
                };
                let log = logs.entry(of).or_default();
                let holds = |&(_, at, index): &(u64, u64, u64)| {
                    log.0 >= index || log.1.get(&index) == Some(&at)
                };
                let missing = if raised.is_empty() {
                    "no fence stands behind its loss"
                } else if !raised.iter().any(|fence| committed(fence)) {
                    "its fence is not committed"
                } else if !raised.iter().any(|fence| committed(fence) && holds(fence)) {
                    "the store does not hold its fence"
                } else {
                    continue;
                };
                let by = if *restored {
                    " by the word on its disk"
                } else {
                    ""
                };
                return Err(format!(
                    "a lost store: server {server} votes again in term {term} of group {range}{by}, and {missing}"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Every log invariant at once, the first violation in the order above; the
/// majority check needs the cluster size and is [`commit_majority`], and
/// [`no_vote_after_a_loss`], [`settled_once`] and [`votes_again_behind_a_fence`] are asked on
/// their own.
///
/// # Errors
///
/// See each check.
pub fn all<'a, I, T>(events: I) -> Result<(), String>
where
    I: IntoIterator<Item = T>,
    T: Into<Traced<'a>>,
{
    folded(events).verdict()
}

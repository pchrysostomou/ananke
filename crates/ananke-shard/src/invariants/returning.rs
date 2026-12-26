//! Check 23 of SHARD.md §8: a range comes back to a node only at or above its removal, and the
//! new replica goes on from what the old one promised (D-211).
//!
//! A node deletes its replica of a range on a leader's answer that leaves the node out. With the
//! replica go the entries that it acknowledged and the votes that it gave. Others may still
//! count both. So the node keeps a mark of the range outside its engine: the generation of that
//! answer, and its replica's last term and vote. The check holds it to them, for each node and
//! range:
//!
//! 1. **No replica from before the removal.** A `RangeCreated` of a generation below the highest
//!    at which the node left the range is a violation, whatever made the replica: an install, a
//!    split's apply or a start.
//! 2. **The mark is the answer's.** A collection says what its node keeps
//!    ([`ananke_env::RemovalKept`]). The generation has to be that of a leader's answer to the
//!    read that the record names, and a round must have confirmed the answer: no leader tells a
//!    node by its lease that it is out.
//! 3. **A start finds every mark.** `RangesRestated` names each range that the node is known to
//!    have left, at that generation or a later one.
//! 4. **A replica does not vanish.** A range of which the node had a replica is held at its next
//!    start, unless the store was refused between, or the start names it as left. The generation
//!    it names is then not below the last one that the replica stated, since every deletion rests
//!    on an answer at that generation or a later one. So a deletion whose `RangeRemoved` a crash
//!    cut from the trace is told from a replica that was lost. The starts after a crash that this
//!    clause judged are counted ([`super::judged`], D-216).
//! 5. **The term and the vote go on.** A collection keeps the term its replica stated last, or a
//!    later one, with the vote given in it. The first term of a later replica is not below the
//!    kept one, and in the kept term it votes for nobody but the kept vote's server.
//! 6. **A range that has ended does not come back** (D-NNN). A merge took it in. Whatever ended the
//!    node's replica then, the merge itself, a snapshot that replaced it or a collection on the word
//!    of the range that holds its keys now, the node raised its mark to *never* before (SHARD.md
//!    §6). So clause 1 refuses every later replica and clause 3 asks each start for that mark. No
//!    start holds the range either, once the replica is gone. Where a crash cut the `RangeRemoved`,
//!    the start tells the same: it holds the replica no more, and another range over its first key
//!    at a generation above the replica's. A range has its first key as long as it lives, so this
//!    one has ended, and the mark that the start names has to be at never.
//!
//! **Across a removal only.** Clause 5 compares a replica with the last one that a removal ended,
//! and not with the last one the node had. A node that lost its engine is fed again by a leader
//! whose term can be lower than the one its lost replica stood in. That is right: the replica is
//! quarantined and never votes (D-035, D-042). So a refusal of the store forgets what the
//! replicas in it stated. It forgets nothing of a mark, which is not in the store.
//!
//! **What it does not see.** A mark is durable before the deletion, and a node that hears its
//! leader in between keeps the replica with the mark beside it. So does one that a crash stops
//! between a mark at never and the deletion. No record says so until the next
//! start states the mark. A replica made from a state below it before then passes here. So does
//! one made from below a mark, if a crash cuts its `RangeCreated` from the trace: the start then
//! states a replica from below the mark, as it does for the node that kept one. A replica that
//! came back at the very generation of its removal, and has stated no later one, can be lost at a
//! crash and pass clause 4 for one that was collected again. And a deletion whose `RangeRemoved` a
//! crash cut is not held to clause 2. The start says at which generation the node left, and not
//! which answer told it so. One that a lease gave passes, and so does a generation that no leader
//! answered. What the old replica had stated still binds the next one. Clause 6 knows a cut merge
//! from the ranges that the start states. If none of them holds the first key of the replica that
//! is gone, a mark below never passes: the merged range can have been split again since, and its
//! right half have left the node.
// D-211
// D-216: how often clause 4 had something to judge.
// D-NNN: clause 6.

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, RemovalKept, TraceEvent};
use ananke_raft::steps::{Map, Set};
use bytes::Bytes;

use super::Spans;
use super::removal::NEVER;

/// A node and a range.
type Replica = (u64, u64);

/// A term, and whom the replica voted for in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Promised {
    term: u64,
    vote: Option<u64>,
}

impl Promised {
    /// What two replicas of one node promised together: the later term with its vote.
    fn and(self, other: Self) -> Self {
        match self.term.cmp(&other.term) {
            std::cmp::Ordering::Less => other,
            std::cmp::Ordering::Greater => self,
            std::cmp::Ordering::Equal => Self {
                term: self.term,
                vote: self.vote.or(other.vote),
            },
        }
    }
}

/// What a node's replica of a range stated last of its span and its generation.
#[derive(Clone, Debug, Default)]
struct Held {
    start: Bytes,
    end: Bytes,
    generation: u64,
}

/// Check 23's fold: this module's documentation says what it holds.
#[derive(Clone, Debug, Default)]
pub(super) struct Returning {
    /// The highest generation at which each node left each range. It is `NEVER` where the range has
    /// ended.
    left: Map<Replica, u64>,
    /// What the replicas that a removal ended had promised.
    promised: Map<Replica, Promised>,
    /// What each node's replica of a range stated last of its term, and of its vote in it. The
    /// node's next one goes on from it, so nothing but a refusal of the store ends it.
    stated: Map<Replica, Promised>,
    /// The replicas made since a removal that have not stated a term yet.
    awaited: Set<Replica>,
    /// The leaders' answers to each collector's read, by the asker, the range and the read's
    /// number: the generations answered, and whether a round confirmed one of that generation.
    answers: Map<(u64, u64, u64), Map<Option<u64>, bool>>,
    /// The replicas that each node holds, by their range, with what each stated last.
    held: Map<u64, Map<u64, Held>>,
    /// The nodes that crashed and have closed no start since.
    // D-216
    crashed: Set<u64>,
    /// How many starts after a crash clause 4 judged.
    // D-216
    pub(super) starts: usize,
    /// How many replicas those starts had to name.
    // D-216
    pub(super) replicas: usize,
    violation: Option<String>,
}

impl Returning {
    /// Folds one record.
    pub(super) fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCollectionAnswered {
                range,
                asker,
                seq,
                lease,
                generation,
                ..
            } => {
                let answers = self.answers.entry((*asker, *range, *seq)).or_default();
                *answers.entry(*generation).or_default() |= !lease;
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                start,
                end,
                generation,
                ..
            } => {
                if let Some(node) = node {
                    let replica = (node, *range);
                    self.holds(replica, (start, end), *generation);
                    if let Some(&left) = self.left.get(&replica) {
                        self.awaited.insert(replica);
                        if *generation < left {
                            self.fault(format!(
                                "node {node} made a replica of range {range} at generation \
                                 {generation} (cause: {}), and it had left the range {}",
                                cause.as_str(),
                                since(left)
                            ));
                        }
                    }
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                start,
                end,
                generation,
                ..
            } => {
                if let Some(node) = node {
                    self.stands((node, *range));
                    self.holds((node, *range), (start, end), *generation);
                }
            }
            TraceEvent::RangeRemoved {
                range, cause, kept, ..
            } => {
                if let Some(node) = node {
                    self.removed((node, *range), *cause, *kept);
                }
            }
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => {
                if let Some(node) = node {
                    self.started(node, ranges, departed);
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                if let Some(node) = node {
                    self.crashed.insert(node);
                }
            }
            TraceEvent::RaftRefused { .. } => {
                if let Some(node) = node {
                    self.held.remove(&node);
                    self.stated.retain(|&(of, _), _| of != node);
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                ..
            } => self.states((*server, *range), *term, None),
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                // A candidate has voted for itself.
                let vote = (*role == "candidate").then_some(*server);
                self.states((*server, *range), *term, vote);
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted: true,
                pre: false,
            } => self.votes((*server, *range), *term, *candidate),
            _ => {}
        }
    }

    /// Keeps the first violation.
    fn fault(&mut self, what: String) {
        self.violation
            .get_or_insert_with(|| format!("return after removal: {what}"));
    }

    /// `replica` has the span `start..end` at `generation` from here.
    fn holds(&mut self, replica: Replica, (start, end): (&Bytes, &Bytes), generation: u64) {
        let (node, range) = replica;
        let (start, end) = (start.clone(), end.clone());
        let now = Held {
            start,
            end,
            generation,
        };
        self.held.entry(node).or_default().insert(range, now);
    }

    /// The node of `replica` says that it holds it, and not that it made it. That is a violation
    /// of clause 6 where the range has ended and the node had no replica of it left.
    // D-NNN
    fn stands(&mut self, replica: Replica) {
        let (node, range) = replica;
        let held = self.held.get(&node);
        if self.left.get(&replica) == Some(&NEVER)
            && !held.is_some_and(|held| held.contains_key(&range))
        {
            self.fault(format!(
                "node {node} holds a replica of range {range}, and it had left the range for good"
            ));
        }
    }

    /// `replica` was removed, and its node says that it keeps `kept`: clause 2, and what clause 5
    /// says of the kept term and vote. A range that has ended never comes back, so its node keeps
    /// no term and no vote of it. Check 14 asks what such a removal rests on.
    fn removed(&mut self, replica: Replica, cause: RangeRemovedCause, kept: Option<RemovalKept>) {
        let (node, range) = replica;
        if let Some(held) = self.held.get_mut(&node) {
            held.remove(&range);
        }
        if cause != RangeRemovedCause::Collected {
            // D-NNN
            self.left.insert(replica, NEVER);
            return;
        }
        let Some(kept) = kept else {
            self.fault(format!(
                "node {node} collected its replica of range {range} and says nothing of what it \
                 keeps"
            ));
            return;
        };
        let at = kept.excluded_at;
        let answered = self
            .answers
            .get(&(node, range, kept.seq))
            .and_then(|answers| answers.get(&Some(at)));
        match answered {
            None => self.fault(format!(
                "node {node} left range {range} at generation {at}, which no leader answered \
                 its read {}",
                kept.seq
            )),
            Some(false) => self.fault(format!(
                "node {node} left range {range} at generation {at} on an answer that its leader \
                 gave by its lease"
            )),
            Some(true) => {}
        }
        let keeps = Promised {
            term: kept.term,
            vote: kept.vote,
        };
        let last = self.stated.get(&replica).copied().unwrap_or_default();
        if last.term > keeps.term
            || (last.term == keeps.term && last.vote.is_some() && last.vote != keeps.vote)
        {
            self.fault(format!(
                "node {node} keeps {} of its replica of range {range}, which had stated {}",
                words(keeps),
                words(last)
            ));
        }
        let left = self.left.entry(replica).or_default();
        *left = (*left).max(at);
        self.promise(replica, keeps);
    }

    /// `replica`, which a removal ended, had promised `last`.
    fn promise(&mut self, replica: Replica, last: Promised) {
        let promised = self.promised.entry(replica).or_default();
        *promised = promised.and(last);
    }

    /// `node` closed a start with replicas of `ranges`, and says that it left those of
    /// `departed`: clauses 3 and 4, and clause 6 of a start.
    fn started(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        // D-NNN
        for &range in ranges {
            self.stands((node, range));
        }
        let marks: Map<u64, u64> = departed.iter().copied().collect();
        let known: Vec<(u64, u64)> = self
            .left
            .range((node, 0)..=(node, u64::MAX))
            .map(|(&(_, range), &at)| (range, at))
            .collect();
        for (range, at) in known {
            let found = marks.get(&range);
            if found.is_none_or(|found| *found < at) {
                self.fault(format!(
                    "node {node} left range {range} {}, and its start finds {}",
                    since(at),
                    found.map_or("no mark of it".to_owned(), |found| format!(
                        "its mark at generation {found}"
                    ))
                ));
            }
        }
        let held = self.held.remove(&node).unwrap_or_default();
        if self.crashed.remove(&node) {
            self.starts += 1;
            self.replicas += held.len();
        }
        // D-NNN: what the start holds, for the first replica that is gone and asks it.
        let mut standing: Option<Spans> = None;
        for (&range, gone) in held.iter().filter(|(range, _)| !ranges.contains(range)) {
            let generation = gone.generation;
            let found = marks.get(&range);
            if found.is_none_or(|found| *found < generation) {
                self.fault(format!(
                    "node {node} had a replica of range {range} at generation {generation}, and \
                     its start neither holds it nor says that the node left the range then or \
                     since"
                ));
            }
            // D-NNN
            if let Some(&found) = found.filter(|found| **found < NEVER)
                && gone.start < gone.end
                && let Some((over, _)) = standing
                    .get_or_insert_with(|| spans_of(ranges, &held))
                    .holding(&gone.start)
                && held[&over].generation > generation
            {
                self.fault(format!(
                    "node {node} had a replica of range {range} at generation {generation}, and \
                     its start holds range {over} over the range's first key at generation {}: \
                     the range has ended, and the start finds its mark at generation {found}",
                    held[&over].generation
                ));
            }
            // Deleted, and a crash cut its `RangeRemoved` from the trace.
            if let Some(&last) = self.stated.get(&(node, range)) {
                self.promise((node, range), last);
            }
        }
        // One below what is known of the node was a violation above.
        for (&range, &at) in &marks {
            self.left.insert((node, range), at);
        }
        let held = ranges
            .iter()
            .map(|range| (*range, held.get(range).cloned().unwrap_or_default()))
            .collect();
        self.held.insert(node, held);
    }

    /// `replica` states `term`, with the vote for itself where it stands as a candidate. The
    /// first term of a replica made after a removal is where clause 5 is asked.
    fn states(&mut self, replica: Replica, term: u64, vote: Option<u64>) {
        if self.awaited.remove(&replica)
            && let Some(promised) = self.promised.get(&replica).copied()
            && term < promised.term
        {
            let (node, range) = replica;
            self.fault(format!(
                "node {node}'s new replica of range {range} starts in term {term}, and the one it \
                 deleted had stated {}",
                words(promised)
            ));
        }
        let stated = self.stated.entry(replica).or_default();
        if stated.term != term {
            *stated = Promised { term, vote };
        } else if vote.is_some() {
            stated.vote = vote;
        }
    }

    /// `replica` granted `candidate` its vote in `term`: a second one in the kept term is what
    /// clause 5 forbids.
    fn votes(&mut self, replica: Replica, term: u64, candidate: u64) {
        if let Some(promised) = self.promised.get(&replica).copied()
            && promised.term == term
            && let Some(before) = promised.vote
            && before != candidate
        {
            let (node, range) = replica;
            self.fault(format!(
                "node {node} voted for server {candidate} in range {range}'s term {term}, and the \
                 replica it deleted had voted for server {before} in it"
            ));
        }
        self.states(replica, term, Some(candidate));
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// The spans of `ranges`, as `held` has them.
// D-NNN
fn spans_of(ranges: &[u64], held: &Map<u64, Held>) -> Spans {
    let mut spans = Spans::default();
    for range in ranges {
        if let Some(Held { start, end, .. }) = held.get(range) {
            spans.set(*range, Some((start.clone(), end.clone())));
        }
    }
    spans
}

/// In words, since when a node is out of a range that it left at generation `left`.
// D-NNN
fn since(left: u64) -> String {
    if left == NEVER {
        "for good".to_owned()
    } else {
        format!("at generation {left}")
    }
}

/// `promised` in words.
fn words(promised: Promised) -> String {
    match promised.vote {
        Some(vote) => format!("term {} with a vote for server {vote}", promised.term),
        None => format!("term {} with no vote", promised.term),
    }
}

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
//!    cut from the trace is told from a replica that was lost.
//! 5. **The term and the vote go on.** A collection keeps the term its replica stated last, or a
//!    later one, with the vote given in it. The first term of a later replica is not below the
//!    kept one, and in the kept term it votes for nobody but the kept vote's server.
//!
//! **Across a removal only.** Clause 5 compares a replica with the last one that a removal ended,
//! and not with the last one the node had. A node that lost its engine is fed again by a leader
//! whose term can be lower than the one its lost replica stood in. That is right: the replica is
//! quarantined and never votes (D-035, D-042). So a refusal of the store forgets what the
//! replicas in it stated. It forgets nothing of a mark, which is not in the store.
//!
//! **What it does not see.** A mark is durable before the deletion, and a node that hears its
//! leader in between keeps the replica with the mark beside it. No record says so until the next
//! start states the mark. A replica made from a state below it before then passes here. So does
//! one made from below a mark, if a crash cuts its `RangeCreated` from the trace: the start then
//! states a replica from below the mark, as it does for the node that kept one. A replica that
//! came back at the very generation of its removal, and has stated no later one, can be lost at a
//! crash and pass clause 4 for one that was collected again. And a deletion whose `RangeRemoved` a
//! crash cut is not held to clause 2. The start says at which generation the node left, and not
//! which answer told it so. One that a lease gave passes, and so does a generation that no leader
//! answered. What the old replica had stated still binds the next one.
// D-211

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, RemovalKept, TraceEvent};

#[cfg(test)]
thread_local! {
    /// The line that is taken out, 0 for none.
    pub(super) static CUT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Whether line `line` is there.
fn has(line: u32) -> bool {
    #[cfg(test)]
    let cut = CUT.get();
    #[cfg(not(test))]
    let cut = 0;
    cut != line
}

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
                vote: match (has(56), has(57)) {
                    (false, _) => self.vote,
                    (_, false) => other.vote,
                    _ => self.vote.or(other.vote),
                },
            },
        }
    }
}

/// Check 23's fold: this module's documentation says what it holds.
#[derive(Clone, Debug, Default)]
pub(super) struct Returning {
    /// The highest generation at which each node left each range.
    left: BTreeMap<Replica, u64>,
    /// What the replicas that a removal ended had promised.
    promised: BTreeMap<Replica, Promised>,
    /// What each node's replica of a range stated last of its term, and of its vote in it. The
    /// node's next one goes on from it, so nothing but a refusal of the store ends it.
    stated: BTreeMap<Replica, Promised>,
    /// The replicas made since a removal that have not stated a term yet.
    awaited: BTreeSet<Replica>,
    /// The leaders' answers to each collector's read, by the asker, the range and the read's
    /// number: the generations answered, and whether a round confirmed one of that generation.
    answers: BTreeMap<(u64, u64, u64), BTreeMap<Option<u64>, bool>>,
    /// The replicas that each node holds, by their range, with the generation that each stated
    /// last.
    held: BTreeMap<u64, BTreeMap<u64, u64>>,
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
                let asker = if has(3) { *asker } else { 4 };
                let range = if has(4) { *range } else { 6 };
                let answers = self.answers.entry((asker, range, *seq)).or_default();
                let confirmed = answers.entry(*generation).or_default();
                *confirmed = (has(2) && *confirmed) || !lease || !has(1);
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                generation,
                ..
            } => {
                if let Some(node) = node {
                    let replica = (node, *range);
                    if has(5) {
                        self.held
                            .entry(node)
                            .or_default()
                            .insert(*range, *generation);
                    }
                    let left = self
                        .left
                        .iter()
                        .filter(|((of, what), _)| {
                            (*of == node || !has(6)) && (*what == *range || !has(7))
                        })
                        .map(|(_, left)| *left)
                        .max();
                    if let Some(left) = left {
                        if has(8) {
                            self.awaited.insert(replica);
                        }
                        if has(9) && (*generation < left || (!has(10) && *generation == left)) {
                            self.fault(format!(
                                "node {node} made a replica of range {range} at generation \
                                 {generation} (cause: {}), and it had left the range at \
                                 generation {left}",
                                cause.as_str()
                            ));
                        }
                    }
                }
            }
            TraceEvent::RangeDescriptor {
                range, generation, ..
            } => {
                if let Some(node) = node
                    && has(11)
                {
                    self.held
                        .entry(node)
                        .or_default()
                        .insert(*range, *generation);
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
            TraceEvent::RaftRefused { .. } => {
                if let Some(node) = node {
                    if has(12) {
                        self.held.remove(&node);
                    }
                    if has(13) {
                        self.stated.retain(|&(of, _), _| of != node);
                    }
                    if !has(14) {
                        self.held.clear();
                    }
                    if !has(15) {
                        self.stated.clear();
                    }
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                ..
            } if has(16) => self.states((*server, *range), *term, None),
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                // A candidate has voted for itself.
                let vote = (*role == "candidate" && has(17)).then_some(*server);
                if has(18) {
                    self.states((*server, *range), *term, vote);
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted,
                pre,
            } if (*granted || !has(19)) && (!*pre || !has(20)) => {
                self.votes((*server, *range), *term, *candidate);
            }
            _ => {}
        }
    }

    /// Keeps the first violation.
    fn fault(&mut self, what: String) {
        if has(21) {
            self.violation
                .get_or_insert_with(|| format!("return after removal: {what}"));
        } else {
            self.violation = Some(format!("return after removal: {what}"));
        }
    }

    /// `replica` was removed, and its node says that it keeps `kept`: clause 2, and what clause 5
    /// says of the kept term and vote. A range that a merge ended never comes back, and nothing
    /// is kept of it.
    fn removed(&mut self, replica: Replica, cause: RangeRemovedCause, kept: Option<RemovalKept>) {
        let (node, range) = replica;
        if let Some(held) = self.held.get_mut(&node) {
            if has(22) {
                held.remove(&range);
            }
        }
        if cause != RangeRemovedCause::Collected && has(23) {
            return;
        }
        let Some(kept) = kept else {
            if has(24) {
                self.fault(format!(
                    "node {node} collected its replica of range {range} and says nothing of what it \
                     keeps"
                ));
            }
            return;
        };
        let at = kept.excluded_at;
        let answers = if has(25) {
            self.answers.get(&(node, range, kept.seq))
        } else {
            self.answers
                .range((node, range, 0)..=(node, range, u64::MAX))
                .map(|(_, answers)| answers)
                .next()
        };
        let answered = answers.and_then(|answers| {
            if has(26) {
                answers.get(&Some(at))
            } else {
                answers.values().next()
            }
        });
        match answered {
            None if !has(27) => {}
            None => self.fault(format!(
                "node {node} left range {range} at generation {at}, which no leader answered \
                 its read {}",
                kept.seq
            )),
            Some(false) if !has(28) => {}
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
        if (has(29) && last.term > keeps.term)
            || (!has(32) && last.term == keeps.term)
            || (has(30)
                && last.term == keeps.term
                && (last.vote.is_some() || !has(31))
                && last.vote != keeps.vote)
        {
            self.fault(format!(
                "node {node} keeps {} of its replica of range {range}, which had stated {}",
                words(keeps),
                words(last)
            ));
        }
        let left = self.left.entry(replica).or_default();
        *left = if has(33) { (*left).max(at) } else { at };
        if has(34) {
            self.promise(replica, keeps);
        }
    }

    /// `replica`, which a removal ended, had promised `last`.
    fn promise(&mut self, replica: Replica, last: Promised) {
        let promised = self.promised.entry(replica).or_default();
        *promised = if has(35) { promised.and(last) } else { last };
    }

    /// `node` closed a start with replicas of `ranges`, and says that it left those of
    /// `departed`: clauses 3 and 4.
    fn started(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        let marks: BTreeMap<u64, u64> = departed.iter().copied().collect();
        let known: Vec<(u64, u64)> = self
            .left
            .iter()
            .filter(|((of, _), _)| *of == node || !has(36))
            .map(|(&(_, range), &at)| (range, at))
            .collect();
        for (range, at) in known {
            let found = marks.get(&range);
            if has(37)
                && found.is_none_or(|found| (has(38) && *found < at) || (!has(39) && *found == at))
            {
                self.fault(format!(
                    "node {node} left range {range} at generation {at}, and its start finds {}",
                    found.map_or("no mark of it".to_owned(), |found| format!(
                        "its mark at generation {found}"
                    ))
                ));
            }
        }
        let held = self.held.remove(&node).unwrap_or_default();
        for (&range, &generation) in held.iter().filter(|(range, _)| !ranges.contains(range)) {
            let found = marks.get(&range);
            if has(40)
                && found.is_none_or(|found| {
                    (has(41) && *found < generation) || (!has(42) && *found == generation)
                })
            {
                self.fault(format!(
                    "node {node} had a replica of range {range} at generation {generation}, and \
                     its start neither holds it nor says that the node left the range then or \
                     since"
                ));
            }
            // Deleted, and a crash cut its `RangeRemoved` from the trace.
            if let Some(&last) = self.stated.get(&(node, range))
                && has(43)
            {
                self.promise((node, range), last);
            }
        }
        // One below what is known of the node was a violation above.
        for (&range, &at) in &marks {
            if has(44) {
                self.left.insert((node, range), at);
            }
        }
        let held = ranges
            .iter()
            .filter(|_| has(45))
            .map(|range| {
                let held = held.get(range).copied().filter(|_| has(46));
                (*range, held.unwrap_or_default())
            })
            .collect();
        self.held.insert(node, held);
    }

    /// `replica` states `term`, with the vote for itself where it stands as a candidate. The
    /// first term of a replica made after a removal is where clause 5 is asked.
    fn states(&mut self, replica: Replica, term: u64, vote: Option<u64>) {
        let asked = if has(47) {
            self.awaited.remove(&replica)
        } else {
            self.awaited.contains(&replica)
        };
        if asked
            && let Some(promised) = self.promised.get(&replica).copied()
            && ((has(48) && term < promised.term) || (!has(49) && term == promised.term))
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
            *stated = Promised {
                term,
                vote: if has(50) { vote } else { vote.or(stated.vote) },
            };
        } else if vote.is_some() || !has(51) {
            stated.vote = vote;
        }
    }

    /// `replica` granted `candidate` its vote in `term`: a second one in the kept term is what
    /// clause 5 forbids.
    fn votes(&mut self, replica: Replica, term: u64, candidate: u64) {
        if let Some(promised) = self.promised.get(&replica).copied()
            && has(52)
            && (promised.term == term || !has(53))
            && let Some(before) = promised.vote
            && (before != candidate || !has(54))
        {
            let (node, range) = replica;
            self.fault(format!(
                "node {node} voted for server {candidate} in range {range}'s term {term}, and the \
                 replica it deleted had voted for server {before} in it"
            ));
        }
        if has(55) {
            self.states(replica, term, Some(candidate));
        }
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

/// `promised` in words.
fn words(promised: Promised) -> String {
    match promised.vote {
        Some(vote) => format!("term {} with a vote for server {vote}", promised.term),
        None => format!("term {} with no vote", promised.term),
    }
}

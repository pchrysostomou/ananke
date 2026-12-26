use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, RemovalKept, TraceEvent};

type Replica = (u64, u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Promised {
    term: u64,
    vote: Option<u64>,
}

impl Promised {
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

#[derive(Clone, Debug, Default)]
pub(super) struct Returning {
    left: BTreeMap<Replica, u64>,
    promised: BTreeMap<Replica, Promised>,
    stated: BTreeMap<Replica, Promised>,
    awaited: BTreeSet<Replica>,
    answers: BTreeMap<(u64, u64, u64), BTreeMap<Option<u64>, bool>>,
    held: BTreeMap<u64, BTreeMap<u64, u64>>,
    crashed: BTreeSet<u64>,
    pub(super) starts: usize,
    pub(super) replicas: usize,
    violation: Option<String>,
}

impl Returning {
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
                generation,
                ..
            } => {
                if let Some(node) = node {
                    let replica = (node, *range);
                    self.held
                        .entry(node)
                        .or_default()
                        .insert(*range, *generation);
                    if let Some(&left) = self.left.get(&replica) {
                        self.awaited.insert(replica);
                        if *generation < left {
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
                if let Some(node) = node {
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

    fn fault(&mut self, what: String) {
        self.violation
            .get_or_insert_with(|| format!("return after removal: {what}"));
    }

    fn removed(&mut self, replica: Replica, cause: RangeRemovedCause, kept: Option<RemovalKept>) {
        let (node, range) = replica;
        if let Some(held) = self.held.get_mut(&node) {
            held.remove(&range);
        }
        if cause != RangeRemovedCause::Collected {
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

    fn promise(&mut self, replica: Replica, last: Promised) {
        let promised = self.promised.entry(replica).or_default();
        *promised = promised.and(last);
    }

    fn started(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        let marks: BTreeMap<u64, u64> = departed.iter().copied().collect();
        let known: Vec<(u64, u64)> = self
            .left
            .range((node, 0)..=(node, u64::MAX))
            .map(|(&(_, range), &at)| (range, at))
            .collect();
        for (range, at) in known {
            let found = marks.get(&range);
            if found.is_none_or(|found| *found < at) {
                self.fault(format!(
                    "node {node} left range {range} at generation {at}, and its start finds {}",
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
        for (&range, &generation) in held.iter().filter(|(range, _)| !ranges.contains(range)) {
            let found = marks.get(&range);
            if found.is_none_or(|found| *found < generation) {
                self.fault(format!(
                    "node {node} had a replica of range {range} at generation {generation}, and \
                     its start neither holds it nor says that the node left the range then or \
                     since"
                ));
            }
            if let Some(&last) = self.stated.get(&(node, range)) {
                self.promise((node, range), last);
            }
        }
        for (&range, &at) in &marks {
            self.left.insert((node, range), at);
        }
        let held = ranges
            .iter()
            .map(|range| (*range, held.get(range).copied().unwrap_or_default()))
            .collect();
        self.held.insert(node, held);
    }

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

    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

fn words(promised: Promised) -> String {
    match promised.vote {
        Some(vote) => format!("term {} with a vote for server {vote}", promised.term),
        None => format!("term {} with no vote", promised.term),
    }
}

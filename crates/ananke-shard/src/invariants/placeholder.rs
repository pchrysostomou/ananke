//! SHARD.md §8's check 20, a placeholder votes once.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::steps::{Map, Set};

/// How many splits back a range is followed. A trace in which a range comes from itself ends there.
const GENERATIONS: usize = 1_000;

/// A node, and a range that is meant on it.
type Place = (u64, u64);

/// The term that a node has voted in and for whom, 0 and nobody where it never voted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Promise {
    term: u64,
    vote: Option<u64>,
}

impl Promise {
    /// Whether a node that has promised this may say `later` afterwards: a later term, or the
    /// same one with the same vote.
    fn allows(self, later: Self) -> bool {
        later.term > self.term
            || later.term == self.term && (self.vote.is_none() || later.vote == self.vote)
    }
}

impl std::fmt::Display for Promise {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.vote {
            Some(vote) => write!(f, "its vote in term {} to node {vote}", self.term),
            None => write!(f, "no vote up to term {}", self.term),
        }
    }
}

/// Check 20, a placeholder votes once (SHARD.md §8, Q22). A placeholder is what a node keeps for
/// a range that it holds no replica of. A node holds one from a `RangeCreated` of the range or a
/// `RangesRestated` that names it, to its `RangeRemoved` of the range or its `RaftRefused`. These
/// are violations:
///
/// 1. **A grant that a placeholder may not give**, vote or pre-vote: on a node that has lost a
///    store, or that has held a replica of the range. Only a node whose engine has never held the
///    range has nothing to forget.
/// 2. **A grant with nothing kept behind it.** A placeholder says in `RangePromised` what its node
///    has promised, when it is made and after each vote's write. A vote has to be the last promise
///    said. A pre-vote has to be for a later term than that. A placeholder that has said nothing
///    since its node started grants nothing.
/// 3. **A promise taken back**: what a node says that it has promised is of an earlier term than
///    before, or of the same term with another vote. A restart that has lost a vote shows here,
///    whether or not a second candidate asks.
/// 4. **A replica that does not go on from the promise.** The replica that is made in a
///    placeholder's place says its term before it votes, and not because a message told it a later
///    one. That term is the promise's or a later one. In the promise's term it votes for whom the
///    placeholder voted, and so it does not stand in it.
/// 5. **A promise beside a replica.** A node that holds a replica of the range says nothing of a
///    promise. The replica's own term and vote are at that place on the disk, and a placeholder's
///    vote that is written there late takes them away.
///
/// A replica outlives its node's crash, so a crash ends nothing here, and neither does a promise.
/// `RangeReplicaCreated` is folded for the words: a grant that follows one is named a
/// placeholder's.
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
// D-251: until then a placeholder's every grant was a violation.
#[derive(Clone, Debug, Default)]
pub struct PlaceholderVotesOnce {
    /// The replicas that the nodes hold.
    held: Set<Place>,
    /// The replicas that the nodes hold or have held, since the last loss of a store.
    ever: Set<Place>,
    /// The nodes that have lost a store.
    refused: Set<u64>,
    /// Of each right half its parent, and the index of the split, by the record of any node.
    // D-326
    splits: Map<u64, (u64, u64)>,
    /// Where the log of a replica ended as it was told that it votes again, since the node's last loss of a store.
    // D-326
    told: Map<Place, u64>,
    /// The placeholders each node has made: from its `RangeReplicaCreated` to the range's
    /// creation there.
    placeholders: Set<Place>,
    /// What each placeholder's node has promised. It stays for the replica that takes the
    /// placeholder's place, until that is in a later term.
    promised: Map<Place, Promise>,
    /// The placeholders that have said so since their node's last start.
    said: Set<Place>,
    /// The replicas that were made where a vote had been given, and have not said their term.
    silent: Set<Place>,
    /// How many votes of placeholders were judged, pre-votes left out.
    pub(super) votes: usize,
    /// How many replicas were made on a node that had voted as a placeholder.
    pub(super) heirs: usize,
    violation: Option<String>,
}

impl PlaceholderVotesOnce {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => self.made((node, *range)),
            // D-113: a replica durable before its creation was traced.
            TraceEvent::RangesRestated { ranges, .. } => {
                self.said.retain(|(of, _)| *of != node);
                for range in ranges {
                    self.made((node, *range));
                    // A start says each replica's term before this.
                    self.silent.remove(&(node, *range));
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                self.splits.insert(*right, (*range, *index));
            }
            TraceEvent::RaftVotesAgain {
                range,
                last_index,
                restored,
                ..
            } => {
                let place = (node, *range);
                let told_at = self.told.get(&place).copied().filter(|_| *restored);
                let told_at = told_at.unwrap_or_default().max(*last_index);
                self.told.insert(place, told_at);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.told.remove(&(node, *range));
                self.held.remove(&(node, *range));
                self.promised.remove(&(node, *range));
                self.silent.remove(&(node, *range));
            }
            // PROPOSED(D-136): the node's loss is every replica's; what it holds after
            // is what its re-seed restates or an install creates.
            TraceEvent::RaftRefused { .. } => {
                self.refused.insert(node);
                for places in [&mut self.held, &mut self.ever, &mut self.silent] {
                    places.retain(|(of, _)| *of != node);
                }
                self.promised.retain(|(of, _), _| *of != node);
                self.told.retain(|(of, _), _| *of != node);
            }
            TraceEvent::RangeReplicaCreated { range } => {
                self.placeholders.insert((node, *range));
            }
            TraceEvent::RangePromised { range, term, vote } => {
                let now = Promise {
                    term: *term,
                    vote: *vote,
                };
                self.promises((node, *range), now);
            }
            TraceEvent::RaftRecovered { range, term, .. } => {
                self.goes_on((node, *range), *term, None, true);
            }
            TraceEvent::RaftTerm {
                range,
                term,
                role,
                received,
                ..
            } => {
                // A candidate has voted for itself.
                let vote = (*role == "candidate").then_some(node);
                self.goes_on((node, *range), *term, vote, received.is_none());
            }
            TraceEvent::RaftVote {
                range,
                term,
                candidate,
                granted: true,
                pre,
                ..
            } => {
                let place = (node, *range);
                if !self.held.contains(&place) {
                    self.placeholder_grants(place, *term, *candidate, *pre);
                } else if !*pre {
                    self.goes_on(place, *term, Some(*candidate), false);
                }
            }
            _ => {}
        }
    }

    /// A replica of the range is on the node.
    fn made(&mut self, place: Place) {
        self.ever.insert(place);
        self.placeholders.remove(&place);
        let voted = self.promised.get(&place).is_some_and(|kept| kept.term > 0);
        if self.held.insert(place) && voted {
            self.heirs += 1;
            self.silent.insert(place);
        }
    }

    /// The node says what its placeholder has promised: clauses 3 and 5.
    fn promises(&mut self, place: Place, now: Promise) {
        let (node, range) = place;
        if self.held.contains(&place) {
            self.fault(format!(
                "node {node} says that its placeholder has promised {now} for range {range}, and it \
                 holds a replica of the range"
            ));
            return;
        }
        let before = self.promised.insert(place, now).unwrap_or_default();
        self.said.insert(place);
        if !before.allows(now) {
            self.fault(format!(
                "node {node} says that it has promised {now} for range {range}, and it had \
                 promised {before}"
            ));
        }
    }

    /// Whether the trace shows that `range` was made after `node` lost its last store: the split that made it lies behind
    /// the index at which the log of its parent there ended as the word came, or the parent was made so itself. Where it
    /// shows nothing of it, the lost store may have voted in the range.
    // D-326
    fn was_made_after_the_loss(&self, node: u64, range: u64) -> bool {
        let mut made = self.splits.get(&range);
        let mut steps = 0;
        while let Some((parent, index)) = made
            && steps < GENERATIONS
        {
            let told_at = self.told.get(&(node, *parent));
            if told_at.is_some_and(|told_at| index > told_at) {
                return true;
            }
            made = self.splits.get(parent);
            steps += 1;
        }
        false
    }

    /// The placeholder of the range on the node grants `candidate` its vote or pre-vote in `term`:
    /// clauses 1 and 2.
    fn placeholder_grants(&mut self, place: Place, term: u64, candidate: u64, pre: bool) {
        let (node, range) = place;
        self.votes += usize::from(!pre);
        let promise = self.promised.get(&place).copied().unwrap_or_default();
        let vote = Promise {
            term,
            vote: Some(candidate),
        };
        let why = if self.refused.contains(&node) && !self.was_made_after_the_loss(node, range) {
            "having lost a store: it traced no `RangeCreated` of the range and no \
             `RangesRestated` naming it since its last `RaftRefused`"
                .to_owned()
        } else if self.ever.contains(&place) {
            "having held a replica of the range before".to_owned()
        } else if !self.said.contains(&place) {
            "having said nothing since its start of what it has promised".to_owned()
        } else if pre && term <= promise.term {
            format!("having promised {promise}")
        } else if !pre && promise != vote {
            format!("and the last promise that it has kept is {promise}")
        } else {
            return;
        };
        let what = if pre { "pre-vote" } else { "vote" };
        let whose = if self.placeholders.contains(&place) {
            "its placeholder"
        } else {
            "a node that holds no replica of it"
        };
        self.fault(format!(
            "node {node} granted range {range}'s {what} in term {term} to node {candidate} from \
             {whose}, {why}"
        ));
    }

    /// The replica of the range on the node is in `term`, and where `vote` is there has voted for
    /// it: clause 4. `own` says that no message has told it this term.
    fn goes_on(&mut self, place: Place, term: u64, vote: Option<u64>, own: bool) {
        let (node, range) = place;
        let Some(&promise) = self.promised.get(&place) else {
            return;
        };
        let silent = self.silent.remove(&place);
        if term > promise.term {
            self.promised.remove(&place);
        }
        if silent && !own {
            self.fault(format!(
                "the replica of range {range} that node {node} made after it had promised \
                 {promise} did not say its term before term {term} reached it"
            ));
        } else if !promise.allows(Promise {
            term,
            vote: vote.or(promise.vote),
        }) {
            let vote = vote.map_or(String::new(), |vote| format!(" and voted for node {vote}"));
            self.fault(format!(
                "the replica of range {range} on node {node} was in term {term}{vote}, and the \
                 node had promised {promise} before it made it"
            ));
        }
    }

    /// Keeps the first violation.
    fn fault(&mut self, what: String) {
        self.violation.get_or_insert_with(|| {
            format!("placeholder votes once: {what} (SHARD.md §5, §8, check 20; Q22)")
        });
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

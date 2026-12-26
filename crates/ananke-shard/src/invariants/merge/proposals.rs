//! When a coordinator may propose the end of an attempt at a merge (SHARD.md §6), read from
//! [`TraceEvent::RangeMergeProposed`].
//!
//! The leader of the left range L carries an attempt out. It ends it with one of two entries in L's
//! log, `Merge` or `MergeAbort`. It proposes neither before it has applied an entry of its own
//! term: until then its log can hold the other of the two, from an earlier leader, and it has not
//! seen it take effect. And once it has proposed `Merge`, it proposes no abort of the same attempt
//! in that term.
//!
//! Nothing at the apply rests on the two rules: an abort that stands behind the merge of its
//! attempt applies as nothing. They are the second line. So the fold names a proposal that breaks
//! one also where nothing came of it.
//!
//! An abort and then a merge of one attempt breaks no rule. One leader's entries keep their order,
//! so that merge applies as nothing.
// D-NNN

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{MergeEnd, TraceEvent};

/// The two rules. Each keeps its own first violation (D-191).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProposalClause {
    /// A coordinator ends an attempt only after it has applied an entry of its own term.
    OwnTermFirst,
    /// One that has proposed `Merge` proposes no abort of the attempt in the same term.
    NoAbortAfterMerge,
}

/// The two rules as one fold.
#[derive(Clone, Debug, Default)]
pub struct Proposals {
    /// Each proposed `Merge`: L, the attempt's index in L's log, and the term. A term of L has one
    /// leader, so the three name one coordinator too.
    merges: BTreeSet<(u64, u64, u64)>,
    seen: usize,
    first: Option<String>,
    broken: BTreeMap<ProposalClause, String>,
}

impl Proposals {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let TraceEvent::RangeMergeProposed {
            server,
            range,
            right,
            begun,
            end,
            index,
            term,
            own_term_applied,
        } = &record.event
        else {
            return;
        };
        self.seen += 1;
        let what = || {
            let entry = match end {
                MergeEnd::Merge => "Merge",
                MergeEnd::Abort => "MergeAbort",
            };
            format!(
                "server {server}, the leader of range {range} in term {term}, proposed {entry} of \
                 its attempt {begun} at range {right}, at index {index}"
            )
        };
        if !own_term_applied {
            self.fail(
                ProposalClause::OwnTermFirst,
                format!(
                    "{}, before it had applied an entry of that term (SHARD.md §6)",
                    what()
                ),
            );
        }
        let attempt = (*range, *begun, *term);
        match end {
            MergeEnd::Merge => {
                self.merges.insert(attempt);
            }
            MergeEnd::Abort if self.merges.contains(&attempt) => self.fail(
                ProposalClause::NoAbortAfterMerge,
                format!(
                    "{}, after a Merge of the same attempt in that term (SHARD.md §6)",
                    what()
                ),
            ),
            MergeEnd::Abort => {}
        }
    }

    fn fail(&mut self, clause: ProposalClause, what: String) {
        self.first.get_or_insert_with(|| what.clone());
        self.broken.entry(clause).or_insert(what);
    }

    /// How many proposals were judged. A run in which a coordinator ends an attempt and that shows
    /// none has judged nothing.
    #[must_use]
    pub const fn seen(&self) -> usize {
        self.seen
    }

    /// Whether every proposal kept both rules.
    ///
    /// # Errors
    ///
    /// The violation that the records show first, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.first.clone().map_or(Ok(()), Err)
    }

    /// The first violation of one rule, whatever the other found before it.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict_of(&self, clause: ProposalClause) -> Result<(), String> {
        self.broken.get(&clause).cloned().map_or(Ok(()), Err)
    }
}

/// The fold over `records` from the first: what a fold that was fed them in pieces must equal
/// (D-046).
#[must_use]
pub fn proposals(records: &[TraceRecord]) -> Proposals {
    let mut proposals = Proposals::default();
    for record in records {
        proposals.push(record);
    }
    proposals
}

#[cfg(test)]
mod tests {
    use ProposalClause::{NoAbortAfterMerge, OwnTermFirst};
    use ananke_env::Instant;

    use super::*;

    /// Two ranges that merge, and the attempt and the term of most lists.
    const L: u64 = 4;
    const OTHER: u64 = 8;
    const BEGUN: u64 = 9;
    const TERM: u64 = 3;

    /// One proposal: the attempt it ends, how, and in which term.
    #[derive(Clone, Copy)]
    struct Step {
        range: u64,
        begun: u64,
        end: MergeEnd,
        term: u64,
        applied: bool,
    }

    const MERGE: Step = Step {
        range: L,
        begun: BEGUN,
        end: MergeEnd::Merge,
        term: TERM,
        applied: true,
    };
    const ABORT: Step = Step {
        end: MergeEnd::Abort,
        ..MERGE
    };

    fn fold(steps: &[Step]) -> Proposals {
        let record = |(index, step): (u64, &Step)| TraceRecord {
            at: Instant::from_nanos(index),
            decided: Instant::from_nanos(index),
            node: None,
            event: TraceEvent::RangeMergeProposed {
                server: 1,
                range: step.range,
                right: step.range + 1,
                begun: step.begun,
                end: step.end,
                index,
                term: step.term,
                own_term_applied: step.applied,
            },
        };
        let records: Vec<_> = (20..).zip(steps).map(record).collect();
        proposals(&records)
    }

    fn broken(steps: &[Step]) -> Vec<ProposalClause> {
        let fold = fold(steps);
        assert_eq!(fold.seen(), steps.len(), "every proposal is judged");
        let clauses = [OwnTermFirst, NoAbortAfterMerge];
        let broken: Vec<_> = clauses
            .into_iter()
            .filter(|clause| fold.verdict_of(*clause).is_err())
            .collect();
        assert_eq!(fold.verdict().is_err(), !broken.is_empty());
        broken
    }

    /// Neither end of an attempt is proposed before the leader has applied an entry of its term.
    #[test]
    fn an_end_needs_an_applied_entry_of_its_own_term() {
        assert_eq!(broken(&[MERGE]), []);
        assert_eq!(broken(&[ABORT]), []);
        for end in [MERGE, ABORT] {
            let early = Step {
                applied: false,
                ..end
            };
            assert_eq!(broken(&[early]), [OwnTermFirst]);
        }
    }

    /// An abort behind a merge is one coordinator's change of mind only where the attempt, the range
    /// and the term are the same.
    #[test]
    fn no_abort_follows_a_merge_of_its_attempt_in_one_term() {
        assert_eq!(broken(&[MERGE, ABORT]), [NoAbortAfterMerge]);
        let others = [
            Step {
                term: TERM + 1,
                ..ABORT
            },
            Step {
                begun: BEGUN + 1,
                ..ABORT
            },
            Step {
                range: OTHER,
                ..ABORT
            },
        ];
        assert_eq!(broken(&[MERGE, others[0], others[1], others[2]]), []);
        for other in others {
            assert_eq!(
                broken(&[MERGE, other, ABORT]),
                [NoAbortAfterMerge],
                "a proposal in between takes nothing back"
            );
        }
        assert_eq!(broken(&[ABORT, ABORT]), []);
        assert_eq!(broken(&[ABORT, MERGE]), [], "that merge applies as nothing");
    }

    /// Each rule keeps its own first violation, and the verdict is the one that the records show
    /// first.
    #[test]
    fn each_rule_keeps_its_own_first_violation() {
        let early = Step {
            applied: false,
            ..ABORT
        };
        let both = fold(&[MERGE, ABORT, early]);
        let (own, after) = (
            both.verdict_of(OwnTermFirst),
            both.verdict_of(NoAbortAfterMerge),
        );
        assert!(own.is_err_and(|said| said.contains("at index 22, before")));
        assert!(
            after
                .clone()
                .is_err_and(|said| said.contains("at index 21, after"))
        );
        assert_eq!(both.verdict(), after);
        let early = fold(&[early, MERGE, ABORT]);
        assert_eq!(early.verdict(), early.verdict_of(OwnTermFirst));
        assert!(early.verdict_of(NoAbortAfterMerge).is_err());
    }
}

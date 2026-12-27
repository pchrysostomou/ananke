//! What a leader asks of a server that joins a range which has taken another one in (SHARD.md §7,
//! step 2).
//!
//! Such a server counts as caught up only once it has applied the last merge that the leader has
//! applied. A core cannot see that, for its round counts the log that a server has. So the core
//! waits with the joint entry for the host's word ([`Raft::joins_past`]), and the host asks the
//! server's own replica. Each replica speaks for itself there, whoever leads. The coordinator asks
//! R's replicas by the same request whether they have come to the freeze
//! ([`Command::ProbeReplica`]). The answer is the replica's descriptor. It names the last merge of
//! the range by the generation that the merge gave it ([`RangeDescriptor::since`]), which is the
//! same on every replica that has applied that merge, or that began from a snapshot past it.
//!
//! The questions go out from the `merge` task. A range that never merged asks nothing, and a node
//! that has nothing to ask has no such task.
// D-NNN

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::Instant;
use ananke_raft::client::Reply;
use ananke_raft::types::{Index, Term};
use ananke_raft::{Command, Outcome, Raft, ServerId};

use super::super::lock;
use super::coordinate::Merges;
use super::rules_under;
use crate::client::RangedResponse;
use crate::descriptor::RangeDescriptor;
use crate::merge::may_join;
use crate::range::RangeId;
use crate::range_variant::RangeVariants;

/// The servers that join ranges which this node leads, by the range and the server, each with the
/// question to it.
#[derive(Debug, Default)]
pub(super) struct Joins(BTreeMap<(RangeId, ServerId), Join>);

/// The question to one server.
#[derive(Debug)]
struct Join {
    /// The change that adds it ([`Raft::change_id`]).
    change: (Term, Index),
    /// The number of the request that nobody has answered yet. It goes out again under the same one,
    /// so an answer that is slower than the interval is still heard.
    number: Option<u64>,
    /// When it goes out next. `None` is at once.
    due: Option<Instant>,
    /// The last merge that the server says it has applied, until the core has been told.
    said: Option<u64>,
}

impl Join {
    fn of(change: (Term, Index)) -> Self {
        Self {
            change,
            number: None,
            due: None,
            said: None,
        }
    }
}

impl Joins {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The earliest time at which a question goes out again.
    pub(super) fn due(&self) -> Option<Instant> {
        self.0.values().filter_map(|join| join.due).min()
    }

    /// Drops every question whose change is over. `under_way` says which one a range's core has.
    pub(super) fn keep(&mut self, under_way: impl Fn(RangeId) -> Option<(Term, Index)>) {
        self.0
            .retain(|(range, _), join| under_way(*range) == Some(join.change));
    }

    /// Everything that goes out at `now`: to each server its question, again after `resend` while
    /// no answer has been enough.
    pub(super) fn sends(
        &mut self,
        seq: &mut u64,
        now: Instant,
        resend: Duration,
    ) -> Vec<(ServerId, RangeId, u64, Command)> {
        let mut sends = Vec::new();
        for ((range, server), join) in &mut self.0 {
            if join.due.is_some_and(|due| now < due) {
                continue;
            }
            join.due = Some(now + resend);
            let number = *join.number.get_or_insert_with(|| {
                *seq = seq.wrapping_add(1);
                *seq
            });
            sends.push((*server, *range, number, Command::ProbeReplica));
        }
        sends
    }

    /// Takes an answer, if it is to one of these questions and from the server that was asked. A
    /// server with no replica of the range has applied no merge of it.
    pub(super) fn heard(
        &mut self,
        answer: &RangedResponse,
        sent_by: impl Fn(ServerId) -> bool,
    ) -> bool {
        let number = Some(answer.response.seq);
        let mut asked = self.0.iter_mut();
        let Some(((range, server), join)) = asked.find(|(_, join)| join.number == number) else {
            return false;
        };
        if answer.range != *range || !sent_by(*server) {
            return true;
        }
        if let Reply::Outcome(Outcome::Value(value)) = &answer.response.reply {
            join.number = None;
            let held = value.clone().map(RangeDescriptor::decode);
            join.said = Some(held.and_then(Result::ok).map_or(0, |held| held.since));
        }
        true
    }
}

/// What the `raft` task looks up before each step of a core whose range has merged.
#[derive(Clone)]
pub(crate) struct JoinLookup {
    merges: Arc<Merges>,
    descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    variants: RangeVariants,
}

impl JoinLookup {
    pub(in crate::server) fn new(
        merges: Arc<Merges>,
        descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
        variants: RangeVariants,
    ) -> Self {
        Self {
            merges,
            descriptors,
            variants,
        }
    }

    /// Tells `core`, which leads `range` and has a change of its voters under way, which merge the
    /// servers that join must have applied, and what each of them has said. It has the others asked.
    ///
    /// The merge is looked up before each step and not as the change is accepted: one whose entries
    /// were in the log by then can apply while the servers catch up. `may_join` is the rule.
    pub(crate) fn tell(&self, range: RangeId, core: &mut Raft) {
        let Some(change) = core.change_id() else {
            return;
        };
        let rules = rules_under(self.variants);
        let last = lock(&self.descriptors)
            .get(&range)
            .map_or(0, |own| own.since);
        let merged = (last > 0).then_some(last);
        // One that has applied nothing may join: the range never merged, or the rule is left out.
        if may_join(0, merged, rules) {
            return;
        }
        core.joins_past(last);
        let wanted: Vec<ServerId> = core.merges_wanted().collect();
        if wanted.is_empty() {
            return;
        }
        let mut state = self.merges.state();
        let joins = &mut state.joins.0;
        let mut asks = false;
        for server in wanted {
            let join = joins
                .entry((range, server))
                .or_insert_with(|| Join::of(change));
            if join.change != change {
                *join = Join::of(change);
            }
            match join.said.take() {
                Some(said) if may_join(said, merged, rules) => {
                    core.tell_merged(change, server, said);
                    joins.remove(&(range, server));
                }
                _ => asks |= join.due.is_none(),
            }
        }
        drop(state);
        if asks {
            self.merges.wake_for_a_join();
        }
    }
}

#[cfg(test)]
mod tests;

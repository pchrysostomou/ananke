//! What waits here for the core of the range on the right (SHARD.md §6, step 3).
//!
//! The entry `Merge` in L's log applies on a node while the node's core of R stands still. The
//! `apply` task cannot wait for that. It runs one job at a time for every range and holds L then,
//! and the installs of L and of R can stand in its way: L's install waits for L's hold and R's
//! install waits behind it, with R's core held since it was asked for.
//!
//! So the `raft` task gets R's core **before** it hands the entry over. The entry and every later
//! job of L are *parked* here, in their order. What stands before the entry goes to the `apply`
//! task at once, and a marker behind it ([`ApplyWork::AsksForRight`]). When the task comes to the
//! marker, all of that has applied, and only then R's core is asked for: a split of L that stands
//! before the entry has made R by now, and the core stands still for the entry alone.
//!
//! The question goes to R's core in its own queue of inputs ([`Local::MergeAsks`]), as a
//! collection asks for it. There it waits behind a persist, an install and a removal of R, and
//! nothing else waits for it. When it is stepped, the core is held and L's jobs go to the `apply`
//! task, the `Merge` first.
//!
//! The marker asks whatever has become of L since. So the parking ends in every case, whether the
//! marker is still in the queue then or the question is out:
//!
//! - this node holds no R, or R's core has gone by the time the question comes to it. The question
//!   is then an input for a range that is not held, and the jobs go on without a core;
//! - L's core goes. The jobs go with it, and the question finds nothing parked;
//! - an install of L reaches the `Merge` or an entry past it. The jobs up to the snapshot's index
//!   are dropped, since the snapshot has them, and the others go on.
//!
//! An install of L that ends below the `Merge` changes nothing here: every entry before the
//! `Merge` was handed over already. The new core names them all once more, and the `apply` task
//! passes over what it has applied, as it does for any job that an install overtook.
//!
//! Where the node cannot take R in, L stands still at the `Merge`. What waited behind it is handed
//! over all the same, and the `apply` task drops it (`ServerApplier::stands_at_a_merge`), up to the
//! marker that an install past the `Merge` puts behind it ([`ApplyWork::PastTheMerge`]). The core
//! that the install builds names every entry of it again, those parked here too. A take or a record
//! that waits here goes with the core that asked for it.
// D-260: a merge gets the core of R from the `raft` task.

use std::collections::VecDeque;

use ananke_raft::Index;
use ananke_raft::types::{Entry, Payload};

use super::*;

/// The jobs of a range L that wait for the core of the range R on its right.
#[derive(Debug)]
pub(super) struct Parked {
    right: RangeId,
    /// The `Merge`, the first of what waits.
    entry: Entry,
    /// What the `raft` task handed over since, in its order.
    behind: VecDeque<ApplyJob>,
}

/// The range that `entry` takes in, where it is a `Merge` that can be read. Any other entry costs
/// one look at the first byte of its command, and only a `Merge` is decoded here.
fn takes_in(entry: &Entry) -> Option<RangeId> {
    let Payload::Command(bytes) = &entry.payload else {
        return None;
    };
    if !Command::encodes_merge(bytes) {
        return None;
    }
    let Ok(Command::Merge { right, .. }) = Command::decode(bytes.clone()) else {
        return None;
    };
    RangeDescriptor::decode(right).ok().map(|right| right.range)
}

impl<E: Environment> ServerHost<E> {
    /// Hands `job` to the `apply` task, or parks it where a `Merge` of its range waits already or
    /// is among its entries. What stands before the `Merge` goes at once, and behind it the marker
    /// at which the `apply` task asks for R's core.
    pub(super) fn hand_over(&self, mut job: ApplyJob) {
        let left = job.range;
        let mut parked = lock(&self.parked);
        if let Some(waits) = parked.get_mut(&left) {
            waits.behind.push_back(job);
            return;
        }
        let found = match &job.work {
            ApplyWork::Entries(entries) => entries
                .iter()
                .enumerate()
                .find_map(|(place, entry)| Some((place, takes_in(entry)?))),
            _ => None,
        };
        let ApplyWork::Entries(entries) = &mut job.work else {
            self.jobs.push(job);
            return;
        };
        let Some((place, right)) = found else {
            self.jobs.push(job);
            return;
        };
        let after = entries.split_off(place + 1);
        let entry = entries.pop();
        if !entries.is_empty() {
            self.jobs.push(job);
        }
        let Some(entry) = entry else {
            return;
        };
        let at = entry.index;
        let behind = (!after.is_empty()).then_some(ApplyJob {
            range: left,
            work: ApplyWork::Entries(after),
        });
        parked.insert(
            left,
            Parked {
                right,
                entry,
                behind: behind.into_iter().collect(),
            },
        );
        drop(parked);
        self.jobs.push(ApplyJob {
            range: left,
            work: ApplyWork::AsksForRight { right, at },
        });
    }

    /// The question for R's core has come to R's core: whether the `Merge` at `at` in the log of
    /// `left` still waits for it. If so the core is held from here on, which the trace says as it
    /// does for a collection, and L's jobs go to the `apply` task.
    pub(super) fn hold_to_merge(&self, right: RangeId, left: RangeId, at: Index) -> CoreWork {
        if !self.waits(left, at) {
            return CoreWork::Step;
        }
        self.env.trace(TraceEvent::RangeCollectionHeld {
            server: self.id.0,
            range: right.get(),
        });
        self.unpark(left, true);
        CoreWork::Hold(HeldFor::Merge)
    }

    /// The question for R's core has come to a node that has none.
    pub(super) fn merge_without_core(&self, left: RangeId, at: Index) {
        if self.waits(left, at) {
            self.unpark(left, false);
        }
    }

    pub(super) fn waits(&self, left: RangeId, at: Index) -> bool {
        let parked = lock(&self.parked);
        parked
            .get(&left)
            .is_some_and(|waits| waits.entry.index == at)
    }

    /// Hands over what waits for the core of R, the `Merge` first. A later `Merge` among the rest
    /// parks what is behind it anew.
    fn unpark(&self, left: RangeId, held: bool) {
        let Some(waits) = lock(&self.parked).remove(&left) else {
            return;
        };
        self.jobs.push(ApplyJob {
            range: left,
            work: ApplyWork::Merge {
                entry: waits.entry,
                right: waits.right,
                held,
            },
        });
        for job in waits.behind {
            self.hand_over(job);
        }
    }

    /// The core of `left` goes, and so does what waits here for it.
    pub(super) fn drop_parked(&self, left: RangeId) {
        lock(&self.parked).remove(&left);
    }

    /// An install of `left` has switched to a snapshot at `index`. Where that has the `Merge`, it
    /// waits no longer, and what lies past the snapshot goes on.
    ///
    /// Where the replica stood still, it does so until the `apply` task comes to the marker. That
    /// task has dropped a part of what the core before the install had named, so the rest would only
    /// say that an entry is missing. It is in the queue or parked here, and the new core names every
    /// entry of it once more. A question for R's core that is out already finds nothing parked, or the
    /// same entry, parked again.
    ///
    /// So a stall ends in this order. The new core is built. No word tells it that the stall is
    /// over: the word that it began ([`Local::Stalled`]) was for the core before, and one that
    /// waited beside the install names an entry that the new core is past, so it does nothing
    /// there. Then the marker goes into the queue. Only then the new core takes its place and names
    /// entries, all of them behind the marker. What the install had to ask of R, where it ends an
    /// old replica of R ([`ApplyWork::HeldForInstall`]), is no entry, so it is never dropped, and
    /// the switch has waited for it.
    // D-267, D-276
    pub(super) fn installed_past(&self, left: RangeId, index: Index) {
        let store = lock(&self.stores).get(&left).cloned();
        if store.is_some_and(|store| merge::is_past_where_it_stood(&self.last_begun, left, &store))
        {
            self.drop_parked(left);
            self.jobs.push(ApplyJob {
                range: left,
                work: ApplyWork::PastTheMerge,
            });
            return;
        }
        let mut parked = lock(&self.parked);
        if parked
            .get(&left)
            .is_none_or(|waits| waits.entry.index > index)
        {
            return;
        }
        let waits = parked.remove(&left);
        drop(parked);
        for mut job in waits.into_iter().flat_map(|waits| waits.behind) {
            if let ApplyWork::Entries(entries) = &mut job.work {
                entries.retain(|entry| entry.index > index);
                if entries.is_empty() {
                    continue;
                }
            }
            self.hand_over(job);
        }
    }
}

/// What the job of a `Merge` owes R's core, which the `raft` task held for it: the word that ends
/// the hold. It is said when this is dropped, so every way out of the job says it, also where the
/// replica of L has gone or an install of L went past the entry.
///
/// Two ends leave R on the node: the entry took nothing in, or it failed. One that takes R in
/// consumes this without a word ([`Self::taken_in`]) and pushes [`install::SnapJob::TakenIn`], whose
/// job says the word after `Task::forget`. Said when this is dropped, the word would let R's core go
/// with its streams and files still there.
pub(crate) struct Owed {
    local: Queue<Local>,
    right: RangeId,
    result: io::Result<bool>,
    said: bool,
}

impl Owed {
    /// What is owed for `right`, whose core was held for this job.
    pub(crate) fn new(local: &Queue<Local>, right: RangeId) -> Self {
        Self {
            local: local.clone(),
            right,
            result: Ok(false),
            said: false,
        }
    }

    /// The range whose core is held.
    pub(crate) fn right(&self) -> RangeId {
        self.right
    }

    /// The merge took R in. No word is said here: it is the `snapshot` task's, after
    /// `Task::forget`, which the caller asks for with the range that this returns.
    pub(crate) fn taken_in(mut self) -> RangeId {
        self.said = true;
        self.right
    }

    /// The job failed with `error`. The word says so, and the `raft` task ends with it, as it does
    /// after a collection that failed.
    pub(super) fn failed(mut self, error: io::Error) {
        self.result = Err(error);
    }
}

impl Drop for Owed {
    fn drop(&mut self) {
        if self.said {
            return;
        }
        self.local.push(Local::MergeFinished {
            range: self.right,
            result: std::mem::replace(&mut self.result, Ok(false)),
        });
    }
}

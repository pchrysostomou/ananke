//! Which job the node's `apply` task does next (SHARD.md §4, Q14).
//!
//! The task does one job at a time for every range of the node, in the order in which the jobs
//! came. A take of a snapshot is a long one: it writes a checkpoint and reads the replica back, and
//! no range of the node applies anything meanwhile. That is the price of one task (D-036). But a
//! node that leads many ranges while replicas move is asked for a snapshot of each at about the
//! same time, and takes in a row held every range for the sum of them.
//!
//! So **after a take every other job that waits then comes before the next take**, whatever its
//! range. The others keep their order among each other, and so do the takes. What comes while those
//! jobs are done waits behind the take that stands before it, so no take waits for ever. And no job
//! but a take, or one that stays behind the takes of its own range, waits for more than one take: for
//! the rest of the one that is on, or for the whole of the next.
//!
//! A job may so be done before a take of its own range that was asked for sooner. The take is of
//! the applied index at the time when it runs, which is what the core asks for (RAFT.md §1), and it
//! is of a newer one then. Two kinds may not be done before it. A job that stays behind the takes of
//! its own range is passed by what stands behind it. So only a job whose core is held from the moment
//! it is queued may stay behind them. For each kind of job:
//!
//! - **`Entries`** may pass: the snapshot has them.
//! - **`AsksForRight`** may. It says that every entry of its range before it has applied. Those
//!   passed the take as well, before it, and a take applies nothing.
//! - **`Merge`** may, as an entry of the left range. It may pass a take of the range on the right
//!   too. Where the merge takes that range in, its store leaves the host's table and its core goes,
//!   so the take finds nothing to do and nobody waits for it. Where it does not, the range is let go
//!   and its take is done as any other.
//! - **`Record`** may. It writes the range's snapshot record at the applied index, as the take does,
//!   and the take is then the later of the two: the record that stays names a checkpoint.
//! - **`PastTheMerge`** may, and has to. It ends the time in which the entries of a replica that
//!   stands still at a merge are dropped, and the entries behind it are named once only, by the core
//!   that the install built (D-267). They pass the take, so the marker passes it before them: from
//!   behind the take it would come after them, and they would be dropped. The take itself reads the
//!   replica as the install left it, before the marker as after it.
//! - **`Collect`** may not, for the takes of its own range. The `snapshot` task begins the deletion
//!   as soon as it has the order. The take and the deletion exclude each other (D-220), so either
//!   the deletion would be given up and asked for again, or this task would wait in the take until
//!   the whole deletion is over, and every range with it. So it stays behind those takes. It waits
//!   for no other, and what stands behind it passes: its core is held, so no job there needs it.
//! - **`HeldForInstall`** may not either, for the same reason. It tells an install that the range
//!   whose replica it ends is through (D-272). The install then takes the hold of that range until
//!   its switch is over, and a take of the range would wait for it with this whole task. The core of
//!   that range is held too. The entries that it named stand before this job and come before it.
// D-278: a node does what waits between two takes.

use std::collections::VecDeque;

use super::{ApplyJob, ApplyWork};

/// Which takes a job may be done before, of those that came before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Passes {
    /// All of them.
    Every,
    /// Those of other ranges.
    OfOtherRanges,
    /// None: it is a take, and takes keep their order.
    Nothing,
}

/// What a job may pass. Exhaustive on purpose: a new kind of job does not compile until it is said
/// here whether it may be done before a take of its own range that was asked for sooner.
const fn passes(work: &ApplyWork) -> Passes {
    match work {
        ApplyWork::Entries(_)
        | ApplyWork::Merge { .. }
        | ApplyWork::AsksForRight { .. }
        | ApplyWork::PastTheMerge
        | ApplyWork::Record => Passes::Every,
        ApplyWork::Collect(_) | ApplyWork::HeldForInstall { .. } => Passes::OfOtherRanges,
        ApplyWork::Take => Passes::Nothing,
    }
}

/// Whose turn it is among the jobs that wait.
#[derive(Debug)]
pub(super) struct Turns {
    /// How many of the jobs that wait now, the oldest, waited when the last take ended.
    waited: usize,
    /// The jobs in the order in which they came, the takes too, as before this rule.
    in_a_row: bool,
}

impl Turns {
    /// The turns of a task that has done no job yet. With `in_a_row` a node takes its snapshots one
    /// straight after the other (`RangeVariant::TakesInARow`).
    pub(super) const fn new(in_a_row: bool) -> Self {
        Self {
            waited: 0,
            in_a_row,
        }
    }

    /// The place of the next job in `jobs`, the oldest first: the oldest that waited when the last
    /// take ended and may be done before the takes that stand before it, or else the oldest of all.
    pub(super) fn next(&self, jobs: &VecDeque<ApplyJob>) -> usize {
        if self.in_a_row {
            return 0;
        }
        let goes = |at: usize, job: &ApplyJob| match passes(&job.work) {
            Passes::Every => true,
            Passes::OfOtherRanges => !jobs
                .iter()
                .take(at)
                .any(|before| before.range == job.range && matches!(before.work, ApplyWork::Take)),
            Passes::Nothing => false,
        };
        jobs.iter()
            .take(self.waited)
            .enumerate()
            .find_map(|(at, job)| goes(at, job).then_some(at))
            .unwrap_or(0)
    }

    /// The job at place `at` has left the queue.
    pub(super) const fn left(&mut self, at: usize) {
        if at < self.waited {
            self.waited -= 1;
        }
    }

    /// A take has ended, and `waiting` jobs wait.
    pub(super) const fn take_ended(&mut self, waiting: usize) {
        self.waited = waiting;
    }
}

#[cfg(test)]
mod tests;

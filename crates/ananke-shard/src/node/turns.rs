//! Which job the node's `apply` task does next (SHARD.md §4, Q14).
//!
//! The task does one job at a time for every range of the node, in the order in which the jobs
//! came. A take of a snapshot is a long one: it writes a checkpoint and reads the replica back, and
//! no range of the node applies anything meanwhile. That is the price of one task (D-036). But a
//! node that leads many ranges while replicas move is asked for a snapshot of each at about the
//! same time, and takes in a row held every range for the sum of them.
//!
//! So **after a take each range has up to four of its jobs that wait then done before the next
//! take** ([`OF_A_RANGE`]). The jobs of a range keep their order among each other, and so do the
//! takes. What comes while those jobs are done waits behind the take that stands before it, so no
//! take waits for ever. And the first four of a range wait for no more than one take: for the rest
//! of the one that is on, or for the whole of the next. That does not hold for a take, nor for a
//! job that stays behind the takes of its own range, nor for a merge that stays behind the jobs of
//! the range that it takes in, with what stands behind it in its own.
//!
//! Where a range has more of them, the others keep their old places: they are done before the takes
//! that were asked for later than they. Without that limit one busy range holds up the takes of all
//! the others, and with them the ranges that wait for a second copy.
//!
//! A job may so be done before a take of its own range that was asked for sooner. The take is of
//! the applied index at the time when it runs, which is what the core asks for (RAFT.md §1), and it
//! is of a newer one then. Two kinds may not be done before it. A job that stays behind the takes
//! of its own range is passed by what stands behind it. So only a job whose core is held from the
//! moment it is queued may stay behind them.
//!
//! It may be done before jobs of other ranges too that came sooner and stay. One kind may not, a
//! merge before those of the range that it takes in. For each kind of job:
//!
//! - **`Entries`** may pass: the snapshot has them.
//! - **`AsksForRight`** may. It says that every entry of its range before it has applied. Those
//!   passed the take as well, before it, and a take applies nothing. It may pass the question that
//!   the range on the right asks for a merge of its own. That merge is parked then and in no queue,
//!   so ours cannot see it, finds the right range without its freeze and leaves the left one waiting
//!   for a snapshot. Only a node that the coordinator's wait leaves out comes there (SHARD.md §6).
//! - **`Merge`** may, as an entry of the left range. It may pass a take of the range on the right
//!   too. Where the merge takes that range in, its store leaves the host's table and its core goes,
//!   so the take finds nothing to do and nobody waits for it. Where it does not, the range is let go
//!   and its take is done as any other. But it passes no other job of that range. One of those can be
//!   the entry by which the range stands still, and a merge that finds it without that entry takes
//!   nothing in and leaves the left range standing there (SHARD.md §6, step 3). So it stays behind
//!   them, and what stands behind it in its own range stays with it.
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

use std::collections::{BTreeMap, VecDeque};

use super::{ApplyJob, ApplyWork};
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};

/// How many jobs of one range go before the next take, at most, of those that came after it. With one
/// a client waits for a second take, for a range that gets a voter has more to apply than its
/// client's write. With four none does, and a node with a slow disk brings its ranges back about as
/// soon as if its takes came in a row.
const OF_A_RANGE: usize = 4;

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
    /// How many of those that waited then each range has had done.
    had: BTreeMap<RangeId, usize>,
    /// The place from which on to look for one that goes before the next take. What stands before it
    /// stays where it is, and does so until a take has ended.
    from: usize,
    /// The jobs in the order in which they came, the takes too, as before this rule
    /// ([`RangeVariant::TakesInARow`]).
    in_a_row: bool,
    /// How many jobs of one range go before the next take: [`OF_A_RANGE`], or all that wait
    /// ([`RangeVariant::WholeLineBeforeATake`]).
    of_a_range: usize,
}

impl Turns {
    /// The turns of a task that has done no job yet.
    pub(super) const fn new(variants: RangeVariants) -> Self {
        let whole_line = variants.contains(RangeVariant::WholeLineBeforeATake);
        Self {
            waited: 0,
            had: BTreeMap::new(),
            from: 0,
            in_a_row: variants.contains(RangeVariant::TakesInARow),
            of_a_range: if whole_line { usize::MAX } else { OF_A_RANGE },
        }
    }

    /// The place of the next job in `jobs`, the oldest first: the oldest that waited when the last
    /// take ended, may be done before the takes that stand before it and is one of the first
    /// [`OF_A_RANGE`] of its range, or else the oldest of all.
    pub(super) fn next(&mut self, jobs: &VecDeque<ApplyJob>) -> usize {
        if self.in_a_row {
            return 0;
        }
        while self.from < self.waited {
            if self.goes(self.from, jobs) {
                return self.from;
            }
            self.from += 1;
        }
        0
    }

    /// Whether the job at place `at` of `jobs`, one that waited when the last take ended, is done
    /// before the next.
    fn goes(&mut self, at: usize, jobs: &VecDeque<ApplyJob>) -> bool {
        let Some(job) = jobs.get(at) else {
            return false;
        };
        let had = self.had.entry(job.range).or_default();
        if *had >= self.of_a_range {
            return false;
        }
        let before = |range: RangeId, a_take: bool| {
            jobs.iter()
                .take(at)
                .any(|job| job.range == range && matches!(job.work, ApplyWork::Take) == a_take)
        };
        if let ApplyWork::Merge { right, .. } = &job.work
            && before(*right, false)
        {
            *had = self.of_a_range;
            return false;
        }
        match passes(&job.work) {
            Passes::Every => true,
            Passes::OfOtherRanges => !before(job.range, true),
            Passes::Nothing => false,
        }
    }

    /// The job at place `at`, one of `range`, has left the queue.
    pub(super) fn left(&mut self, at: usize, range: RangeId) {
        if at < self.waited {
            self.waited -= 1;
            let had = self.had.entry(range).or_default();
            *had = had.saturating_add(1);
        }
    }

    /// A take has ended, and `waiting` jobs wait.
    pub(super) fn take_ended(&mut self, waiting: usize) {
        self.waited = waiting;
        self.had.clear();
        self.from = 0;
    }
}

#[cfg(test)]
mod tests;

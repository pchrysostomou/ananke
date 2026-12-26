//! A node takes in two snapshots at once, and two streams that nobody goes on with have both of
//! its receive slots. Does it get a third range back (RAFT.md §1; #395; D-238)?
//!
//! Node 3 loses its store and is to get three ranges back by snapshots. Node 1 leads one of them
//! and node 2 the others. One stream of each leader gets a slot, and node 3 is cut off right behind
//! its first answer to it. The cut lasts longer than a leader goes on with a stream that nobody
//! answers, so both are given up. Meanwhile both ranges change their voters and leave node 3
//! ([`Fate::Leave`]). No leader streams them to it any more, and the third range's leader finds
//! every slot taken.
//!
//! Node 3 has no replica of the two, only placeholders, so no collector takes them away. The node
//! before D-238 (`StuckSlotIsKept`) keeps the third range out until its process starts anew.
//!
//! No message is lost at random, as in [`super::placeholder`].
// D-238

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;

use super::placeholder::{Run, sound};
use super::{FIRST_RANGE, NODES, RANGES};
use crate::raft::{messages_of, server_addr};

/// The node whose slots are taken.
const FED: u64 = 3;
/// How many snapshots it takes in at once.
const CAP: usize = 2;
/// The ranges that it is to get back.
const USERS: [u64; 3] = [FIRST_RANGE, FIRST_RANGE + 1, FIRST_RANGE + 2];
/// Every node has one user range more. Node 2 leads it, and it comes back beside the others.
const FOURTH: u64 = FIRST_RANGE + RANGES - 1;
/// The cut goes on for so long once the two ranges have left. A leader gives a stream up after a
/// quarter of a second in which nobody answers, and a slot may stand still for half a second.
const LONGER: Duration = Duration::from_secs(2);
/// For so long after the cut a run waits for its ranges.
const WATCHED: Duration = Duration::from_secs(10);
/// On the correct node the third range is back so soon after the cut. The cut has lasted longer
/// than a slot may stand still, so its leader gets one the first time it asks. What takes time is
/// the way to that, one stream and the install: 130 to 329 ms on a thousand seeds. A slot may stand
/// still for half a second, so a node that counts from the end of the cut is too late.
pub const SOON: Duration = Duration::from_millis(500);

/// What becomes of the two ranges whose streams have the slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// They change their voters and leave the node while it is cut off.
    Leave,
    /// Nothing. Their leaders stream them again after the cut: the control.
    Stay,
}

/// One run.
#[derive(Clone, Debug)]
pub struct Third {
    seed: u64,
    fate: Fate,
    /// The two ranges whose streams had the slots, and the third one.
    held: [u64; 2],
    third: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where the trace stood when the cut ended, and the time then.
    healed: (usize, Instant),
}

/// The ranges of which node 3 answers a chunk with `status` in `record`.
fn answers(record: &TraceRecord, status: SnapshotStatus) -> Vec<u64> {
    let TraceEvent::MessageSent { from, payload, .. } = &record.event else {
        return Vec::new();
    };
    if *from != server_addr(FED) {
        return Vec::new();
    }
    let said = |message: &Message| matches!(message, Message::InstallSnapshotResponse { status: said, .. } if *said == status);
    let of = messages_of(payload).into_iter();
    of.filter(|(_, message)| said(message))
        .map(|(range, _)| range)
        .collect()
}

/// Where node 3 installs a snapshot of `range` in `records`.
fn installs(records: &[TraceRecord], range: u64) -> Option<usize> {
    records.iter().position(|record| {
        matches!(record.event, TraceEvent::RaftSnapshot { server: FED, range: of, taken: false, .. } if of == range)
    })
}

/// The run of `seed`, node 3 under `node`.
///
/// # Errors
///
/// What of the shape did not come about, with the seed: both slots are taken by streams of two
/// ranges, and nothing is installed, as the cut ends.
pub fn third(seed: u64, node: NodeVariants, fate: Fate) -> Result<Third, String> {
    let mut run = Run::of(seed, NODES + 1, |config| {
        config.range_variants = RangeVariants::correct();
    })?;
    for (range, leader) in USERS.into_iter().zip([1, 2, 2]) {
        run.write(range, 8)?;
        run.lead(range, leader, [1, 2, 3])?;
    }
    // If node 1 led the fourth range, that one's stream would come beside the first range's and
    // hold the other slot as the cut falls.
    run.lead(FOURTH, 2, [1, 2, 3])?;
    run.crash(FED);
    let (one, two, fed) = (run.node(1), run.node(2), run.node(FED));
    run.sim().partition(&[fed], &[two]);
    let started = run.restart(FED, true, |config| {
        config.node = node;
        config.snapshot_cap = CAP;
    });
    // A stream has its slot once node 3 has taken its first chunk in. The cut falls right behind
    // that, for node 1's range and then for the first of node 2's.
    let slice = Duration::from_micros(50);
    run.until_by(slice, started, "node 1's stream got no slot", |record| {
        answers(record, SnapshotStatus::More).contains(&USERS[0])
    })?;
    run.sim().partition(&[fed], &[one]);
    run.sim().run_for(Duration::from_millis(60));
    run.sim().heal();
    run.sim().partition(&[fed], &[one]);
    let from = run.sim().trace_len();
    let mut second = None;
    run.until_by(slice, from, "node 2's streams got no slot", |record| {
        let taken = answers(record, SnapshotStatus::More);
        second = taken.into_iter().find(|range| USERS[1..].contains(range));
        second.is_some()
    })?;
    run.sim().partition(&[fed], &[two]);
    let held = [USERS[0], second.expect("it was seen")];
    let third = USERS.into_iter().find(|range| !held.contains(range));
    let third = third.expect("one of three is left");
    run.sim().run_for(Duration::from_millis(60));
    if fate == Fate::Leave {
        for range in held {
            run.change(range, [1, 2, NODES + 1])?;
        }
    }
    run.sim().run_for(LONGER);
    let before = run.sim().trace_from(started);
    if let Some(range) = USERS
        .into_iter()
        .find(|&range| installs(&before, range).is_some())
    {
        return run.not_built(format!("node 3 had range {range} before the cut ended"));
    }
    let healed = (run.sim().trace_len(), run.sim().now());
    run.sim().heal();
    let waits_for = match fate {
        Fate::Leave => vec![third],
        Fate::Stay => USERS.to_vec(),
    };
    loop {
        run.sim().run_for(Duration::from_millis(100));
        let after = run.sim().trace_from(healed.0);
        let back = |range: &u64| installs(&after, *range).is_some();
        if waits_for.iter().all(back) || run.sim().now() >= healed.1 + WATCHED {
            break;
        }
    }
    // What the checks ask of a range that has just come back needs a little longer.
    run.sim().run_for(Duration::from_secs(1));
    Ok(Third {
        seed,
        fate,
        held,
        third,
        records: run.sim().trace(),
        healed,
    })
}

impl Third {
    /// What the run did from the end of the cut on.
    fn after(&self) -> &[TraceRecord] {
        &self.records[self.healed.0..]
    }

    /// How long after the cut node 3 had `range`, if it got it.
    fn back(&self, range: u64) -> Option<Duration> {
        let at = installs(self.after(), range)?;
        Some(self.after()[at].at.duration_since(self.healed.1))
    }

    /// How many slots of the two went to another stream after the cut.
    fn passed(&self) -> usize {
        let of_the_two = |record: &&TraceRecord| match record.event {
            TraceEvent::RaftSnapshotSlotPassed {
                server: FED, range, ..
            } => self.held.contains(&range),
            _ => false,
        };
        self.after().iter().filter(of_the_two).count()
    }

    /// How often node 3 had the third range's leader wait for a slot after the cut.
    fn waits(&self) -> usize {
        let of = |record: &TraceRecord| answers(record, SnapshotStatus::Waiting);
        let of_the_third = |record: &&TraceRecord| of(record).contains(&self.third);
        self.after().iter().filter(of_the_third).count()
    }

    /// The verdict on the correct node. Where the two ranges have left, the third one is back within
    /// [`SOON`], by the slot of one of them. Where they stay, all three are back within twice that:
    /// one of them has to wait until another's stream is over. And the whole run is sound. How long
    /// after the cut the last of these ranges was back.
    ///
    /// # Errors
    ///
    /// What the run violates.
    pub fn check(&self) -> Result<Duration, String> {
        let (seed, held) = (self.seed, self.held);
        let (ranges, soon, taken_on) = match self.fate {
            Fate::Leave => (vec![self.third], SOON, held.len()),
            Fate::Stay => (USERS.to_vec(), SOON * 2, 0),
        };
        let mut last = Duration::ZERO;
        for range in ranges {
            match self.back(range) {
                Some(back) if back <= soon => last = last.max(back),
                back => {
                    return Err(format!(
                        "seed {seed}: range {range} is not back {soon:?} after the cut, but \
                         {back:?}; range {}'s leader was told {} times to wait",
                        self.third,
                        self.waits()
                    ));
                }
            }
        }
        if self.fate == Fate::Leave && self.passed() == 0 {
            let third = self.third;
            return Err(format!(
                "seed {seed}: range {third} came back without a slot of {held:?}"
            ));
        }
        sound(seed, &self.records, taken_on).map(|()| last)
    }

    /// The fault of the node before: the third range's leader asks for a slot for as long as the
    /// run lasts, and gets none. How often it was told to wait.
    ///
    /// # Errors
    ///
    /// A run in which the third range came back, or in which nobody asked for it.
    pub fn kept_out(&self) -> Result<usize, String> {
        match (self.back(self.third), self.passed(), self.waits()) {
            (None, 0, waits) if waits > 0 => Ok(waits),
            (back, passed, waits) => Err(format!(
                "seed {}: range {} is back after {back:?}, {passed} slots changed hands, and its \
                 leader was told {waits} times to wait",
                self.seed, self.third
            )),
        }
    }
}

//! **Split again behind the merge** (SHARD.md §5, §6, Q27). As in [`across`], a server that
//! holds the right range frozen is cut off before the merge applies there. Then the merged range is split at
//! the old boundary or below it, so a new range has all the keys of the right one. The server gets two
//! snapshots when it is back, one of each range, and only the new range's proves that the right one has ended.
//!
//! The two ranges have different leaders, and the server hears one of them first:
//!
//! - [`Hears::New`]: the new range's snapshot has to wait. The server's own left range is in the middle of the
//!   merge, and as far as its log goes it takes the frozen range in itself.
//! - [`Hears::Left`]: the left range is behind the merge when the new range's snapshot comes, and nothing
//!   there needs the right one any more.
//!
//! The left range's snapshot can also be from between the merge and the split. It has the right range's keys
//! then and ends that one itself, and the server makes the new range by the split in the log. In the end the
//! server gets the lead of both ranges and is asked for a key of each.
// D-NNN

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::coordinated::STUCK;
use super::{AGAIN, FAULTS, LEFT, Pair, RIGHT, Report, SLICE, across};
use crate::raft;
use crate::ranges::NODES;
use crate::split::watch;

/// Whose leader the server hears first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hears {
    /// The left range's.
    Left,
    /// The new range's.
    New,
}

/// Where the merged range is split: at the right range's first key, and below it.
pub(super) const AT: [&str; 2] = ["k2", "k1"];

/// What a run left.
pub struct Resplit {
    /// The run.
    pub run: Report,
    /// Whether the server held the right range frozen, and in no merged range, when it was back.
    pub held_frozen: bool,
    /// Why the right range left it, each time that it did.
    pub causes: Vec<RangeRemovedCause>,
    /// How often the server refused the new range's snapshot, for a replica in its way, before the right range
    /// left it.
    pub waited: usize,
    /// Whether the right range left it for the new one, and not for the left one.
    pub by_the_new: bool,
    /// From the end of the cut until the right range had left it.
    pub took: Duration,
    /// What clients that ask it first got of the two keys that were written behind the split. `None` where
    /// there was no answer.
    pub read: [Option<Option<Bytes>>; 2],
    /// Whether it answered each itself.
    pub answered: [bool; 2],
}

/// A run on nodes with `variants` until the cut is to end, the server that is cut off, and the new range.
pub(super) fn cut_off(seed: u64, variants: RangeVariants) -> (Pair, u64, u64) {
    let mut pair = Pair::of(seed, FAULTS, 1..=NODES, across::config(variants));
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    pair.asks_until_the_merge_is_proposed();
    let server = pair.one_is_down();
    let new = pair.splits_at(AT[usize::from(seed % 4 > 1)]);
    pair.goes_on_without(server);
    // Each of the two others leads one of the ranges.
    let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
    let other = (1..=NODES).find(|one| ![server, leader].contains(one));
    let other = other.expect("three servers");
    pair.leads(new, other);
    (pair, server, new)
}

/// One run on nodes with `variants`.
#[must_use]
pub fn resplit(seed: u64, hears: Hears, variants: RangeVariants) -> Resplit {
    let (mut pair, server, new) = cut_off(seed, variants);
    let node = pair.cluster.node(server).0;
    let own = |record: &TraceRecord| record.node == Some(node);
    let held_frozen = matches!(pair.holds_right(server), Some(RangeState::Subsumed { .. }));

    let from = pair.cluster.sim.trace_len();
    let back = pair.cluster.sim.now();
    if !pair.hears_first(server, new, hears) {
        pair.give_up(&format!(
            "nothing came of the snapshot that is to be first, {hears:?}"
        ));
    }
    let left = |record: &TraceRecord| match record.event {
        TraceEvent::RangeRemoved {
            range: RIGHT,
            cause,
            ..
        } if own(record) => Some(cause),
        _ => None,
    };
    pair.until(
        from,
        "the end of the right range on the server that was away",
        left,
    );
    pair.until(from, "the new range on the server that was away", |record| {
        matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == new && own(record))
            .then_some(())
    });
    for range in [LEFT, new] {
        pair.leads(range, server);
    }
    let (read, answered) = pair.both_are_read_at(server);
    let run = pair.end();
    let went = run.records.iter().position(|record| left(record).is_some());
    let went = went.expect("it was seen");
    let waited = run.records[from..went].iter().filter(|record| {
        matches!(record.event, TraceEvent::RaftSnapshotOverlapped { range, to, .. }
            if range == new && to == server)
    });
    // The install that ends it states its own range in the same step: one that the server had, or a new one.
    let by = run.records[went..]
        .iter()
        .find_map(|record| match record.event {
            TraceEvent::RangeDescriptor { range, .. } | TraceEvent::RangeCreated { range, .. }
                if own(record) && (range == new || range == LEFT) =>
            {
                Some(range)
            }
            _ => None,
        });
    Resplit {
        held_frozen: held_frozen && went >= from,
        causes: run.records.iter().filter_map(left).collect(),
        waited: waited.count(),
        by_the_new: by == Some(new),
        took: run.records[went].at - back,
        read,
        answered,
        run,
    }
}

impl Pair {
    /// The cut of `server` ends, but one of the two leaders does not reach it until the first word of the other
    /// one's snapshot, as `hears` says. Returns whether that word came. If not, that leader still does not
    /// reach the server.
    pub(super) fn hears_first(&mut self, server: u64, new: u64, hears: Hears) -> bool {
        let node = self.cluster.node(server).0;
        let from = self.cluster.sim.trace_len();
        let led = match hears {
            Hears::Left => new,
            Hears::New => LEFT,
        };
        let late = raft::leader_of_range(&self.cluster.sim, led);
        let late = self.cluster.node(late).0;
        let sim = &mut self.cluster.sim;
        sim.heal();
        sim.partition(&[node], &[late]);
        let word = watch(sim, from, STUCK, SLICE, |record| match &record.event {
            // The left range goes on on the server, in no merge any more.
            TraceEvent::RangeDescriptor {
                range: LEFT,
                state: RangeState::Live,
                ..
            } if hears == Hears::Left && record.node == Some(node) => Some(()),
            TraceEvent::RaftSnapshotOverlapped { range, to, .. }
                if hears == Hears::New && *range == new && *to == server =>
            {
                Some(())
            }
            _ => None,
        });
        if word.is_some() {
            sim.heal();
        }
        word.is_some()
    }

    /// The operator asks [`LEFT`]'s leader for a split at `key`, again until it has applied, which it does
    /// only once the merge has. Returns the new range.
    pub(super) fn splits_at(&mut self, key: &str) -> u64 {
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            let key = Bytes::copy_from_slice(key.as_bytes());
            self.send(LEFT, Command::Split { key, right: 0 });
            let new = watch(
                &mut self.cluster.sim,
                from,
                AGAIN,
                SLICE,
                |record| match record.event {
                    TraceEvent::RangeSplit {
                        range: LEFT, right, ..
                    } => Some(right),
                    _ => None,
                },
            );
            if let Some(new) = new {
                return new;
            }
        }
        self.give_up("the merged range was not split")
    }
}

//! **Moved out before the merge** (SHARD.md §6, §7, Q27). Four nodes, with the two ranges on the first three.
//! A server that leads neither range is cut off, and an operator gives its place in both to the fourth node.
//! The left range takes the right one in without it, both halves are written, and no log leads to the merge any
//! more. The server knows nothing of all this. Both of its replicas are live and name it as a voter. No leader
//! of the right range is left, and nobody will ever feed its replica of that one.
//!
//! When the cut ends the run goes one of two ways:
//!
//! - [`Ending::Outside`]: nobody wants the server back. The merged range's leader tells it that the left
//!   range has gone on without it, and that the right one has ended. Both replicas go, and what the node keeps
//!   of them is there at its next start. It answers no client all the while.
//! - [`Ending::Back`]: the operator gives the server its place in the merged range again. The snapshot that it
//!   gets ends its replica of the right range. Then it gets the lead and is asked for a key of each half.
// D-NNN

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::apart::AWAY;
use super::coordinated::STUCK;
use super::{AGAIN, FAULTS, LEFT, Pair, RIGHT, Report, SLICE, across};
use crate::raft;
use crate::ranges::{NODES, ROOT_RANGE, fixture};
use crate::split::watch;

/// How long a run looks for the end of the right range on a server that nobody wants back.
pub const WAITS: Duration = Duration::from_secs(26);

/// How the server comes back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// It stays outside of both ranges.
    Outside,
    /// The operator takes it into the merged range again as the cut ends.
    Back,
}

/// Why a range left the server, and the generation of the mark that the record names.
pub type Gone = (RangeRemovedCause, Option<u64>);
/// The ranges that a start states, and the marks that it reads back, each with its range and its generation.
pub type Restated = (Vec<u64>, Vec<(u64, u64)>);

/// What a run left.
pub struct Moved {
    /// The run.
    pub run: Report,
    /// The server that was moved out.
    pub server: u64,
    /// Whether its right range was live when it was back, and never frozen on it in the whole run.
    pub held_live: bool,
    /// How the left range left it and how the right one did, each time.
    pub gone: [Vec<Gone>; 2],
    /// From the end of the cut until the right range had left it.
    pub took: Duration,
    /// What clients that ask it first got of the two keys that were written behind the merge. `None` where
    /// there was no answer.
    pub read: [Option<Option<Bytes>>; 2],
    /// Whether it answered each itself.
    pub answered: [bool; 2],
    /// The reads of either range that it served from its cut on.
    pub served: usize,
    /// How the left range counted it as caught up, each time: the index that it had come to, and whether the
    /// right range had left it by then. Empty where nobody takes it in.
    pub caught_up: Vec<(u64, bool)>,
    /// The merge's index in the left range's log.
    pub merge: u64,
    /// What its next start states. Only [`Ending::Outside`] starts it again.
    pub restated: Option<Restated>,
}

/// A run until the cut is to end.
pub(super) struct Away {
    pub(super) pair: Pair,
    /// The server that was moved out.
    pub(super) server: u64,
    /// How long the trace was when it was cut off.
    cut: usize,
    /// The merge's index in the left range's log.
    merge: u64,
}

/// A run on nodes with `variants` until the cut is to end.
pub(super) fn away(seed: u64, variants: RangeVariants) -> Away {
    let mut pair = Pair::of(seed, FAULTS, 1..=AWAY, across::config(variants));
    pair.registers(AWAY);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    let cut = pair.cluster.sim.trace_len();
    let server = pair.one_is_down();
    for range in [LEFT, RIGHT] {
        pair.moves(range, server, AWAY);
    }
    pair.asks_until_the_merge_is_proposed();
    let merge = pair.goes_on_without(server);
    Away {
        pair,
        server,
        cut,
        merge,
    }
}

/// One run on nodes with `variants`.
#[must_use]
pub fn moved(seed: u64, ending: Ending, variants: RangeVariants) -> Moved {
    let Away {
        mut pair,
        server,
        cut,
        merge,
    } = away(seed, variants);
    let node = pair.cluster.node(server).0;
    let own = |record: &TraceRecord| record.node == Some(node);
    let stated = pair.holds_right(server);
    let from = pair.cluster.sim.trace_len();
    let gone_from = |of: u64| {
        move |record: &TraceRecord| match &record.event {
            TraceEvent::RangeRemoved {
                range, cause, kept, ..
            } if own(record) && *range == of => {
                Some((*cause, kept.as_ref().map(|kept| kept.excluded_at)))
            }
            _ => None,
        }
    };
    let waited_for = "the end of the right range on the server that was moved out";
    let (back, read, answered, restated);
    match ending {
        Ending::Outside => {
            back = pair.cluster.sim.now();
            pair.cluster.sim.heal();
            (read, answered) = pair.both_are_read_at(server);
            pair.until_within(WAITS, from, waited_for, gone_from(RIGHT));
            pair.until_within(
                WAITS,
                from,
                "the end of the left range on that server",
                gone_from(LEFT),
            );
            restated = Some(pair.starts_again(server));
            // The checks read what the node does after that start too.
            pair.run_for(Duration::from_secs(1));
        }
        Ending::Back => {
            let taken;
            (back, taken) = pair.takes_back(STUCK);
            if !taken {
                pair.give_up("the merged range did not take the server in again");
            }
            pair.until(from, waited_for, gone_from(RIGHT));
            pair.leads_next(server);
            (read, answered) = pair.both_are_read_at(server);
            restated = None;
        }
    }
    let run = pair.end();
    let of = |range| run.records.iter().filter_map(gone_from(range)).collect();
    let gone = [of(LEFT), of(RIGHT)];
    let left = |record: &TraceRecord| gone_from(RIGHT)(record).is_some();
    let went = run.records.iter().position(left).expect("it was seen");
    let caught_up = run.records.iter().enumerate();
    let caught_up = caught_up.filter_map(|(at, record)| match record.event {
        TraceEvent::RaftLearnerRound {
            range: LEFT,
            learner,
            to_index,
            caught_up: true,
            ..
        } if learner == server && at >= from => Some((to_index, at > went)),
        _ => None,
    });
    let served = run.records.iter().skip(cut).filter(|record| {
        matches!(record.event, TraceEvent::RaftRead { server: by, range: LEFT | RIGHT, .. }
            if by == server)
    });
    let froze = |record: &TraceRecord| {
        own(record) && matches!(record.event, TraceEvent::RangeSubsumed { range: RIGHT, .. })
    };
    Moved {
        server,
        held_live: went >= from
            && stated == Some(RangeState::Live)
            && !run.records.iter().any(froze),
        gone,
        took: run.records[went].at - back,
        read,
        answered,
        served: served.count(),
        caught_up: caught_up.collect(),
        merge,
        restated,
        run,
    }
}

impl Pair {
    /// The operator registers `server`, and again until he has an answer.
    pub(super) fn registers(&mut self, server: u64) {
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            let command = fixture::add(server, raft::server_addr(server));
            let answer = self.send(ROOT_RANGE, command);
            self.run_for(AGAIN);
            if matches!(&*answer.lock().unwrap(), Some(Reply::Outcome(_))) {
                return;
            }
        }
        self.give_up("nobody registered the fourth node")
    }

    /// `server` crashes and starts again. Returns what that start states.
    pub(super) fn starts_again(&mut self, server: u64) -> Restated {
        let (node, config) = self.cluster.node(server);
        let from = self.cluster.sim.trace_len();
        self.cluster.sim.crash(node);
        self.cluster.sim.restart(node);
        fixture::start(&self.cluster.sim, node, config);
        let what = "the server's next start";
        self.until(from, what, |record| match &record.event {
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } if record.node == Some(node) => Some((ranges.clone(), departed.clone())),
            _ => None,
        })
    }

    /// The operator takes the server that was cut off into the merged range again, in [`AWAY`]'s place, and asks
    /// for `long` at most. The cut ends as soon as a leader has begun the change, so that no leader tells the
    /// server any more that it is out. Returns when that was, and whether the change was carried out.
    ///
    /// The driver of a move would ask the server first, and hear that it holds a replica of the range still
    /// (D-234). So the operator asks the range's leader for the voters themselves, and nothing stands between
    /// the old replica and the change.
    pub(super) fn takes_back(&mut self, long: Duration) -> (Instant, bool) {
        let before: Vec<u64> = (1..=NODES).collect();
        let limit = self.cluster.sim.now() + long;
        let mut back = None;
        while self.cluster.sim.now() < limit {
            let from = self.cluster.sim.trace_len();
            let voters = before.clone();
            self.send(LEFT, Command::Change { voters });
            if back.is_none() {
                let sim = &mut self.cluster.sim;
                let begun = watch(sim, from, AGAIN, SLICE, |record| {
                    matches!(&record.event, TraceEvent::RaftChangeAccepted { range: LEFT, voters, .. }
                        if *voters == before)
                    .then_some(())
                });
                if begun.is_none() {
                    continue;
                }
                back = Some(sim.now());
                sim.heal();
            }
            let long = Duration::from_secs(1);
            let ended = watch(&mut self.cluster.sim, from, long, SLICE, |record| {
                matches!(&record.event, TraceEvent::RangeDescriptor { range: LEFT, voters, generation, .. }
                    if *voters == before && *generation > 1)
                .then_some(())
            });
            if ended.is_some() {
                return (back.expect("the cut has ended"), true);
            }
        }
        match back {
            Some(back) => (back, false),
            None => self.give_up("no leader began to take the server in again"),
        }
    }
}

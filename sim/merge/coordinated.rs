//! A merge that its coordinator carries out, in the cluster of [`super`]: an operator asks for it,
//! and from then on nobody proposes an entry by hand (SHARD.md §6).
//!
//! Nothing applies a `Merge` yet, so each attempt ends in an abort and the right range is freed. The
//! shapes differ in what goes wrong on the way: a leader is cut off from the other servers at one
//! step, or an entry of the attempt arrives once more after its end.
// D-261

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{NodeId, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::server::ServerConfig;

use super::{AGAIN, LANDS, LEFT, Pair, RIGHT, Report, SLICE};
use crate::raft;
use crate::ranges::fixture;
use crate::split::watch;

/// How many ticks a coordinator waits, and the leader of a frozen range until it asks: a second.
///
/// Every replica of the right range was frozen 142 ms after the begin in the median of 1,000 runs in
/// which nothing goes wrong, and after 481 ms at most. Half a second leaves no room for the question to
/// each of them that comes then, nor for a lost leader: the merge's task goes on to the next server only
/// every 100 ms, and with a leader lost at the begin 66 of 2,000 attempts were given up before they had
/// frozen anything. At a second none of 2,000 was. Two seconds gained nothing over 200 seeds and kept the
/// range frozen a second longer.
pub const WAIT: NonZeroU64 = NonZeroU64::new(100).unwrap();
/// The most that one step of an attempt may take before the run is given up as stuck.
const STUCK: Duration = Duration::from_secs(10);

/// A step of an attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum At {
    /// `MergeBegin` has applied on some node.
    Begun,
    /// `Subsume` has.
    Frozen,
    /// `MergeAbort` has.
    GivenUp,
}

/// What goes wrong in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// Nothing.
    Alone,
    /// The leader of a range is cut off at a step, until the right range is free on another node.
    Lost(u64, At),
    /// A copy of `MergeBegin` arrives after the attempt has ended.
    LateBegin,
    /// A copy of `Subsume` does.
    LateSubsume,
    /// The same, after every node has started again. None of them remembers the aborts that it applied, so
    /// the leader of the frozen range has to ask the left range's leader.
    LateSubsumeAfterStart,
}

/// What `at` says of the attempt at `begun`, if `event` says that it took this step.
fn takes(at: At, event: &TraceEvent, begun: u64) -> bool {
    match (at, event) {
        (
            At::Begun,
            TraceEvent::RangeDescriptor {
                range: LEFT,
                state: RangeState::Merging { begun: of, .. },
                ..
            },
        )
        | (
            At::Frozen,
            TraceEvent::RangeSubsumed {
                range: RIGHT,
                begun: of,
                ..
            },
        )
        | (
            At::GivenUp,
            TraceEvent::RangeMergeAborted {
                range: LEFT,
                begun: of,
                ..
            },
        ) => *of == begun,
        _ => false,
    }
}

impl Pair {
    /// Three nodes as they ship, each with [`WAIT`], and three clients at work.
    #[must_use]
    pub fn merging(seed: u64) -> Self {
        let mut pair = Self::on(seed, super::FAULTS, |node| ServerConfig {
            merge_wait: Some(WAIT),
            ..fixture::config(node)
        });
        pair.clients_work();
        pair
    }

    /// Runs until `found` finds something in a record from `from` on.
    fn until<T>(
        &mut self,
        from: usize,
        waited_for: &str,
        found: impl FnMut(&TraceRecord) -> Option<T>,
    ) -> T {
        match watch(&mut self.cluster.sim, from, STUCK, SLICE, found) {
            Some(found) => found,
            None => self.give_up(&format!("{waited_for} did not come within {STUCK:?}")),
        }
    }

    /// Runs until `free` nodes have ended every freeze of [`RIGHT`] that a record from `from` on shows
    /// on them. Where a leader is lost, the attempt `begun` can be given up before it froze the range
    /// anywhere. Then it is over once `free` nodes have applied its abort.
    fn freed(&mut self, from: usize, begun: u64, free: usize) {
        let mut ended: BTreeSet<Option<NodeId>> = BTreeSet::new();
        let mut aborted: BTreeSet<Option<NodeId>> = BTreeSet::new();
        let mut froze = false;
        self.until(from, "the end of the freeze", |record| {
            if takes(At::GivenUp, &record.event, begun) {
                aborted.insert(record.node);
            }
            match record.event {
                TraceEvent::RangeSubsumed { range: RIGHT, .. } => {
                    froze = true;
                    ended.remove(&record.node);
                }
                TraceEvent::RangeUnfrozen { range: RIGHT, .. } => {
                    ended.insert(record.node);
                }
                _ => {}
            }
            (ended.len() >= free || (!froze && aborted.len() >= free)).then_some(())
        });
    }

    /// An operator asks [`LEFT`]'s leader to take [`RIGHT`] in, again after every [`AGAIN`] until the
    /// attempt has begun. Returns its index.
    fn asks(&mut self) -> u64 {
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            self.send(LEFT, Command::RequestMerge { right: RIGHT });
            let begun = watch(&mut self.cluster.sim, from, AGAIN, SLICE, begins);
            if let Some(begun) = begun {
                return begun;
            }
        }
        self.give_up("no attempt began")
    }

    /// Every node fails and starts again on what its disk holds, one after the other. Each has a second
    /// for it, in which the three of them elect.
    fn each_starts_again(&mut self) {
        for (node, config) in self.cluster.nodes.clone() {
            self.cluster.sim.crash(node);
            self.cluster.sim.restart(node);
            fixture::start(&self.cluster.sim, node, config);
            self.run_for(Duration::from_secs(1));
        }
    }

    /// Cuts the leader of `range` off from the other servers once the attempt `begun` has come to `at`.
    /// Returns which one it is.
    fn loses(&mut self, from: usize, begun: u64, range: u64, at: At) -> u64 {
        self.until(from, "the step at which a leader fails", |record| {
            takes(at, &record.event, begun).then_some(())
        });
        let leader = raft::leader_of_range(&self.cluster.sim, range);
        let node = self.cluster.node(leader).0;
        self.cluster.isolate(node);
        leader
    }

    /// Whom `range` has elected last since the trace was `from` records long, if it has elected anybody.
    fn elected(&self, from: usize, range: u64) -> Option<u64> {
        let since = self.cluster.sim.trace_from(from);
        since.iter().rev().find_map(|record| match record.event {
            TraceEvent::RaftLeader {
                server, range: of, ..
            } if of == range => Some(server),
            _ => None,
        })
    }
}

/// The attempt that a descriptor of [`LEFT`] shows.
fn begins(record: &TraceRecord) -> Option<u64> {
    match record.event {
        TraceEvent::RangeDescriptor {
            range: LEFT,
            state: RangeState::Merging { begun, .. },
            ..
        } => Some(begun),
        _ => None,
    }
}

/// What a run in a shape left.
pub struct Attempt {
    /// The run.
    pub run: Report,
    /// The leader that it cut off.
    pub lost: Option<u64>,
    /// Whom the same range elected after the cut, the last one before that server could be reached again.
    pub next: Option<u64>,
}

/// One attempt that an operator asks for, in `shape`, while the clients work. Then a second in which
/// both ranges serve.
#[must_use]
pub fn attempt(seed: u64, shape: Shape) -> Attempt {
    let mut pair = Pair::merging(seed);
    pair.run_for(Duration::from_millis(300));
    let from = pair.cluster.sim.trace_len();
    let begin = pair.begins();
    let begun = pair.asks();
    let subsume = pair.freezes(begun);
    let (mut lost, mut next) = (None, None);
    if let Shape::Lost(range, at) = shape {
        lost = Some(pair.loses(from, begun, range, at));
        let cut = pair.cluster.sim.trace_len();
        pair.freed(from, begun, 1);
        next = pair.elected(cut, range);
        pair.cluster.sim.heal();
    }
    pair.freed(from, begun, pair.cluster.nodes.len());
    let from = pair.cluster.sim.trace_len();
    match shape {
        Shape::Alone | Shape::Lost(..) => {}
        Shape::LateBegin => {
            pair.repeats(LEFT, &begin, from, |record| begins(record).map(|_| ()));
            pair.until(from, "the end of the late attempt", |record| {
                // A node that lags can still apply the first attempt's abort here.
                let late = matches!(&record.event, TraceEvent::RangeMergeAborted { range: LEFT, begun: of, .. }
                    if *of != begun);
                late.then_some(())
            });
        }
        Shape::LateSubsume | Shape::LateSubsumeAfterStart => {
            if shape == Shape::LateSubsumeAfterStart {
                pair.each_starts_again();
            }
            pair.repeats(RIGHT, &subsume, from, |record| {
                takes(At::Frozen, &record.event, begun).then_some(())
            });
            pair.freed(from, begun, pair.cluster.nodes.len());
        }
    }
    pair.run_for(Duration::from_secs(1));
    Attempt {
        run: pair.end(),
        lost,
        next,
    }
}

/// The range to the right of [`RIGHT`].
pub const NEXT: u64 = RIGHT + 1;

/// **Two neighbours at once.** An operator asks [`LEFT`] to take [`RIGHT`] in, and [`RIGHT`] to take in
/// [`NEXT`], and asks both again every 100 ms until one of them has begun. The run then goes on for four
/// seconds: a request lives for one, and an attempt waits for one more until it is given up.
#[must_use]
pub fn neighbours(seed: u64) -> Report {
    let mut pair = Pair::merging(seed);
    pair.run_for(Duration::from_millis(300));
    let from = pair.cluster.sim.trace_len();
    let limit = pair.cluster.sim.now() + STUCK;
    loop {
        pair.send(LEFT, Command::RequestMerge { right: RIGHT });
        pair.send(RIGHT, Command::RequestMerge { right: NEXT });
        let begun = watch(&mut pair.cluster.sim, from, AGAIN, SLICE, |record| {
            let state = match &record.event {
                TraceEvent::RangeDescriptor { state, .. } => state,
                _ => return None,
            };
            matches!(state, RangeState::Merging { .. }).then_some(())
        });
        if begun.is_some() {
            break;
        }
        if pair.cluster.sim.now() >= limit {
            pair.give_up("no attempt began");
        }
    }
    pair.run_for(Duration::from_secs(4));
    pair.end()
}

impl Pair {
    /// Brings `entry` to the leader of `range`, again after every [`AGAIN`] until `shown` finds its
    /// effect on a node.
    fn repeats(
        &mut self,
        range: u64,
        entry: &Command,
        from: usize,
        mut shown: impl FnMut(&TraceRecord) -> Option<()>,
    ) {
        for _ in 0..STUCK.as_millis() / AGAIN.as_millis() {
            self.send(range, entry.clone());
            if watch(&mut self.cluster.sim, from, AGAIN, SLICE, &mut shown).is_some() {
                self.run_for(LANDS);
                return;
            }
        }
        self.give_up(&format!("a late {entry:?} took no effect"))
    }
}

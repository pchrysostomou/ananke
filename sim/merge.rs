//! Two neighbouring ranges of a whole cluster, of which the right one is frozen for a merge and
//! freed again (SHARD.md §6).
//!
//! The nodes are the ranges' sweep's three ([`crate::ranges`]), so [`LEFT`] and [`RIGHT`] have the
//! same voters. The sweeps' clients work on the keys of both. A driver does by hand what the
//! coordinator of a merge does: it proposes each entry to the leader of its range, and the next one
//! only once the trace shows that the one before took effect on every replica. The network loses,
//! repeats and delays messages, so the driver proposes an entry again until then.
// D-NNN

use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{ApplyEffect, Instant, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::merge::{AfterHeal, Merges, merges};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;

use crate::raft::{self, ClientKeys, ClientStats, SharedStats, client_with, node_range_of_key};
use crate::ranges::fixture::{self, Cluster};
use crate::ranges::{FIRST_RANGE, NODES};
use crate::split::watch;

/// The range that would take its neighbour in.
pub const LEFT: u64 = FIRST_RANGE;
/// Its neighbour to the right, which is frozen for it.
pub const RIGHT: u64 = FIRST_RANGE + 1;
/// The clients.
const CLIENTS: u64 = 3;
/// The keys they draw from: `k0` and `k1` in [`LEFT`], `k2` and `k3` in [`RIGHT`].
const KEYS: u64 = 4;
/// After this long without an effect the driver proposes an entry again.
const AGAIN: Duration = Duration::from_millis(100);
/// The most that one entry may take until every replica has applied it.
const STEP: Duration = Duration::from_secs(5);
/// How often the driver looks at the trace.
const SLICE: Duration = Duration::from_millis(1);

/// The cluster, its clients and the driver of a merge.
pub struct Pair {
    pub(crate) cluster: Cluster,
    stats: SharedStats,
}

impl Pair {
    /// Three nodes that have elected, and [`CLIENTS`] clients at work, on the network and the disk
    /// of the ranges' sweep.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let mut config = SimConfig::new(seed);
        config.net.p_drop = 0.05;
        config.net.p_duplicate = 0.05;
        config.net.delay_min = Duration::from_millis(1);
        config.net.delay_max = Duration::from_millis(10);
        config.fs.latency_min = Duration::from_micros(100);
        config.fs.latency_max = Duration::from_millis(2);
        let nodes = (1..=NODES).map(fixture::config);
        let mut cluster = Cluster::with_sim(config, nodes, fixture::start);
        let stats = SharedStats::default();
        for n in 1..=CLIENTS {
            let at = cluster.sim.add_node();
            let env = cluster.sim.env(at);
            env.clone().spawn(
                "client",
                client_with(
                    raft::Cluster::Node,
                    env,
                    (n, NODES),
                    stats.clone(),
                    RangeVariants::correct(),
                    ClientKeys {
                        count: KEYS,
                        ..raft::Cluster::Node.client_keys()
                    },
                    raft::Cluster::Node.initial_cache(n),
                    None,
                ),
            );
        }
        Self { cluster, stats }
    }

    /// Lets the cluster and its clients run.
    pub fn run_for(&mut self, long: Duration) {
        self.cluster.sim.run_for(long);
    }

    /// `MergeBegin` in [`LEFT`]'s log. Returns its index, which names the attempt.
    pub fn begin(&mut self) -> u64 {
        let right = self.descriptor(RIGHT);
        let command = Command::MergeBegin {
            right: RIGHT,
            right_generation: right.generation,
            boundary: right.start,
            voters: right.voters.iter().map(|voter| voter.0).collect(),
        };
        self.takes_effect(LEFT, &command, |event| match event {
            TraceEvent::RangeDescriptor {
                range: LEFT,
                state: RangeState::Merging { begun, .. },
                ..
            } => Some(*begun),
            _ => None,
        })
    }

    /// `Subsume` in [`RIGHT`]'s log, for the attempt `begun`. Returns its index.
    pub fn freeze(&mut self, begun: u64) -> u64 {
        let right = self.descriptor(RIGHT);
        let command = Command::Subsume {
            into: LEFT,
            into_start: self.descriptor(LEFT).start,
            begun,
            right_generation: right.generation,
            voters: right.voters.iter().map(|voter| voter.0).collect(),
        };
        self.takes_effect(RIGHT, &command, |event| match event {
            TraceEvent::RangeSubsumed {
                range: RIGHT,
                begun: of,
                index,
                ..
            } if *of == begun => Some(*index),
            _ => None,
        })
    }

    /// `MergeAbort` in [`LEFT`]'s log, which gives the attempt `begun` up.
    pub fn abort(&mut self, begun: u64) {
        let command = Command::MergeAbort {
            right: RIGHT,
            begun,
        };
        self.takes_effect(LEFT, &command, |event| {
            matches!(event, TraceEvent::RangeMergeAborted { range: LEFT, begun: of, .. }
                if *of == begun)
            .then_some(())
        });
    }

    /// `Unfreeze` in [`RIGHT`]'s log, which ends the freeze at `index`.
    pub fn unfreeze(&mut self, begun: u64, index: u64) {
        let command = Command::Unfreeze {
            from: LEFT,
            begun,
            index,
        };
        self.takes_effect(RIGHT, &command, |event| {
            matches!(event, TraceEvent::RangeUnfrozen { range: RIGHT, subsumed, .. }
                if *subsumed == index)
            .then_some(())
        });
    }

    /// Ends the run.
    #[must_use]
    pub fn end(self) -> Report {
        Report {
            seed: self.cluster.sim.seed(),
            records: self.cluster.sim.trace(),
            stats: self.stats.lock().unwrap().clone(),
        }
    }

    /// `range`'s newest descriptor in the trace.
    fn descriptor(&self, range: u64) -> RangeDescriptor {
        let records = self.cluster.sim.trace();
        let shown = records.iter().filter_map(|record| match &record.event {
            TraceEvent::RangeDescriptor {
                range: of,
                start,
                end,
                generation,
                voters,
                state,
                ..
            } if *of == range => Some(RangeDescriptor {
                range: RangeId(range),
                start: start.clone(),
                end: end.clone(),
                generation: *generation,
                voters: voters.iter().copied().map(ananke_raft::ServerId).collect(),
                state: state.clone(),
            }),
            _ => None,
        });
        shown
            .max_by_key(|own| own.generation)
            .expect("every node states its ranges when it starts")
    }

    /// Proposes `command` to `range`'s leader, and again after every [`AGAIN`], until `shown` has
    /// found its effect in a record of every node. Returns what it found.
    fn takes_effect<T>(
        &mut self,
        range: u64,
        command: &Command,
        shown: impl Fn(&TraceEvent) -> Option<T>,
    ) -> T {
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STEP;
        while self.cluster.sim.now() < limit {
            let leader = raft::leader_of_range(&self.cluster.sim, range);
            let target = raft::server_addr(leader);
            self.cluster.send_at(range, command.clone(), target);
            let mut nodes = Vec::new();
            let found = watch(&mut self.cluster.sim, from, AGAIN, SLICE, |record| {
                let found = shown(&record.event)?;
                if !nodes.contains(&record.node) {
                    nodes.push(record.node);
                }
                (nodes.len() == self.cluster.nodes.len()).then_some(found)
            });
            if let Some(found) = found {
                return found;
            }
        }
        let seed = self.cluster.sim.seed();
        panic!("seed {seed}: {command:?} did not take effect on every node within {STEP:?}")
    }
}

/// What a run left.
pub struct Report {
    /// The run's seed.
    pub seed: u64,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// What its clients counted.
    pub stats: ClientStats,
}

impl Report {
    /// The checks of the split's directed runs, checks 12 and 22's clause on a merge (SHARD.md §8),
    /// and one linearizability check over every client's operations.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let named = |violation: String| format!("seed {}: {violation}", self.seed);
        crate::split::checked(self.seed, &self.records)?;
        let merges = self.merges();
        merges.verdict().map_err(named)?;
        merges.change_verdict().map_err(named)?;
        crate::lin::check(&crate::lin::History::from_trace(&self.records))
            .map_err(|violation| named(violation.to_string()))
    }

    /// The merges and the freezes that the trace shows.
    #[must_use]
    pub fn merges(&self) -> Merges {
        merges(&self.records)
    }

    /// The part of the run in which a freeze is timed: all of it, since no node is cut off or
    /// crashes in it.
    ///
    /// # Panics
    ///
    /// If the trace is empty.
    #[must_use]
    pub fn whole(&self) -> AfterHeal {
        AfterHeal {
            healed: self.records.first().expect("a trace").at,
            until: self.records.last().expect("a trace").at,
        }
    }

    /// The client commands that applied as nothing because their range was frozen.
    #[must_use]
    pub fn applied_frozen(&self) -> usize {
        let frozen = |record: &&TraceRecord| {
            matches!(&record.event, TraceEvent::RaftApply { effect, .. }
                if *effect == ApplyEffect::Frozen)
        };
        self.records.iter().filter(frozen).count()
    }

    /// How long after `since` the first operation returned to a client that asked for it after
    /// `since` on a key of `range`: `None` if none did.
    #[must_use]
    pub fn serves_after(&self, range: u64, since: Instant) -> Option<Duration> {
        let mut asked = Vec::new();
        let after = self.records.iter().filter(|record| record.at >= since);
        for record in after {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op }
                    if node_range_of_key(op.key()) == range =>
                {
                    asked.push((*client, *seq));
                }
                TraceEvent::ClientReturn { client, seq, .. }
                    if asked.contains(&(*client, *seq)) =>
                {
                    return Some(record.at.duration_since(since));
                }
                _ => {}
            }
        }
        None
    }
}

/// Two attempts at a merge that are given up while the clients work: each begins, freezes
/// [`RIGHT`] for `held`, aborts and frees it. Then a second in which both ranges serve.
#[must_use]
pub fn frozen_and_freed_twice(seed: u64, held: Duration) -> Report {
    let mut pair = Pair::new(seed);
    pair.run_for(Duration::from_millis(300));
    for _ in 0..2 {
        let begun = pair.begin();
        let index = pair.freeze(begun);
        pair.run_for(held);
        pair.abort(begun);
        pair.unfreeze(begun, index);
        pair.run_for(Duration::from_millis(300));
    }
    pair.run_for(Duration::from_secs(1));
    pair.end()
}

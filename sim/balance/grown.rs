//! A cluster that has grown (SHARD.md §7 and §10; Q30, Q31): two empty nodes join the three that hold
//! everything, and the rebalancers move replicas to them and hand leaders over.
//!
//! Nodes 1 to 3 hold 58 user ranges and the two system ranges, as in the runs of [`super`]. The
//! driver registers nodes 4 and 5, which hold nothing. Then the rebalancers begin, with four moves at
//! once. 180 replicas and 60 leaders on five nodes are 36 and 12 for each. So 72 replicas have to
//! move, and 24 leaders.
// PROPOSED(D-NNN)

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::RebalanceConfig;
use ananke_shard::variant::NodeVariants;

use super::five::ALL;
use super::{Decision, Driver, EVERY, lead, user_ranges};
use crate::r#move::checked;
use crate::ranges::fixture::{Cluster, start};
use crate::ranges::{SNAPSHOT_THRESHOLD, server_config_of};

/// How long after the nodes' start the rebalancers begin. Nodes 4 and 5 are registered by then.
pub const WAIT: Duration = Duration::from_secs(3);

/// A move of a replica, as the rebalancer that asked for it traced it (`RebalanceMove`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Moved {
    /// The node whose rebalancer it is.
    pub by: u64,
    /// The range.
    pub range: u64,
    /// The node that the replica leaves.
    pub from: u64,
    /// The node that it goes to.
    pub to: u64,
    /// When the rebalancer asked for it first.
    pub began: Instant,
    /// When it said how the move ended, and how, if it has.
    pub ended: Option<(Instant, RebalancePhase)>,
}

/// One run.
#[derive(Clone, Debug)]
pub struct Grown {
    /// Its seed.
    pub seed: u64,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// When the rebalancers began.
    pub began: Instant,
    /// From when on nothing is done to the cluster any more.
    pub calm: Instant,
}

/// The run of `seed`, which goes on for `afterwards` once nothing is done to it any more.
#[must_use]
pub fn run(seed: u64, variants: RangeVariants, afterwards: Duration) -> Grown {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=ALL).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        let ranges = user_ranges();
        let mut config = server_config_of(id, raft, node, variants, ranges, SNAPSHOT_THRESHOLD);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: WAIT,
            ..RebalanceConfig::default()
        });
        config
    });
    let began = Instant::ZERO + WAIT;
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    driver.register_the_others();
    let calm = driver.now().max(began);
    let rest = calm.duration_since(driver.now()) + afterwards;
    driver.cluster.sim.run_for(rest);
    Grown {
        seed,
        records: driver.cluster.sim.trace(),
        began,
        calm,
    }
}

/// Trial: goes on until no move has begun or ended and nothing was decided for three seconds.
#[must_use]
pub fn run_on(seed: u64, variants: RangeVariants, last_node: u64) -> Grown {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=last_node).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        let ranges = user_ranges();
        let mut config = server_config_of(id, raft, node, variants, ranges, SNAPSHOT_THRESHOLD);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: WAIT,
            ..RebalanceConfig::default()
        });
        config
    });
    let began = Instant::ZERO + WAIT;
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    driver.register_up_to(last_node);
    let calm = driver.now().max(began);
    let rest = calm.duration_since(driver.now());
    driver.cluster.sim.run_for(rest);
    let (mut read, mut last) = (0, driver.now());
    let end = driver.now() + Duration::from_secs(90);
    while driver.now() < end && driver.now() < last + Duration::from_secs(3) {
        driver.cluster.sim.run_for(Duration::from_millis(250));
        let news = driver.cluster.sim.trace_from(read);
        read += news.len();
        for record in &news {
            if matches!(
                record.event,
                TraceEvent::RebalanceMove { .. } | TraceEvent::LeaderTransferDecided { .. }
            ) {
                last = record.at.max(last);
            }
        }
    }
    Grown {
        seed,
        records: driver.cluster.sim.trace(),
        began,
        calm,
    }
}

impl Grown {
    /// The moves that the rebalancers began, in order, each with its end.
    #[must_use]
    pub fn moves(&self) -> Vec<Moved> {
        let mut moves: Vec<Moved> = Vec::new();
        for record in &self.records {
            let (
                Some(node),
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase,
                },
            ) = (record.node, &record.event)
            else {
                continue;
            };
            let moved = Moved {
                by: u64::from(node.get()),
                range: *range,
                from: *from,
                to: *to,
                began: record.at,
                ended: None,
            };
            if *phase == RebalancePhase::Began {
                moves.push(moved);
                continue;
            }
            let open = moves.iter_mut().rev().find(|open| {
                let same = Moved {
                    began: open.began,
                    ..moved
                };
                **open == same
            });
            if let Some(open) = open {
                open.ended = Some((record.at, *phase));
            }
        }
        moves
    }

    /// The hand-overs that the rebalancers decided.
    #[must_use]
    pub fn decisions(&self) -> Vec<Decision> {
        self.records.iter().filter_map(Decision::of).collect()
    }

    /// How many ranges each node votes on at the run's end, by each range's latest descriptor.
    #[must_use]
    pub fn replicas(&self) -> BTreeMap<u64, usize> {
        let mut latest: BTreeMap<u64, (u64, BTreeSet<u64>)> = BTreeMap::new();
        for record in &self.records {
            if let TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } = &record.event
                && latest.get(range).is_none_or(|(held, _)| held < generation)
            {
                latest.insert(*range, (*generation, voters.iter().copied().collect()));
            }
        }
        counted(latest.into_values().flat_map(|(_, voters)| voters))
    }

    /// How many ranges each node leads at the run's end.
    #[must_use]
    pub fn leads(&self) -> BTreeMap<u64, usize> {
        let mut leaders = BTreeMap::new();
        for record in &self.records {
            lead(&mut leaders, record);
        }
        counted(leaders.into_values().map(|(server, _)| server))
    }

    /// How long after the last act of the driver the last move ended, the last hand-over was
    /// decided, and the last range got a new leader.
    #[must_use]
    pub fn settled_in(&self) -> [Duration; 3] {
        let after =
            |at: Option<Instant>| at.map_or(Duration::ZERO, |at| at.max(self.calm) - self.calm);
        let moved = self
            .moves()
            .iter()
            .filter_map(|moved| moved.ended)
            .map(|(at, _)| at)
            .max();
        let decided = self.decisions().last().map(|decision| decision.at);
        let mut later = self.records.iter().rev();
        let led = later.find(|record| matches!(record.event, TraceEvent::RaftLeader { .. }));
        [
            after(moved),
            after(decided),
            after(led.map(|record| record.at)),
        ]
    }

    /// Every check of the range layer and of Raft.
    ///
    /// # Errors
    ///
    /// The first that fails, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records).map(|_| ())
    }
}

/// How often each node of the run is among `nodes`.
fn counted(nodes: impl Iterator<Item = u64>) -> BTreeMap<u64, usize> {
    let mut counted: BTreeMap<u64, usize> = (1..=ALL).map(|node| (node, 0)).collect();
    for node in nodes {
        *counted.entry(node).or_default() += 1;
    }
    counted
}

//! Five nodes, two of which are no bootstrap nodes: leaders go to them too (SHARD.md §7, Q31).
//!
//! The driver registers nodes 4 and 5 and has each of the four user ranges take all five nodes for
//! its voters. Then it has these ranges handed over to one node, and the rebalancers begin. With
//! ranges 0 and 1, which stay where they are, there are six leaders on five nodes.
//!
//! The balance check of SHARD.md §8 does not fit so few ranges: no whole number is within 10 % of
//! six fifths. The run asserts what the policy calls rest: no node leads two ranges more than
//! another, and nothing more is decided.
// D-256

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::Instant;
use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::server::RebalanceConfig;
use bytes::Bytes;

use super::{Decision, Driver, EVERY, lead};
use crate::r#move::checked;
use crate::raft::server_addr;
use crate::ranges::fixture::{Cluster, add, config, start};
use crate::ranges::{FIRST_RANGE, NODES, RANGES, ROOT_RANGE};

/// The nodes of the run.
pub const ALL: u64 = 5;
/// How long after the nodes' start the rebalancers begin: the voters are in by then, and the
/// leaders on one node.
const WAIT: Duration = Duration::from_secs(8);

/// One run.
#[derive(Clone, Debug)]
pub struct Five {
    seed: u64,
    records: Vec<TraceRecord>,
    began: Instant,
}

/// The run of `seed`. It goes on for `afterwards` once the rebalancers have begun.
#[must_use]
pub fn run(seed: u64, afterwards: Duration) -> Five {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=ALL).map(|id| {
        let mut config = config(id);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: WAIT,
            moves: 0,
        });
        config
    });
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    for node in NODES + 1..=ALL {
        let address = server_addr(node);
        assert_eq!(
            driver.cluster.call(ROOT_RANGE, add(node, address)),
            Reply::Outcome(Outcome::Value(Some(Bytes::from(address.to_string())))),
            "seed {seed}: node {node} was not registered"
        );
    }
    driver.look();
    let ranges = FIRST_RANGE..FIRST_RANGE + RANGES;
    for range in ranges.clone() {
        let leader = server_addr(driver.leader(range));
        let voters = (1..=ALL).collect();
        let change = Command::Change { voters };
        driver.cluster.send_at(range, change, leader);
    }
    driver.cluster.sim.run_for(Duration::from_secs(3));
    let began = Instant::ZERO + WAIT;
    driver.gather(ranges, 1 + seed % NODES, began);
    let rest = began.duration_since(driver.now()) + afterwards;
    driver.cluster.sim.run_for(rest);
    Five {
        seed,
        records: driver.cluster.sim.trace(),
        began,
    }
}

impl Five {
    /// How many hand-overs were decided, and how long after the rebalancers began the last was.
    #[must_use]
    pub fn decided(&self) -> (usize, Duration) {
        let decisions: Vec<Decision> = self.records.iter().filter_map(Decision::of).collect();
        let last = decisions.last().map_or(self.began, |last| last.at);
        (decisions.len(), last.duration_since(self.began))
    }

    /// How many ranges each node leads at the run's end.
    #[must_use]
    pub fn leads(&self) -> BTreeMap<u64, usize> {
        let mut leaders = BTreeMap::new();
        for record in &self.records {
            lead(&mut leaders, record);
        }
        let mut led: BTreeMap<u64, usize> = (1..=ALL).map(|node| (node, 0)).collect();
        for (server, _) in leaders.into_values() {
            *led.entry(server).or_default() += 1;
        }
        led
    }

    /// Every check of the range layer and of Raft. Then the leaders at the end, two of them on the
    /// nodes that were registered later, and rest within `bound`.
    ///
    /// # Errors
    ///
    /// The first that fails, with the seed.
    pub fn check(&self, bound: Duration) -> Result<(), String> {
        checked(self.seed, &self.records)?;
        let (led, (count, last)) = (self.leads(), self.decided());
        let (least, most) = (led.values().min(), led.values().max());
        let even = least
            .zip(most)
            .is_some_and(|(least, most)| most - least < 2);
        let there = (NODES + 1..=ALL).all(|node| led.get(&node).is_some_and(|led| *led > 0));
        if even && there && last < bound {
            return Ok(());
        }
        Err(format!(
            "seed {}, five nodes: {led:?} after {count} hand-overs, the last after {last:?}",
            self.seed
        ))
    }
}

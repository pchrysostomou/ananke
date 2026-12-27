//! What the shapes (c) to (f) of SHARD.md §10 share: which server leads which of the two ranges, and a network
//! that loses nothing. They are about who hears whom at one step, so their cuts are the only ones.
// D-NNN

use std::num::NonZeroU64;
use std::time::Duration;

use ananke_env::NodeId;
use ananke_env::sim::TraceRecord;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;

use super::coordinated::STUCK;
use super::{FINE, LEFT, Pair, RIGHT};
use crate::ranges::{NODES, fixture};
use crate::split::watch;

/// The server that leads the right range.
pub(super) const OWNER: u64 = 2;

impl Pair {
    /// Three nodes with `variants` and three clients at work. `coordinator` leads [`LEFT`] and [`OWNER`] leads
    /// [`RIGHT`]. Each node waits for as many ticks as `wait` says.
    pub(super) fn placed(
        seed: u64,
        variants: RangeVariants,
        coordinator: u64,
        wait: impl Fn(u64) -> NonZeroU64,
    ) -> Self {
        Self::placed_as(seed, coordinator, |node| ServerConfig {
            merge_wait: Some(wait(node)),
            range_variants: variants,
            ..fixture::config(node)
        })
    }

    /// The same with each node as `config` has it.
    pub(super) fn placed_as(
        seed: u64,
        coordinator: u64,
        config: impl Fn(u64) -> ServerConfig,
    ) -> Self {
        let mut pair = Self::of(seed, 0.0, 1..=NODES, config);
        pair.clients_work();
        pair.give_the_lead(LEFT, coordinator);
        pair.give_the_lead(RIGHT, OWNER);
        pair.run_for(Duration::from_millis(300));
        pair
    }

    /// Runs until `found` finds something in a record from `from` on, and stops within [`FINE`] of it: before
    /// a message that was sent with that record can arrive.
    pub(super) fn finely<T>(
        &mut self,
        from: usize,
        waited_for: &str,
        found: impl FnMut(&TraceRecord) -> Option<T>,
    ) -> T {
        match watch(&mut self.cluster.sim, from, STUCK, FINE, found) {
            Some(found) => found,
            None => self.give_up(&format!("{waited_for} did not come within {STUCK:?}")),
        }
    }

    /// The three nodes, by their servers' numbers.
    pub(super) fn three(&self) -> [NodeId; 3] {
        [1, 2, 3].map(|server| self.cluster.node(server).0)
    }
}

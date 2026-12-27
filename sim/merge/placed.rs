//! What the shapes (c) to (f) of SHARD.md §10 share: which server leads which of the two ranges, and a network
//! that loses nothing. They are about who hears whom at one step, so their cuts are the only ones.
// D-NNN

use std::num::NonZeroU64;
use std::time::Duration;

use ananke_env::NodeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;

use super::{LEFT, Pair, RIGHT};
use crate::ranges::{NODES, fixture};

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
        let mut pair = Self::of(seed, 0.0, 1..=NODES, |node| ServerConfig {
            merge_wait: Some(wait(node)),
            range_variants: variants,
            ..fixture::config(node)
        });
        pair.clients_work();
        pair.give_the_lead(LEFT, coordinator);
        pair.give_the_lead(RIGHT, OWNER);
        pair.run_for(Duration::from_millis(300));
        pair
    }

    /// The three nodes, by their servers' numbers.
    pub(super) fn three(&self) -> [NodeId; 3] {
        [1, 2, 3].map(|server| self.cluster.node(server).0)
    }
}

//! **Shape (b) of SHARD.md §10: one replica of the right range is behind.** The server that leads neither
//! range is cut off before the merge is asked for, and a client writes a key of the right range meanwhile. So
//! that server's replica of it stays below the freeze. The cut ends once the two others have come to the
//! end of the attempt, whichever that is. Then the server gets the left range's lead, and the client reads
//! its key there.
//!
//! The coordinator waits for every replica of the right range. This one never says that it is frozen, so the
//! attempt is given up at the end of the wait and the right range is freed. A coordinator that a majority
//! is enough for would complete it, and the server's left range would take in a right one without the write.
// D-267

use std::time::Duration;

use ananke_env::{ClientOp, ClientResult, TraceEvent};
use ananke_raft::apply::{Command, user_key};
use ananke_shard::client::Cache;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::{STUCK, WAIT};
use super::{AGAIN, FAULTS, LEFT, Pair, RIGHT, Report, SLICE};
use crate::raft::{self, Scripted};
use crate::ranges::{NODES, fixture};
use crate::split::watch;

/// The key that one client writes while the server is cut off, and nobody else at any time.
pub const KEY: &str = "k2-behind";
/// Its value.
pub const VALUE: &str = "below the freeze";
/// The client that writes it, and the one that reads it.
const WRITER: u64 = 8;
const READER: u64 = 9;
/// How many clients carry one script out at most, one after the other. A write goes out once, a client waits
/// 60 ms for it, and the network loses one message of twenty. So about one client of four has no answer, though
/// it asks the leader. Ten were too few for a night: in 2 of 9,000 runs a writer needed eight.
const TRIES: usize = 40;

/// What a run left.
pub struct Behind {
    /// The run.
    pub run: Report,
    /// The server that was cut off.
    pub server: u64,
    /// What the reader got from the left range. `None` if it had no answer.
    pub read: Option<Option<Bytes>>,
    /// Whether the server that was cut off answered it.
    pub answered: bool,
}

/// One run on nodes with `variants`.
#[must_use]
pub fn behind(seed: u64, variants: RangeVariants) -> Behind {
    let config = |node| ServerConfig {
        merge_wait: Some(WAIT),
        range_variants: variants,
        ..fixture::config(node)
    };
    let mut pair = Pair::of(seed, FAULTS, 1..=NODES, config);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    let server = pair.one_is_down();
    let key = || Bytes::from_static(KEY.as_bytes());
    // A client waits 60 ms for a write. One that asks the server that is cut off first, which knows no leader,
    // mostly hears of its write too late, and ten in a row can. So the first send goes to the leader.
    let put = Scripted {
        op: ClientOp::Put {
            key: key(),
            value: Bytes::from_static(VALUE.as_bytes()),
        },
        first: Some(raft::leader_of_range(&pair.cluster.sim, RIGHT)),
    };
    pair.scripted(WRITER, &[put]);
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    pair.freed(from, begun, 2);
    pair.cluster.sim.heal();
    pair.freed(from, begun, 3);
    pair.leads_next(server);
    let get = Scripted {
        op: ClientOp::Get { key: key() },
        first: Some(server),
    };
    let from = pair.cluster.sim.trace_len();
    let reader = pair.scripted(READER, &[get]);
    pair.run_for(Duration::from_secs(1));
    let answers = pair.cluster.sim.trace_from(from);
    let read = answers.iter().find_map(|record| match &record.event {
        TraceEvent::ClientReturn {
            client,
            result: ClientResult::Value(value),
            ..
        } if client >> 32 == reader => Some(value.clone()),
        _ => None,
    });
    let answered = answers.iter().any(|record| {
        matches!(&record.event, TraceEvent::RaftRead { server: by, range: LEFT, key: read, .. }
            if *by == server && (*read == key() || *read == user_key(KEY.as_bytes())))
    });
    Behind {
        run: pair.end(),
        server,
        read,
        answered,
    }
}

impl Pair {
    /// A client on a node of its own carries out `script`, and the run goes on until the last operation of
    /// it has returned. A client gives an operation up that has no answer in time, and its script is over
    /// then. So another one carries the same out after a second: the first is `n`, and each next one has a
    /// number two higher, [`TRIES`] in all. Returns whose answer came.
    pub(super) fn scripted(&mut self, n: u64, script: &[Scripted]) -> u64 {
        for client in (n..).step_by(2).take(TRIES) {
            let at = self.cluster.sim.add_node();
            let from = self.cluster.sim.trace_len();
            let cache = Cache::seeded(&raft::node_descriptors());
            self.client(at, client, cache, Some(script.to_vec()));
            let long = Duration::from_secs(1);
            let mut open = script.len();
            let answered = watch(&mut self.cluster.sim, from, long, SLICE, |record| {
                if matches!(record.event, TraceEvent::ClientReturn { client: of, .. } if of >> 32 == client)
                {
                    open -= 1;
                }
                (open == 0).then_some(())
            });
            if answered.is_some() {
                return client;
            }
        }
        self.give_up("no client of the run had an answer")
    }

    /// The operator gives [`LEFT`]'s lead to `server`, again until it has it.
    pub(super) fn leads_next(&mut self, server: u64) {
        self.leads(LEFT, server);
    }

    /// The operator gives `range`'s lead to `server`, again until it has it.
    pub(super) fn leads(&mut self, range: u64, server: u64) {
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            if raft::leader_of_range(&self.cluster.sim, range) == server {
                return;
            }
            let from = self.cluster.sim.trace_len();
            self.send(range, Command::Transfer { to: server });
            watch(&mut self.cluster.sim, from, AGAIN * 3, SLICE, |record| {
                matches!(record.event, TraceEvent::RaftLeader { server: of, range: led, .. }
                    if of == server && led == range)
                .then_some(())
            });
        }
        self.give_up(&format!("server {server} never led range {range}"))
    }
}

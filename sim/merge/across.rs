//! **Cut off across the merge** (SHARD.md §6, Q27). The server that leads neither range has applied the
//! freeze of the right one, and is cut off as the left one's leader proposes the merge. The two others apply
//! it, take writes on both halves, and cut the left range's log behind it. So that server gets a snapshot of
//! the merged range when it is back. It holds its own replica of the right range still, which no log ever
//! takes in: the snapshot ends it. Then the server gets the lead and is asked for a key of each half that was
//! written while it was away.
// D-272

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, ClientResult, MergeEnd, RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::WAIT;
use super::{FAULTS, LEFT, Pair, RIGHT, Report};
use crate::raft::{self, Scripted};
use crate::ranges::{NODES, fixture};

/// A key of each half, which one client writes while the server is away, and nobody else at any time.
pub const KEYS: [&str; 2] = ["k0-across", "k2-across"];
/// Their value.
pub const VALUE: &str = "behind the merge";
/// The first of the clients that write them, and the first of those that read them. Each key has ten, a
/// step of ten apart, and an address has room for 255.
const WRITER: u64 = 8;
const READER: u64 = 108;
/// A leader takes a snapshot, and cuts its log there, once it has outgrown the last one by so many entries.
const THRESHOLD: u64 = 16;
/// How often the operator asks for the merge at most. One attempt can be given up where the network loses too
/// much. So many in a row are no accident.
const ATTEMPTS: usize = 10;

/// What a run left.
pub struct Across {
    /// The run.
    pub run: Report,
    /// The server that was cut off.
    pub server: u64,
    /// Whether it held the right range frozen, and not merged, when it was back.
    pub held_frozen: bool,
    /// Why the right range left it, each time that it did.
    pub causes: Vec<RangeRemovedCause>,
    /// How long it took from the end of the cut until the right range had left it.
    pub took: Duration,
    /// What the readers got of [`KEYS`]. `None` where there was no answer.
    pub read: [Option<Option<Bytes>>; 2],
    /// Whether the server that was cut off answered each.
    pub answered: [bool; 2],
}

/// The nodes of a run in which a server is fed after a merge: they ship but for `variants`, and cut their
/// logs early.
pub(super) fn config(variants: RangeVariants) -> impl Fn(u64) -> ServerConfig {
    move |node| {
        let mut config = ServerConfig {
            merge_wait: Some(WAIT),
            range_variants: variants,
            ..fixture::config(node)
        };
        config.raft.snapshot_threshold = THRESHOLD;
        config
    }
}

/// A run on nodes with `variants` until the cut is to end, and the server that is cut off.
pub(super) fn cut_off(seed: u64, variants: RangeVariants) -> (Pair, u64) {
    let mut pair = Pair::of(seed, FAULTS, 1..=NODES, config(variants));
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    pair.asks_until_the_merge_is_proposed();
    let server = pair.one_is_down();
    pair.goes_on_without(server);
    (pair, server)
}

/// One run on nodes with `variants`.
#[must_use]
pub fn across(seed: u64, variants: RangeVariants) -> Across {
    let (mut pair, server) = cut_off(seed, variants);
    let node = Some(pair.cluster.node(server).0);
    let own = |record: &TraceRecord| record.node == node;
    let left = |record: &TraceRecord| match record.event {
        TraceEvent::RangeRemoved {
            range: RIGHT,
            cause,
            ..
        } if own(record) => Some(cause),
        _ => None,
    };
    let held_frozen = matches!(pair.holds_right(server), Some(RangeState::Subsumed { .. }));
    let from = pair.cluster.sim.trace_len();
    let back = pair.cluster.sim.now();
    pair.cluster.sim.heal();
    pair.until(
        from,
        "the end of the right range on the server that was away",
        left,
    );
    let took = pair.cluster.sim.now() - back;
    pair.leads_next(server);
    let (read, answered) = pair.both_are_read_at(server);
    let run = pair.end();
    let causes = run.records.iter().filter_map(left).collect();
    Across {
        run,
        server,
        held_frozen,
        causes,
        took,
        read,
        answered,
    }
}

fn key(key: &str) -> Bytes {
    Bytes::copy_from_slice(key.as_bytes())
}

impl Pair {
    /// The operator asks for the merge until a coordinator has proposed its last entry. An attempt can be
    /// given up, where the network loses too much. Then he asks again, [`ATTEMPTS`] times in all.
    pub(super) fn asks_until_the_merge_is_proposed(&mut self) {
        for _ in 0..ATTEMPTS {
            let from = self.cluster.sim.trace_len();
            self.asks();
            let end = self.until(from, "the end of the attempt", |record| {
                match record.event {
                    TraceEvent::RangeMergeProposed {
                        range: LEFT, end, ..
                    } => Some(end),
                    _ => None,
                }
            });
            if end == MergeEnd::Merge {
                return;
            }
            self.run_for(Duration::from_secs(1));
        }
        self.give_up("every attempt was given up")
    }

    /// The merge applies while a server is cut off, and two clients write [`KEYS`]. Returns the merge's index.
    pub(super) fn merges_and_is_written(&mut self) -> u64 {
        let merge = self.until(0, "the merge", |record| match record.event {
            TraceEvent::RangeMerged {
                range: LEFT, index, ..
            } => Some(index),
            _ => None,
        });
        // The writer knows the ranges as they were before the merge. A write that a server without the right
        // range refuses is given up (SHARD.md §3), and a read goes on to the range that has the key. So the
        // writer reads first. Its write is given up after 60 ms too, and one that asks the server that is cut
        // off mostly hears of it too late. Up to eight writers in a row did. So the write goes to the leader.
        for (n, one) in (WRITER..).zip(KEYS) {
            let read = Scripted::op(ClientOp::Get { key: key(one) });
            let write = Scripted {
                op: ClientOp::Put {
                    key: key(one),
                    value: Bytes::from_static(VALUE.as_bytes()),
                },
                first: Some(raft::leader_of_range(&self.cluster.sim, LEFT)),
            };
            self.scripted(n, &[read, write]);
        }
        merge
    }

    /// The same while `away` is cut off. Then each other server cuts the left range's log behind the merge
    /// and the entry after it. So no log leads `away` to the merge, whoever leads when it is back. Returns the
    /// merge's index.
    pub(super) fn goes_on_without(&mut self, away: u64) -> u64 {
        let merge = self.merges_and_is_written();
        let servers = 1..=self.cluster.nodes.len() as u64;
        let mut whole: BTreeSet<u64> = servers.filter(|other| *other != away).collect();
        self.until(0, "the cut of every log behind the merge", |record| {
            if let TraceEvent::RaftCompacted {
                server,
                range: LEFT,
                through,
            } = record.event
                && through > merge + 1
            {
                whole.remove(&server);
            }
            whole.is_empty().then_some(())
        });
        merge
    }

    /// How `server` holds the right range, by its own last word of it. `None` where that one has left it.
    pub(super) fn holds_right(&self, server: u64) -> Option<RangeState> {
        let node = Some(self.cluster.node(server).0);
        let records = self.cluster.sim.trace_from(0);
        let mut own = records.iter().rev().filter(|record| record.node == node);
        let last = own.find_map(|record| match &record.event {
            TraceEvent::RangeRemoved { range: RIGHT, .. } => Some(None),
            TraceEvent::RangeDescriptor {
                range: RIGHT,
                state,
                ..
            } => Some(Some(state.clone())),
            _ => None,
        });
        last.flatten()
    }

    /// What two clients read of [`KEYS`], each of which asks `server` first, and whether `server` gave each
    /// answer itself.
    pub(super) fn both_are_read_at(
        &mut self,
        server: u64,
    ) -> ([Option<Option<Bytes>>; 2], [bool; 2]) {
        let (mut read, mut answered) = ([None, None], [false, false]);
        for (at, one) in KEYS.into_iter().enumerate() {
            let get = Scripted {
                op: ClientOp::Get { key: key(one) },
                first: Some(server),
            };
            let from = self.cluster.sim.trace_len();
            let reader = self.scripted(READER + at as u64, &[get]);
            let answers = self.cluster.sim.trace_from(from);
            read[at] = answers.iter().find_map(|record| match &record.event {
                TraceEvent::ClientReturn {
                    client,
                    result: ClientResult::Value(value),
                    ..
                } if client >> 32 == reader => Some(value.clone()),
                _ => None,
            });
            answered[at] = answers.iter().any(|record| {
                matches!(&record.event, TraceEvent::RaftRead { server: by, key: read, .. }
                    if *by == server && (*read == key(one) || *read == user_key(one.as_bytes())))
            });
        }
        (read, answered)
    }
}

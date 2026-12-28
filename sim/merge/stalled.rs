//! **A replica that comes to a merge without the right range** (SHARD.md §6, "A replica that fails only its
//! own node's check").
//!
//! Five nodes have both ranges, and one of them is cut off from the start. The right range freezes without it,
//! and the coordinator waits for that node alone. It has the word of the four others, and it asks nobody twice.
//! Then one of the four loses its store. It starts again with nothing, and the left range's leader feeds it a
//! snapshot, which is from below the `Merge`, since nobody has proposed that yet. The right range's leader
//! cannot reach it. Then the first node is back, the merge takes effect on the four that have the right range,
//! and the log leads the fifth to the entry. It has no right range at all, and stands still there until a
//! snapshot from the entry or later comes. On every other seed it starts again in between.
//!
//! The bound on a stall (§8) runs while the left range has a leader that reaches the server. The right
//! range's leader is a voter of the left one too. So the server gets it back as soon as it has carried the
//! merge out, when it leads no right range any more. The first node is cut off again then, until the server
//! has the merged range: it leads nobody, and the bound counts it as gone.
//!
//! The snapshot ends the stall, and then the server has to go on: when the run ends, it has applied all that any
//! node had when the last cut ended.
//!
//! In a run that `splits`, the merged range splits while the server is down. It starts with the merge in its log,
//! the leader sends it the split too, and it applies neither. The snapshot that ends the stall takes the split's
//! entry away, so it waits while the leader has that split open (§5, D-262). Then the server is given both ranges.
//!
//! Five and not three, so that each range keeps its leader all along. Of three the two others are a majority
//! only with each other, and then either the merge commits at once, or a leader loses its lead before the server is fed.
//!
//! A server that lost its store grants no vote and does not stand anyhow (RAFT.md §3). What a stalled replica
//! does when it is asked for a vote is held by the run in `whole`.
// D-276

use std::num::NonZeroU64;
use std::path::Path;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, Environment, NodeId, StartOver, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::store::mark_store_lost;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::STUCK;
use super::resplit::AT;
use super::{FAULTS, LEFT, Pair, RIGHT, Report, SLICE};
use crate::raft::leader_of_range;
use crate::ranges::{DIR, NODES, fixture};
use crate::shard::meta_convergence_bound;
use crate::split::watch;

/// A leader takes a snapshot once its log has outgrown the last one by this many entries.
const THRESHOLD: u64 = 16;

/// The coordinator's ticks of patience: longer than the run takes to feed the server.
const PATIENCE: NonZeroU64 = NonZeroU64::new(2_000).unwrap();
/// The voters of both ranges.
const VOTERS: u64 = 5;
/// For how long the coordinator asks before the server loses its store.
const TALK: Duration = Duration::from_secs(1);

/// What a run left.
pub struct Stalled {
    /// The run.
    pub run: Report,
    /// The snapshot that the server was fed first.
    pub below: u64,
    /// The entry at which it stood still.
    pub at: u64,
    /// The snapshot that ended that.
    pub past: u64,
    /// How often it said that it stands still.
    pub said: usize,
    /// From the first time until the snapshot was installed.
    pub stood: Duration,
    /// The last entry of the left range that any node had applied when the last cut ended, and the last one that
    /// the server had when the run ended.
    pub applied: [u64; 2],
    /// How often a snapshot had to wait there for a split of the server's own log.
    pub waited: usize,
}

/// One run, in which the merged range `splits` or does not.
#[must_use]
pub fn stalled(seed: u64, splits: bool) -> Stalled {
    let config = |node| {
        let mut config = ServerConfig {
            merge_wait: Some(PATIENCE),
            ..fixture::config(node)
        };
        config.raft.snapshot_threshold = THRESHOLD;
        config
    };
    let mut pair = Pair::of(seed, FAULTS, 1..=VOTERS, config);
    pair.clients_work();
    for server in NODES + 1..=VOTERS {
        pair.registers(server);
    }
    for range in [LEFT, RIGHT] {
        pair.has_the_voters(range, (1..=VOTERS).collect());
    }
    let left = leader_of_range(&pair.cluster.sim, LEFT);
    let mut others = (1..=VOTERS).filter(|server| *server != left);
    let [right, server, away] = [(); 3].map(|()| others.next().expect("five servers"));
    pair.leads(RIGHT, right);
    let [r, node, last] = [right, server, away].map(|server| pair.cluster.node(server).0);
    let end = pair.descriptor(RIGHT).end;
    pair.cluster.isolate(last);
    let from = pair.cluster.sim.trace_len();
    pair.asks();
    pair.until(from, "the freeze on the server", |record| {
        (record.node == Some(node)
            && matches!(record.event, TraceEvent::RangeSubsumed { range: RIGHT, .. }))
        .then_some(())
    });
    pair.run_for(TALK);
    let from = pair.cluster.sim.trace_len();
    pair.cluster.sim.crash(node);
    pair.cluster.sim.partition(&[r], &[node]);
    pair.starts_with_nothing(server);
    let install = |record: &TraceRecord| match record.event {
        TraceEvent::RaftSnapshot {
            range: LEFT,
            last_index,
            taken: false,
            ..
        } if record.node == Some(node) => Some((last_index, record.at)),
        _ => None,
    };
    let (below, _) = pair.until(from, "a snapshot from below the merge", install);
    pair.cluster.sim.heal();
    pair.cluster.sim.partition(&[r], &[node]);
    let stalls = |record: &TraceRecord| match record.event {
        TraceEvent::RangeMergeStalled {
            range: LEFT, index, ..
        } if record.node == Some(node) => Some((index, record.at)),
        _ => None,
    };
    let (at, began) = pair.until(from, "the stall at the merge", stalls);
    let mut new = None;
    if splits || seed.is_multiple_of(2) {
        pair.cluster.sim.crash(node);
        new = splits.then(|| pair.splits_at(AT[usize::from(seed % 4 > 1)]));
        pair.start_again(server);
    }
    pair.until(from, "the merge on the right range's leader", |record| {
        has_merged(record, r, &end, at)
    });
    pair.cluster.sim.heal();
    pair.cluster.isolate(last);
    let (past, ended) = pair.until(from, "a snapshot from the merge or later", |record| {
        install(record).filter(|(last, _)| *last >= at)
    });
    // The new range has no replica there before, so what brings it is a creation.
    pair.until(from, "the merged range on the server", |record| {
        let Some(new) = new else {
            return has_merged(record, node, &end, at);
        };
        let made = matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == new);
        (made && record.node == Some(node)).then_some(())
    });
    pair.cluster.sim.heal();
    let whole = pair.cluster.sim.trace_len();
    pair.every_key(whole, |op| matches!(op, ClientOp::Get { .. }));
    pair.run_for(meta_convergence_bound());
    let run = pair.end();
    let said = run.records.iter().filter(|record| stalls(record).is_some());
    let has = |record: &TraceRecord| match record.event {
        TraceEvent::RaftApply {
            range: LEFT, index, ..
        } => Some(index),
        TraceEvent::RaftSnapshot {
            range: LEFT,
            last_index,
            taken: false,
            ..
        } => Some(last_index),
        _ => None,
    };
    let any = run.records[..whole].iter().filter_map(has).max();
    let own = run
        .records
        .iter()
        .filter(|record| record.node == Some(node));
    let own = own.filter_map(has).max();
    let waits = |record: &&TraceRecord| match record.event {
        TraceEvent::RaftSnapshotStartOver {
            range: LEFT,
            reason: StartOver::SplitFirst,
            ..
        } => record.node == Some(node),
        _ => false,
    };
    let waited = run.records.iter().filter(waits).count();
    Stalled {
        below,
        at,
        past,
        said: said.count(),
        stood: ended - began,
        applied: [any, own].map(Option::unwrap_or_default),
        waited,
        run,
    }
}

/// Whether `record` says that `node` has the left range as it is from the merge at `at` on, up to `end`.
fn has_merged(record: &TraceRecord, node: NodeId, end: &Bytes, at: u64) -> Option<()> {
    let TraceEvent::RangeDescriptor {
        range: LEFT,
        end: to,
        applied,
        ..
    } = &record.event
    else {
        return None;
    };
    (record.node == Some(node) && to == end && *applied >= at).then_some(())
}

impl Pair {
    /// The operator asks for `voters` of `range`, again until they are in force.
    fn has_the_voters(&mut self, range: u64, voters: Vec<u64>) {
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            let from = self.cluster.sim.trace_len();
            let command = Command::Change {
                voters: voters.clone(),
            };
            self.send(range, command);
            let long = Duration::from_secs(1);
            let ended = watch(&mut self.cluster.sim, from, long, SLICE, |record| {
                matches!(&record.event, TraceEvent::RangeDescriptor { range: of, voters: has, .. }
                    if *of == range && *has == voters)
                .then_some(())
            });
            if ended.is_some() {
                return;
            }
        }
        self.give_up(&format!("range {range} did not get its five voters"))
    }

    /// Server `server` has lost what it had, and starts.
    fn starts_with_nothing(&mut self, server: u64) {
        let (node, config) = self.cluster.node(server);
        self.cluster.sim.restart(node);
        let env = self.cluster.sim.env(node);
        env.clone().spawn("node", async move {
            let lost = mark_store_lost(&env, Path::new(DIR), "the run lost this node's store");
            if lost.await.is_ok() {
                let _ = ananke_shard::server::run(env, config).await;
            }
        });
    }
}

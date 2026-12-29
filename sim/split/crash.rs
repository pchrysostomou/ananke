//! **Shape (iii) of the directed splits** (SHARD.md §10), a crash at a split's apply. P moves from
//! node 1 to node 4 first, so node 4 holds a replica of P and of no other range, and its log is
//! written for P alone. The writes to P stop, and P splits. [`Fault::CrashSplitting`] crashes
//! node 4 at the first sync of its log after its commit of the split that is no vote's, and node 4
//! starts again on the disk that is left. That sync is the split's apply: one batch with P's
//! applied index, both halves' descriptors and R's Raft state (SHARD.md §5).
//!
//! **A vote is a sync of that log too.** The other two replicas of P apply the split first, and one
//! of them may ask node 4 for its vote in R before node 4 has R. Node 4 holds a placeholder of R
//! then, which writes its vote before it answers (D-251). It says so in `RangePromised` at the
//! instant of that sync, and `of_the_apply` tells the two apart by it. Without that the crash
//! came before the apply on 32 of seeds 0 to 199, and node 4 came back with P unsplit.
//!
//! **Three clients.** The first writes a key of each half before the split. Once node 4 is back it
//! is given P's lead. The second client still has the route from before the split, P at node 4,
//! and sends node 4 a write of [`STALE_KEY`], a key of the right half. When it has its answer,
//! node 4 is given the lead of the right half too, if it came back with one: so the node that
//! crashed serves both halves itself ([`SplitCrash::node_4_serves`]). Then the third client
//! starts, with the routes that the meta range gives now. It reads that key and the first
//! client's two, and then writes and reads both halves.
//!
//! **What is asserted per seed** ([`SplitCrash::window`]): node 4 held P with voters 2 to 4 and
//! nothing else, and had applied every entry before the split a heartbeat before it was asked for;
//! its log had the split's entry before it committed it; the crash came within [`LOOK`] of the
//! first sync after that commit that is no vote's; and the sync covered one record, the one after
//! its last. That
//! this record was the split's apply shows at the restart: P is stated with the split applied
//! ([`SplitCrash::recovered`]). [`SplitCrash::check`] is the verdict, every check of the whole
//! run, and [`SplitCrash::lost`] says whether the third client missed the second one's write.
// D-179
// D-181: the clients, and the state that `SplitNotAtomicWithDescriptor` leaves.
// D-251: a placeholder's vote is a sync too, and not the one that the crash falls at.

use std::collections::BTreeSet;
use std::ops::Range;
use std::slice::from_ref;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{ClientOp, ClientResult, Environment, Network, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome, user_key};
use ananke_raft::client::Reply;
use ananke_raft::core::RaftConfig;
use ananke_shard::client::Cache;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::{
    CLIENT_SLICE, ClientState, LATE_COPY_CLIENT, LEFT_KEY, NODES, OPERATION_BUDGET, PARENT,
    RIGHT_KEY, SPLIT_KEY, SharedClient, Who, lock, operate, server_config, split_of,
};
use crate::lin::{self, History, Op};
use crate::r#move::collecting::run_until;
use crate::raft::{TICK, client_addr, leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, add, start, start_move};
use crate::ranges::{META_RANGE, ROOT_RANGE};

/// The node that crashes: the one that P moves onto.
pub const VICTIM: u64 = 4;
/// The node that P leaves.
const LEAVES: u64 = 1;
/// P's voters from the move on.
const VOTERS: [u64; 3] = [2, 3, 4];
/// How far apart the driver looks for the sync, and so how late the crash can be.
pub const LOOK: Duration = Duration::from_micros(250);
/// How long the driver waits for a step.
pub(super) const STEP: Duration = Duration::from_secs(3);
/// How long the cluster runs once node 4 is back, and again after each change of a lead.
pub(super) const SETTLE: Duration = Duration::from_secs(1);
/// The number under which the fixture's operator asks ([`Cluster::send_at`]).
pub(super) const OPERATOR: u64 = 80;
/// The client that writes before the split.
const EARLY: u64 = LATE_COPY_CLIENT;
/// The client that keeps the route from before the split.
pub const STALE: u64 = 2 << 32;
/// The client that asks the meta range for its routes after the split.
pub const FRESH: u64 = 3 << 32;
/// The key that [`STALE`] writes, in the right half. Nobody else does.
pub const STALE_KEY: &str = "k15";
/// What [`EARLY`] writes, what [`STALE`] writes, and what [`FRESH`] writes.
const VALUES: [&str; 3] = ["before the split", "by the old route", "after the crash"];

/// The fault of shape (iii), on a stream of its own, `split-crash`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Node 4 crashes at the first look of the driver that finds its log synced after its commit
    /// of the split, and starts again on the same disk.
    CrashSplitting {
        /// Where the first look falls in a step of [`LOOK`].
        first: Duration,
        /// How long node 4 is down.
        down: Duration,
    },
}

impl Fault {
    /// `seed`'s fault. A variant's run has the one of the correct run.
    #[must_use]
    pub fn drawn(seed: u64) -> Self {
        let mut draw = moirae_sched::stream(seed, "split-crash");
        Self::CrashSplitting {
            first: Duration::from_micros(1 + draw.below(250)),
            down: Duration::from_millis(100 + draw.below(301)),
        }
    }
}

/// One run of shape (iii).
#[derive(Clone)]
pub struct SplitCrash {
    /// The seed.
    pub seed: u64,
    /// The number of the operator's request for the split.
    seq: u64,
    /// The records, from the first start to the last client's last answer.
    pub records: Vec<TraceRecord>,
}

/// What a run's window held, once its shape is read off the trace.
#[derive(Clone, Debug)]
pub struct Window {
    /// The split's index in P.
    pub split: u64,
    /// The right half's id.
    pub right: u64,
    /// From node 4's commit of the split to the sync.
    pub waited: Duration,
    /// From the sync to the crash.
    pub lived: Duration,
    /// Whether node 4 synced its log again before it crashed.
    pub again: bool,
    /// The places of the operator's request in P's log and of the crash among the records.
    places: Range<usize>,
}

/// What node 4 stated when it started again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovered {
    /// Both halves of the split, each with its own span, at the generation that the split made.
    BothHalves,
    /// P alone, with the split applied and the span and the generation from before it. No
    /// correct node gets there.
    ParentAsItWas,
}

/// A descriptor as node 4 stated it: the applied index beside it, its generation, voters, span.
type Stated = (u64, u64, Vec<u64>, (Bytes, Bytes));

fn on_victim(record: &TraceRecord) -> bool {
    record.node.map(|node| u64::from(node.get())) == Some(VICTIM)
}

/// The place in `records` of node 4's first sync of its log that is no vote's. `records` begin
/// after its commit of the split, and nothing else of node 4 writes then, so the sync is its
/// apply's. A vote's is the one at whose instant node 4 says in `RangePromised` whom its
/// placeholder has voted for: it says that once the vote is on its disk, and before it does
/// anything else.
// D-251
fn of_the_apply(records: &[TraceRecord]) -> Option<usize> {
    let mut syncs = records.iter().enumerate().filter(|(_, record)| {
        on_victim(record) && matches!(record.event, TraceEvent::WalSynced { .. })
    });
    let of_a_vote = |at: usize| {
        let with_it = records[at..].iter();
        let mut with_it = with_it.take_while(|record| record.at == records[at].at);
        with_it.any(|record| {
            on_victim(record)
                && matches!(
                    record.event,
                    TraceEvent::RangePromised { vote: Some(_), .. }
                )
        })
    };
    syncs.find(|(at, _)| !of_a_vote(*at)).map(|(at, _)| at)
}

impl SplitCrash {
    /// Every check of the run: those of a run that moves a replica, to its end (`checked` of
    /// `sim/move.rs`), and that the clients' history has an order.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        crate::r#move::checked(self.seed, &self.records)?;
        lin::check(&self.history()).map_err(|why| self.lost_its_shape(&why.to_string()))
    }

    /// The three clients' history.
    #[must_use]
    pub fn history(&self) -> History {
        History::from_trace(&self.records)
    }

    /// That the run is of the shape it was built for, and what its window held.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn window(&self) -> Result<Window, String> {
        let asked = self.first(0, "nobody proposed the split", |record| {
            matches!(record.event, TraceEvent::RaftProposed {
                range: PARENT, client: OPERATOR, seq, ..
            } if seq == self.seq)
        })?;
        let TraceEvent::RaftProposed { index: split, .. } = self.records[asked].event else {
            unreachable!("found by its event");
        };
        let before = &self.records[..asked];
        // Node 4 held P with its new voters, and no other range.
        let (_, _, voters, _) = self.stated(PARENT, 0..asked)?;
        let other = before.iter().filter(|record| on_victim(record));
        let other = other.filter(|record| {
            matches!(record.event, TraceEvent::RangeCreated { range, .. }
                | TraceEvent::RangeDescriptor { range, .. }
                | TraceEvent::RangeReplicaCreated { range, .. } if range != PARENT)
        });
        if voters != VOTERS || other.count() > 0 {
            return Err(self.lost_its_shape(&format!(
                "node 4 held P with voters {voters:?}, or another range beside it"
            )));
        }
        // It had nothing left to apply.
        let applied = before.iter().rev().find_map(|record| match record.event {
            TraceEvent::RaftApply {
                server: VICTIM,
                range: PARENT,
                index,
                ..
            } => Some((index, record.at)),
            _ => None,
        });
        let heartbeat = TICK * u32::try_from(RaftConfig::default().heartbeat_ticks).expect("small");
        let idle = applied.is_some_and(|(index, at)| {
            index + 1 == split && self.records[asked].at.duration_since(at) >= heartbeat
        });
        if !idle {
            return Err(self.lost_its_shape(&format!(
                "node 4 had applied {applied:?} when the split at {split} was proposed"
            )));
        }
        let committed = self.first(asked, "node 4 did not commit the split", |record| {
            matches!(record.event, TraceEvent::RaftCommit {
                server: VICTIM, range: PARENT, index, ..
            } if index >= split)
        })?;
        let appended = self.records[asked..committed].iter().any(|record| {
            matches!(record.event, TraceEvent::RaftAppend {
                server: VICTIM, range: PARENT, index, ..
            } if index == split)
        });
        if !appended {
            return Err(self.lost_its_shape("node 4 committed the split before it appended it"));
        }
        // The first sync after the commit that is no vote's, of the one record after the last, and
        // the crash.
        let synced = |record: &TraceRecord| match record.event {
            TraceEvent::WalSynced { up_to, .. } if on_victim(record) => Some(up_to),
            _ => None,
        };
        let sync = of_the_apply(&self.records[committed..])
            .map(|at| committed + at)
            .ok_or_else(|| self.lost_its_shape("node 4 synced nothing after its commit"))?;
        let crash = self.first(committed, "node 4 did not crash", |record| {
            matches!(record.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == VICTIM)
        })?;
        let (at, crashed) = (self.records[sync].at, self.records[crash].at);
        if crash < sync || crashed.duration_since(at) > LOOK {
            return Err(self.lost_its_shape(&format!(
                "node 4 crashed at {crashed:?}, and its first sync after the commit was at {at:?}"
            )));
        }
        let last = self.records[..sync].iter().rev().find_map(synced);
        let first = synced(&self.records[sync]);
        if first != last.map(|up_to| up_to + 1) {
            return Err(self.lost_its_shape(&format!(
                "node 4's log was synced up to {last:?} before its apply of the split and to \
                 {first:?} by it"
            )));
        }
        let right = split_of(&self.records).filter(|(index, _)| *index == split);
        let (_, right) = right.ok_or_else(|| {
            self.lost_its_shape(&format!(
                "no node split P at {SPLIT_KEY} by the entry {split}"
            ))
        })?;
        Ok(Window {
            split,
            right,
            waited: at.duration_since(self.records[committed].at),
            lived: crashed.duration_since(at),
            again: self.records[sync + 1..crash]
                .iter()
                .any(|record| synced(record).is_some()),
            places: asked..crash,
        })
    }

    /// What node 4 held when it started again: P with the split applied, and either both halves
    /// or P as it was before.
    ///
    /// # Errors
    ///
    /// The run is not of its shape, node 4 did not start again, or it stated something else.
    pub fn recovered(&self) -> Result<Recovered, String> {
        let window = self.window()?;
        let Range {
            start: asked,
            end: crash,
        } = window.places.clone();
        let restated = self.back_at(&window)?;
        let TraceEvent::RangesRestated { ranges, .. } = &self.records[restated].event else {
            unreachable!("found by its event");
        };
        let (_, generation, _, (from, to)) = self.stated(PARENT, 0..asked)?;
        let (applied, now, voters, span) = self.stated(PARENT, crash..restated)?;
        let cut = user_key(SPLIT_KEY.as_bytes());
        let as_it_was = applied >= window.split && voters == VOTERS;
        if ranges[..] == [PARENT]
            && as_it_was
            && now == generation
            && span == (from.clone(), to.clone())
        {
            return Ok(Recovered::ParentAsItWas);
        }
        if ranges[..] == [PARENT, window.right] {
            let right = self.stated(window.right, crash..restated)?;
            let split = generation + 1;
            if as_it_was
                && (now, span.clone()) == (split, (from, cut.clone()))
                && right == (window.split, split, VOTERS.to_vec(), (cut, to))
            {
                return Ok(Recovered::BothHalves);
            }
        }
        Err(self.lost_its_shape(&format!(
            "node 4 came back with {ranges:?}, and P at generation {now} with {span:?}, applied \
             through {applied}, after a split at {}",
            window.split
        )))
    }

    /// The place among the records at which node 4 had stated what it held when it started again.
    ///
    /// # Errors
    ///
    /// It did not start again.
    pub fn back_at(&self, window: &Window) -> Result<usize, String> {
        self.first(window.places.end, "node 4 did not start again", |record| {
            on_victim(record) && matches!(record.event, TraceEvent::RangesRestated { .. })
        })
    }

    /// Whether the client with the new routes missed the write of the one with the old route,
    /// which had its answer before the read began.
    ///
    /// # Errors
    ///
    /// The write was not answered `Done`, the read did not follow it, or it found a third thing.
    pub fn lost(&self) -> Result<bool, String> {
        let history = self.history();
        let first = |client: u64| history.ops.iter().find(|op| op.process == client);
        let (Some(wrote), Some(read)) = (first(STALE), first(FRESH)) else {
            return Err(self.lost_its_shape("a client did nothing"));
        };
        let key = Bytes::from_static(STALE_KEY.as_bytes());
        let get = ClientOp::Get { key };
        if wrote.result != Some(ClientResult::Done)
            || read.op != get
            || wrote.ret.is_none_or(|at| at >= read.call)
        {
            return Err(self.lost_its_shape(&format!("{read:?} did not follow {wrote:?}")));
        }
        match &read.result {
            Some(ClientResult::Value(None)) => Ok(true),
            Some(ClientResult::Value(Some(value))) if value == VALUES[1].as_bytes() => Ok(false),
            other => Err(self.lost_its_shape(&format!("the new route's first read got {other:?}"))),
        }
    }

    /// The ranges in which a node proposed the write of the client with the old route, with the
    /// node.
    #[must_use]
    pub fn took_the_stale_write(&self) -> Vec<(u64, u64)> {
        self.proposed(STALE)
    }

    /// The ranges in which a node proposed a write of the client `of`, with the node, each time.
    fn proposed(&self, of: u64) -> Vec<(u64, u64)> {
        let proposed = self.records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftProposed {
                server,
                range,
                client,
                ..
            } if client == of => Some((range, server)),
            _ => None,
        });
        proposed.collect()
    }

    /// That node 4 has both halves at work and not only on its disk. It names the two to the
    /// client with the old route, whose first refusal is node 4's own and carries them, and it
    /// alone proposes what the client with the new routes writes, in each half.
    ///
    /// # Errors
    ///
    /// What it was instead.
    pub fn node_4_serves(&self) -> Result<(), String> {
        let halves = BTreeSet::from([PARENT, self.window()?.right]);
        let refused = self.records.iter().find_map(|record| match &record.event {
            TraceEvent::ClientMismatch {
                client: STALE,
                seq,
                descriptors,
            } => {
                let told = descriptors.iter().map(|(range, ..)| *range);
                Some((*seq, told.collect::<BTreeSet<_>>()))
            }
            _ => None,
        });
        let told = refused.as_ref().map(|(_, told)| told);
        if told != Some(&halves) {
            return Err(self.lost_its_shape(&format!("the old route was told of {told:?}")));
        }
        let first = refused.as_ref().map(|(seq, _)| seq);
        let by_node_4 = self.records.iter().any(|record| match &record.event {
            TraceEvent::RangeMismatchSent {
                client: STALE, seq, ..
            } => on_victim(record) && Some(seq) == first,
            _ => false,
        });
        if !by_node_4 {
            return Err(self.lost_its_shape("the old route was refused by another node"));
        }
        let served: BTreeSet<_> = self.proposed(FRESH).into_iter().collect();
        if served != halves.iter().map(|half| (*half, VICTIM)).collect() {
            return Err(self.lost_its_shape(&format!("the new routes' writes went to {served:?}")));
        }
        Ok(())
    }

    /// That the client with the new routes read what was written before the split in both halves,
    /// and then its own writes.
    ///
    /// # Errors
    ///
    /// What it was answered.
    pub fn both_halves_serve(&self) -> Result<(), String> {
        let history = self.history();
        let asked = history.ops.iter().filter(|op| op.process == FRESH).skip(1);
        let answers: Vec<_> = asked.map(|op: &Op| op.result.clone()).collect();
        let read = |value: &'static str| {
            Some(ClientResult::Value(Some(Bytes::from_static(
                value.as_bytes(),
            ))))
        };
        let (old, new, done) = (read(VALUES[0]), read(VALUES[2]), Some(ClientResult::Done));
        let expected = [&old, &old, &done, &new, &done, &new];
        if answers.iter().eq(expected) {
            return Ok(());
        }
        Err(self.lost_its_shape(&format!("both halves answered {answers:?}")))
    }

    /// `range` as node 4 stated it last among the records at `places`.
    fn stated(&self, range: u64, places: Range<usize>) -> Result<Stated, String> {
        let mut last = self.records[places]
            .iter()
            .rev()
            .filter(|record| on_victim(record));
        last.find_map(|record| match &record.event {
            TraceEvent::RangeDescriptor {
                range: of,
                applied,
                generation,
                voters,
                start,
                end,
                ..
            } if *of == range => {
                let span = (start.clone(), end.clone());
                Some((*applied, *generation, voters.clone(), span))
            }
            _ => None,
        })
        .ok_or_else(|| self.lost_its_shape(&format!("node 4 stated no range {range}")))
    }

    /// The place of the first record from `from` on that `is`.
    fn first(
        &self,
        from: usize,
        what: &str,
        is: impl Fn(&TraceRecord) -> bool,
    ) -> Result<usize, String> {
        let found = self.records[from..].iter().position(is);
        found
            .map(|at| from + at)
            .ok_or_else(|| self.lost_its_shape(what))
    }

    fn lost_its_shape(&self, what: &str) -> String {
        format!("seed {}: {what}", self.seed)
    }
}

/// What the meta range says of the range that `key` is in.
fn lookup(cluster: &mut Cluster, key: &'static str) -> RangeDescriptor {
    let seed = cluster.sim.seed();
    let key = Bytes::from_static(key.as_bytes());
    match cluster.call(META_RANGE, Command::Lookup { key }) {
        Reply::Outcome(Outcome::Value(Some(bytes))) => RangeDescriptor::decode(bytes)
            .unwrap_or_else(|why| panic!("seed {seed}: meta's record: {why}")),
        other => panic!("seed {seed}: meta found no range: {other:?}"),
    }
}

/// Asks for `range`'s lead to go to `to`, and waits for it.
pub(super) fn give_the_lead(cluster: &mut Cluster, range: u64, to: u64) {
    let seed = cluster.sim.seed();
    let answer = cluster.call(range, Command::Transfer { to });
    cluster.sim.run_for(SETTLE);
    let leads = leader_of_range(&cluster.sim, range);
    assert_eq!(
        (answer, leads),
        (Reply::Outcome(Outcome::Done), to),
        "seed {seed}: range {range}'s lead did not go to node {to}"
    );
}

/// Nodes 1 to 4 with `variants`, and P moved from node 1 to node 4. P as the meta range has it
/// then.
pub(super) fn moved_cluster(seed: u64, variants: RangeVariants) -> (Cluster, RangeDescriptor) {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=NODES).map(|id| server_config(id, variants));
    let mut cluster = Cluster::with_sim(simulation, configs, start);
    let address = server_addr(VICTIM);
    assert_eq!(
        cluster.call(ROOT_RANGE, add(VICTIM, address)),
        Reply::Outcome(Outcome::Value(Some(Bytes::from(address.to_string())))),
        "seed {seed}: node 4 was not registered"
    );
    if leader_of_range(&cluster.sim, PARENT) == LEAVES {
        give_the_lead(&mut cluster, PARENT, 2);
    }
    let initial = lookup(&mut cluster, LEFT_KEY);
    let attempt = start_move(&mut cluster, initial, LEAVES, VICTIM);
    let give_up = cluster.sim.now() + STEP;
    while lock(&attempt).is_none() && cluster.sim.now() < give_up {
        cluster.sim.run_for(CLIENT_SLICE);
    }
    assert_eq!(
        *lock(&attempt),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );
    let parent = lookup(&mut cluster, LEFT_KEY);
    (cluster, parent)
}

/// Runs a client of its own on `ops`, one after another, from what `routes` say, and each first
/// sent to the server beside it if one is named.
///
/// # Panics
///
/// An operation did not return in its budget. The message names the seed.
fn run_client(
    cluster: &mut Cluster,
    client: u64,
    routes: &[RangeDescriptor],
    ops: Vec<(ClientOp, Option<u64>)>,
) {
    let seed = cluster.sim.seed();
    let mut cache = Cache::new();
    for route in routes {
        cache.learn(route);
    }
    let shared: SharedClient = Arc::new(Mutex::new(ClientState {
        cache,
        who: Who {
            client,
            servers: VOTERS,
        },
        ..ClientState::default()
    }));
    let give_up = cluster.sim.now() + OPERATION_BUDGET * u32::try_from(ops.len()).expect("few");
    let ended = Arc::new(Mutex::new(None));
    let says = ended.clone();
    let at = cluster.sim.add_node();
    let env = cluster.sim.env(at);
    env.clone().spawn("client", async move {
        let run = async {
            let socket = env.net().bind(client_addr(client >> 32)).await;
            let socket = socket.map_err(|error| format!("no socket: {error}"))?;
            for (op, first) in ops {
                operate(&env, &socket, &shared, op, first).await?;
            }
            Ok::<(), String>(())
        };
        *lock(&says) = Some(run.await);
    });
    while lock(&ended).is_none() && cluster.sim.now() < give_up {
        cluster.sim.run_for(CLIENT_SLICE);
    }
    assert_eq!(
        lock(&ended).take(),
        Some(Ok(())),
        "seed {seed}: client {} did not end",
        client >> 32
    );
    cluster.sim.run_for(CLIENT_SLICE);
}

/// Crashes node 4 at the first sync of its log after its commit of the split that the operator
/// asks P's leader for, a vote's sync apart (`of_the_apply`), and starts it again. The number of
/// the operator's request.
fn crash_at_the_sync(cluster: &mut Cluster, seed: u64) -> u64 {
    let Fault::CrashSplitting { first, down } = Fault::drawn(seed);
    let (victim, config) = cluster.node(VICTIM);
    let leader = leader_of_range(&cluster.sim, PARENT);
    let mut seen = cluster.sim.trace_len();
    let split = Command::Split {
        key: Bytes::from_static(SPLIT_KEY.as_bytes()),
        right: 0,
    };
    let (seq, _) = cluster.send_at(PARENT, split, server_addr(leader));
    cluster.sim.run_for(first);
    let pace = (LOOK, STEP);
    let what = "P's leader did not propose the split";
    let asked = run_until(cluster, pace, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftProposed {
            range: PARENT, client: OPERATOR, seq: of, ..
        } if of == seq)
    });
    let TraceEvent::RaftProposed { index: at, .. } = cluster.sim.trace_from(asked)[0].event else {
        unreachable!("found by its event");
    };
    let what = "node 4 did not commit the split";
    let committed = run_until(cluster, pace, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftCommit {
            server: VICTIM, range: PARENT, index, ..
        } if index >= at)
    });
    let give_up = cluster.sim.now() + STEP;
    while of_the_apply(&cluster.sim.trace_from(committed + 1)).is_none() {
        assert!(
            cluster.sim.now() < give_up,
            "seed {seed}: node 4 synced nothing after its commit of the split"
        );
        cluster.sim.run_for(LOOK);
    }
    cluster.sim.crash(victim);
    cluster.sim.run_for(down);
    cluster.sim.restart(victim);
    start(&cluster.sim, victim, config);
    seq
}

/// Shape (iii) on one seed: P moved onto nodes 2 to 4, split at [`SPLIT_KEY`], node 4 crashed at
/// its apply of the split and started again, and the clients.
///
/// # Panics
///
/// A step of the shape did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn crash_splitting(seed: u64, variants: RangeVariants) -> SplitCrash {
    let key = |key: &'static str| Bytes::from_static(key.as_bytes());
    let get = |of: &'static str| (ClientOp::Get { key: key(of) }, None);
    let put = |of: &'static str, value: usize| {
        let (key, value) = (key(of), key(VALUES[value]));
        ClientOp::Put { key, value }
    };
    let (mut cluster, parent) = moved_cluster(seed, variants);
    let before = [LEFT_KEY, RIGHT_KEY].map(|of| (put(of, 0), None));
    run_client(&mut cluster, EARLY, from_ref(&parent), before.into());
    cluster.sim.run_for(SETTLE);
    let seq = crash_at_the_sync(&mut cluster, seed);
    cluster.sim.run_for(SETTLE);
    if leader_of_range(&cluster.sim, PARENT) != VICTIM {
        give_the_lead(&mut cluster, PARENT, VICTIM);
    }
    let stale = vec![(put(STALE_KEY, 1), Some(VICTIM))];
    run_client(&mut cluster, STALE, &[parent], stale);
    let routes = [LEFT_KEY, RIGHT_KEY].map(|key| lookup(&mut cluster, key));
    // Node 4 serves the right half itself, where it came back with one.
    let right = routes[1].range.get();
    let back = cluster.sim.trace().into_iter().rev().find_map(|record| {
        let of_4 = on_victim(&record);
        match record.event {
            TraceEvent::RangesRestated { ranges, .. } if of_4 => Some(ranges),
            _ => None,
        }
    });
    if back.is_some_and(|ranges| ranges.contains(&right)) {
        give_the_lead(&mut cluster, right, VICTIM);
    }
    let mut fresh = vec![get(STALE_KEY), get(LEFT_KEY), get(RIGHT_KEY)];
    for half in [LEFT_KEY, RIGHT_KEY] {
        fresh.extend([(put(half, 2), None), get(half)]);
    }
    run_client(&mut cluster, FRESH, &routes, fresh);
    SplitCrash {
        seed,
        seq,
        records: cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What a run of shape (iii) must not lose: each part of [`SplitCrash::check`], and each thing
    //! that [`SplitCrash::window`], [`SplitCrash::recovered`], [`SplitCrash::lost`] and
    //! [`SplitCrash::both_halves_serve`] read off the trace.

    use ananke_env::NodeId;
    use ananke_shard::range_variant::RangeVariant;

    use super::*;
    use crate::raft::run_end::{STILL_WAITS, left_waiting};

    type Doctor = fn(&mut SplitCrash);

    fn correct() -> SplitCrash {
        crash_splitting(0, RangeVariants::correct())
    }

    fn in_two_batches() -> SplitCrash {
        let two = RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor]);
        crash_splitting(0, two)
    }

    /// Doctors `run`'s records one way at a time, and asks that `reading` fails each time in the
    /// words beside it. It names every change that it did not tell.
    fn each_is_told<T>(
        run: &SplitCrash,
        reading: fn(&SplitCrash) -> Result<T, String>,
        doctors: &[(Doctor, &str)],
    ) {
        assert!(reading(run).is_ok(), "seed 0 reads well as it is");
        let untold = doctors
            .iter()
            .enumerate()
            .filter_map(|(at, (doctor, words))| {
                let mut doctored = run.clone();
                doctor(&mut doctored);
                let said = reading(&doctored).err().unwrap_or_default();
                let told = said.starts_with(&format!("seed 0: {words}"));
                (!told).then(|| format!("change {at}, {words:?}: {said:?}"))
            });
        let untold: Vec<_> = untold.collect();
        assert!(untold.is_empty(), "not told: {untold:#?}");
    }

    /// The places among the records of the request for the split and of the crash.
    fn places(run: &SplitCrash) -> Range<usize> {
        run.window().expect("the run is of its shape").places
    }

    /// Node 4's last record at `places` whose event `is`.
    fn last_of_4(
        run: &mut SplitCrash,
        places: Range<usize>,
        is: impl Fn(&TraceEvent) -> bool,
    ) -> &mut TraceRecord {
        let mut last = run.records[places].iter_mut().rev();
        last.find(|record| on_victim(record) && is(&record.event))
            .expect("the run has one")
    }

    /// What node 4 stated of `range` last before the split was asked for, or, `again`, when it
    /// started after the crash.
    fn stated(run: &mut SplitCrash, right: bool, again: bool) -> &mut TraceEvent {
        let window = run.window().expect("the run is of its shape");
        let range = if right { window.right } else { PARENT };
        let places = if again {
            window.places.end..run.back_at(&window).expect("node 4 started again")
        } else {
            0..window.places.start
        };
        &mut last_of_4(
            run,
            places,
            |event| matches!(event, TraceEvent::RangeDescriptor { range: of, .. } if *of == range),
        )
        .event
    }

    /// Drops node 4's records whose event `is`.
    fn drop_of_4(run: &mut SplitCrash, is: fn(&TraceEvent) -> bool) {
        run.records
            .retain(|record| !(on_victim(record) && is(&record.event)));
    }

    fn is_sync(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::WalSynced { .. })
    }

    fn is_crash(record: &TraceRecord) -> bool {
        matches!(record.event, TraceEvent::NodeCrashed { .. })
    }

    /// The last entry that node 4 had applied in P before the record at `asked`.
    fn applied_before(run: &mut SplitCrash, asked: usize) -> &mut TraceRecord {
        last_of_4(run, 0..asked, |event| {
            matches!(event, TraceEvent::RaftApply { range: PARENT, .. })
        })
    }

    /// The place among the records of the sync that node 4 crashed at.
    fn the_sync(run: &SplitCrash) -> usize {
        let mut window = places(run).rev();
        window
            .find(|at| on_victim(&run.records[*at]) && is_sync(&run.records[*at].event))
            .expect("the run has one")
    }

    /// The `nth` answer that `client` had.
    fn answer(run: &mut SplitCrash, client: u64, nth: usize) -> &mut TraceRecord {
        let mut answers = run.records.iter_mut().filter(|record| {
            matches!(record.event, TraceEvent::ClientReturn { client: of, .. } if of == client)
        });
        answers.nth(nth).expect("the client was answered")
    }

    fn answer_with(run: &mut SplitCrash, client: u64, nth: usize, with: ClientResult) {
        if let TraceEvent::ClientReturn { result, .. } = &mut answer(run, client, nth).event {
            *result = with;
        }
    }

    /// Seed 0's run passes. It fails with one more thing wrong in its records, which only its part
    /// of the verdict sees: a descriptor that still waits at the run's end, a second leader of a
    /// term, and a read that finds nothing of a write that was answered before it.
    #[test]
    fn a_crash_at_a_split_asks_both_layers_to_the_runs_end_and_the_clients_history() {
        let run = correct();
        assert_eq!(run.check(), Ok(()));
        let failing = |doctor: Doctor, words: &str| {
            let mut doctored = run.clone();
            doctor(&mut doctored);
            let why = doctored.check().expect_err(words);
            assert!(why.contains(words), "{why}");
        };
        failing(|run| run.records = left_waiting(&run.records), STILL_WAITS);
        failing(
            |run| {
                let led = run.records.iter().rev().find(|record| {
                    matches!(record.event, TraceEvent::RaftLeader { range: PARENT, .. })
                });
                let mut second = led.expect("P has a leader").clone();
                if let TraceEvent::RaftLeader { server, .. } = &mut second.event {
                    *server = *server % 4 + 1;
                }
                run.records.push(second);
            },
            "seed 0: election safety: ",
        );
        failing(
            |run| answer_with(run, FRESH, 0, ClientResult::Value(None)),
            "seed 0: linearizability: key \"k15\"",
        );
    }

    /// Each thing that the shape is made of is read off the trace, and a run whose records lack one
    /// says which.
    #[test]
    fn a_split_crash_that_lacks_a_part_of_its_shape_says_which() {
        let run = correct();
        let lacks: [(Doctor, &str); 14] = [
            (|run| run.seq += 1, "nobody proposed the split"),
            (
                |run| {
                    drop_of_4(run, |event| {
                        matches!(event, TraceEvent::RangeDescriptor { range: PARENT, .. })
                    });
                },
                "node 4 stated no range 2",
            ),
            (
                |run| {
                    if let TraceEvent::RangeDescriptor { voters, .. } = stated(run, false, false) {
                        voters[0] = LEAVES;
                    }
                },
                "node 4 held P with voters [1, 3, 4]",
            ),
            (
                |run| {
                    let asked = places(run).start;
                    let after = asked..run.records.len();
                    let created = last_of_4(run, after, |event| {
                        matches!(event, TraceEvent::RangeCreated { .. })
                    });
                    let created = created.clone();
                    run.records.insert(asked, created);
                },
                "node 4 held P with voters [2, 3, 4], or another range beside it",
            ),
            (
                |run| {
                    let asked = places(run).start;
                    if let TraceEvent::RaftApply { index, .. } =
                        &mut applied_before(run, asked).event
                    {
                        *index -= 1;
                    }
                },
                "node 4 had applied Some((",
            ),
            (
                |run| {
                    let asked = places(run).start;
                    applied_before(run, asked).at = run.records[asked].at;
                },
                "node 4 had applied Some((",
            ),
            (
                |run| {
                    drop_of_4(run, |event| {
                        matches!(event, TraceEvent::RaftCommit { range: PARENT, .. })
                    });
                },
                "node 4 did not commit the split",
            ),
            (
                |run| {
                    drop_of_4(run, |event| {
                        matches!(event, TraceEvent::RaftAppend { range: PARENT, .. })
                    });
                },
                "node 4 committed the split before it appended it",
            ),
            (
                |run| drop_of_4(run, is_sync),
                "node 4 synced nothing after its commit",
            ),
            (
                |run| run.records.retain(|record| !is_crash(record)),
                "node 4 did not crash",
            ),
            (
                |run| {
                    let crash = places(run).end;
                    run.records[crash].at += LOOK;
                },
                "node 4 crashed at",
            ),
            (
                |run| {
                    let sync = the_sync(run);
                    run.records.remove(sync);
                },
                "node 4 crashed at",
            ),
            (
                |run| {
                    let sync = the_sync(run);
                    if let TraceEvent::WalSynced { up_to, .. } = &mut run.records[sync].event {
                        *up_to += 1;
                    }
                },
                "node 4's log was synced up to",
            ),
            (
                |run| {
                    run.records
                        .retain(|record| !matches!(record.event, TraceEvent::RangeSplit { .. }));
                },
                "no node split P at k1 by the entry",
            ),
        ];
        each_is_told(&run, SplitCrash::window, &lacks);
    }

    /// A second sync before the crash is told, because the crash is then not at the first alone.
    #[test]
    fn a_second_sync_before_the_crash_is_told() {
        let mut run = correct();
        assert!(run.window().is_ok_and(|window| !window.again));
        let sync = the_sync(&run);
        run.records.insert(sync, run.records[sync].clone());
        if let TraceEvent::WalSynced { up_to, .. } = &mut run.records[sync + 1].event {
            *up_to += 1;
        }
        assert!(run.window().is_ok_and(|window| window.again));
    }

    /// On seed 1 node 4's placeholder of the right half votes between node 4's commit of the split
    /// and its apply. That sync is passed over for the promise that node 4 says at its instant:
    /// one of another node, or at another instant, tells nothing.
    // D-251
    // D-282: on seed 0 before it.
    #[test]
    fn a_votes_sync_before_the_apply_is_not_the_one_that_node_4_crashes_at() {
        let run = crash_splitting(1, RangeVariants::correct());
        let crash = places(&run).end;
        let split = run.window().expect("the run is of its shape").split;
        let committed = run.records.iter().position(|record| {
            matches!(record.event, TraceEvent::RaftCommit { server: VICTIM, range: PARENT, index, .. }
                if index >= split)
        });
        let after = committed.expect("node 4 committed the split") + 1;
        let window = &run.records[after..crash];
        let syncs =
            (0..window.len()).filter(|at| on_victim(&window[*at]) && is_sync(&window[*at].event));
        let syncs: Vec<_> = syncs.collect();
        assert_eq!(syncs.len(), 2, "a vote's sync and the apply's");
        assert_eq!(of_the_apply(window), Some(syncs[1]));
        let of_a_vote = |record: &TraceRecord| {
            on_victim(record)
                && matches!(
                    record.event,
                    TraceEvent::RangePromised { vote: Some(_), .. }
                )
        };
        let changes: [fn(&mut TraceRecord); 3] = [
            |record| record.at += Duration::from_nanos(1),
            |record| record.node = None,
            |record| {
                if let TraceEvent::RangePromised { vote, .. } = &mut record.event {
                    *vote = None;
                }
            },
        ];
        for change in changes {
            let mut told = window.to_vec();
            told.iter_mut()
                .filter(|record| of_a_vote(record))
                .for_each(change);
            assert_eq!(of_the_apply(&told), Some(syncs[0]));
        }
    }

    /// Node 4 came back with both halves, or with P as it was before the split. With one part of
    /// either changed in what it stated, it is neither.
    #[test]
    fn a_restart_that_lacks_a_part_of_both_halves_or_of_the_old_parent_is_neither() {
        const NEITHER: &str = "node 4 came back with ";
        fn change(run: &mut SplitCrash, right: bool, by: fn(&mut u64, &mut u64, &mut Vec<u64>)) {
            if let TraceEvent::RangeDescriptor {
                applied,
                generation,
                voters,
                ..
            } = stated(run, right, true)
            {
                by(applied, generation, voters);
            }
        }
        fn cut(run: &mut SplitCrash, right: bool, at: fn(&mut Bytes, &mut Bytes)) {
            if let TraceEvent::RangeDescriptor { start, end, .. } = stated(run, right, true) {
                at(start, end);
            }
        }
        fn held(run: &mut SplitCrash) -> &mut Vec<u64> {
            let window = run.window().expect("the run is of its shape");
            let back = run.back_at(&window).expect("node 4 started again");
            match &mut run.records[back].event {
                TraceEvent::RangesRestated { ranges, .. } => ranges,
                other => unreachable!("{other:?}"),
            }
        }
        let of_the_parent: [(Doctor, &str); 6] = [
            (
                |run| change(run, false, |applied, _, _| *applied -= 1),
                NEITHER,
            ),
            (|run| change(run, false, |_, at, _| *at -= 1), NEITHER),
            (
                |run| change(run, false, |_, _, voters| voters[0] = LEAVES),
                NEITHER,
            ),
            (
                |run| cut(run, false, |start, _| *start = user_key(b"k01")),
                NEITHER,
            ),
            (
                |run| cut(run, false, |_, end| *end = user_key(b"k01")),
                NEITHER,
            ),
            (
                |run| {
                    let crash = places(run).end;
                    run.records.truncate(crash + 1);
                },
                "node 4 did not start again",
            ),
        ];
        let of_the_right_half: [(Doctor, &str); 6] = [
            (|run| held(run).truncate(1), NEITHER),
            (
                |run| change(run, true, |applied, _, _| *applied -= 1),
                NEITHER,
            ),
            (|run| change(run, true, |_, at, _| *at -= 1), NEITHER),
            (
                |run| change(run, true, |_, _, voters| voters[0] = LEAVES),
                NEITHER,
            ),
            (
                |run| cut(run, true, |start, _| *start = user_key(b"k11")),
                NEITHER,
            ),
            (
                |run| cut(run, true, |_, end| *end = user_key(b"k11")),
                NEITHER,
            ),
        ];
        let run = correct();
        assert_eq!(run.recovered(), Ok(Recovered::BothHalves));
        each_is_told(&run, SplitCrash::recovered, &of_the_parent);
        each_is_told(&run, SplitCrash::recovered, &of_the_right_half);
        let run = in_two_batches();
        assert_eq!(run.recovered(), Ok(Recovered::ParentAsItWas));
        each_is_told(&run, SplitCrash::recovered, &of_the_parent);
        each_is_told(
            &run,
            SplitCrash::recovered,
            &[(|run| held(run).push(99), NEITHER)],
        );
    }

    /// The new route's read says whether the old route's write was lost only where the write was
    /// answered `Done` before the read of its key began, and the read found it or nothing.
    #[test]
    fn a_write_is_lost_only_where_a_read_after_its_answer_finds_nothing() {
        fn drop_client(run: &mut SplitCrash, of: u64) {
            run.records.retain(|record| {
                !matches!(record.event, TraceEvent::ClientInvoke { client, .. } if client == of)
            });
        }
        fn first_asked(run: &mut SplitCrash) -> &mut TraceRecord {
            let mut asked = run.records.iter_mut();
            asked
                .find(|record| {
                    matches!(record.event, TraceEvent::ClientInvoke { client: FRESH, .. })
                })
                .expect("the client asked")
        }
        let run = correct();
        assert_eq!(run.lost(), Ok(false));
        assert_eq!(in_two_batches().lost(), Ok(true));
        let unread: [(Doctor, &str); 6] = [
            (|run| drop_client(run, STALE), "a client did nothing"),
            (|run| drop_client(run, FRESH), "a client did nothing"),
            (
                |run| answer_with(run, STALE, 0, ClientResult::Swapped(true)),
                "Op {",
            ),
            (
                |run| {
                    if let TraceEvent::ClientInvoke { op, .. } = &mut first_asked(run).event {
                        let key = Bytes::from_static(LEFT_KEY.as_bytes());
                        *op = ClientOp::Get { key };
                    }
                },
                "Op {",
            ),
            (
                |run| {
                    let asked = first_asked(run).at;
                    answer(run, STALE, 0).at = asked;
                },
                "Op {",
            ),
            (
                |run| {
                    let third = Bytes::from_static(VALUES[2].as_bytes());
                    answer_with(run, FRESH, 0, ClientResult::Value(Some(third)));
                },
                "the new route's first read got",
            ),
        ];
        each_is_told(&run, SplitCrash::lost, &unread);
    }

    /// Each of the six answers that the client with the new routes has after its first read is
    /// asked for.
    #[test]
    fn a_half_that_answers_one_thing_wrong_does_not_serve() {
        let run = correct();
        assert_eq!(run.both_halves_serve(), Ok(()));
        let unasked = (1..=6).filter(|nth| {
            let mut doctored = run.clone();
            answer_with(&mut doctored, FRESH, *nth, ClientResult::Swapped(true));
            doctored.both_halves_serve().is_ok()
        });
        assert_eq!(unasked.collect::<Vec<usize>>(), [0; 0]);
    }

    /// Node 4 serves both halves only where it named the two to the client with the old route, in a
    /// refusal of its own, and proposed the new routes' writes itself, in each half.
    #[test]
    fn a_half_that_another_node_serves_is_not_node_4s() {
        fn refusal(run: &mut SplitCrash) -> &mut TraceEvent {
            let mut events = run.records.iter_mut().map(|record| &mut record.event);
            events
                .find(|event| matches!(event, TraceEvent::ClientMismatch { client: STALE, .. }))
                .expect("node 4 refused the old route")
        }
        fn right_write(run: &mut SplitCrash) -> &mut TraceEvent {
            let right = run.window().expect("the run is of its shape").right;
            let mut events = run.records.iter_mut().map(|record| &mut record.event);
            events
                .find(|event| {
                    matches!(event, TraceEvent::RaftProposed { client: FRESH, range, .. }
                        if *range == right)
                })
                .expect("the right half took a write")
        }
        let elsewhere: [(Doctor, &str); 5] = [
            (
                |run| {
                    if let TraceEvent::ClientMismatch { descriptors, .. } = refusal(run) {
                        descriptors.truncate(1);
                    }
                },
                "the old route was told of",
            ),
            (
                |run| {
                    for record in &mut run.records {
                        if let TraceEvent::RangeMismatchSent { client: STALE, .. } = record.event {
                            record.node = Some(NodeId::new(2));
                        }
                    }
                },
                "the old route was refused by another node",
            ),
            (
                |run| {
                    if let TraceEvent::ClientMismatch { client, .. } = refusal(run) {
                        *client = FRESH;
                    }
                },
                "the old route was told of",
            ),
            (
                |run| {
                    if let TraceEvent::RaftProposed { server, .. } = right_write(run) {
                        *server = 2;
                    }
                },
                "the new routes' writes went to",
            ),
            (
                |run| {
                    if let TraceEvent::RaftProposed { client, .. } = right_write(run) {
                        *client = STALE;
                    }
                },
                "the new routes' writes went to",
            ),
        ];
        each_is_told(&correct(), SplitCrash::node_4_serves, &elsewhere);
    }
}

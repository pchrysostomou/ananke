//! **Shape (iii) of the directed splits** (SHARD.md §10), a crash at a split's apply. P moves from
//! node 1 to node 4 first, so node 4 holds a replica of P and of no other range, and its log is
//! written for P alone. The writes to P stop, and P splits. [`Fault::CrashSplitting`] crashes
//! node 4 at the first sync of its log after its commit of the split, and node 4 starts again on
//! the disk that is left. That sync is the split's apply: one batch with P's applied index, both
//! halves' descriptors and R's Raft state (SHARD.md §5).
//!
//! **Three clients.** The first writes a key of each half before the split. Once node 4 is back it
//! is given P's lead. The second client still has the route from before the split, P at node 4,
//! and writes [`STALE_KEY`], a key of the right half. When it has its answer the third starts,
//! with the routes that the meta range gives now. It reads that key and the first client's two,
//! and then writes and reads both halves.
//!
//! **What is asserted per seed** ([`SplitCrash::window`]): node 4 held P with voters 2 to 4 and
//! nothing else, and had applied every entry before the split a heartbeat before it was asked for;
//! its log had the split's entry before it committed it; the crash came within [`LOOK`] of the
//! first sync after that commit; and the sync covered one record, the one after its last. That
//! this record was the split's apply shows at the restart: P is stated with the split applied
//! ([`SplitCrash::recovered`]). [`SplitCrash::check`] is the verdict, every check of the whole
//! run, and [`SplitCrash::lost`] says whether the third client missed the second one's write.
// D-179
// D-181: the clients, and the state that `SplitNotAtomicWithDescriptor` leaves.

use std::ops::Range;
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
const STEP: Duration = Duration::from_secs(3);
/// How long the cluster runs once node 4 is back, and again once it was given P's lead.
const SETTLE: Duration = Duration::from_secs(1);
/// The number under which the fixture's operator asks ([`Cluster::send_at`]).
const OPERATOR: u64 = 80;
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
pub struct SplitCrash {
    /// The seed.
    pub seed: u64,
    /// The number of the operator's request for the split.
    seq: u64,
    /// The records, from the first start to the last client's last answer.
    pub records: Vec<TraceRecord>,
}

/// What a run's window held, once its shape is read off the trace.
#[derive(Clone, Copy, Debug)]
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

impl SplitCrash {
    /// Every check of the run: those of a run that moves a replica, to its end
    /// ([`HeldMove::check`](crate::r#move::HeldMove::check)), and that the clients' history has
    /// an order.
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
        // The first sync after the commit, of the one record after the last, and the crash.
        let synced = |record: &TraceRecord| match record.event {
            TraceEvent::WalSynced { up_to, .. } if on_victim(record) => Some(up_to),
            _ => None,
        };
        let sync = self.first(
            committed,
            "node 4 synced nothing after its commit",
            |record| synced(record).is_some(),
        )?;
        let crash = self.first(committed, "node 4 did not crash", |record| {
            matches!(record.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == VICTIM)
        })?;
        let (at, crashed) = (self.records[sync].at, self.records[crash].at);
        if crash < sync || crashed.duration_since(at) > LOOK {
            return Err(self.lost_its_shape(&format!(
                "node 4 crashed at {crashed:?}, and its first sync after the commit was at {at:?}"
            )));
        }
        let last = self.records[..committed].iter().rev().find_map(synced);
        let first = synced(&self.records[sync]);
        if first != last.map(|up_to| up_to + 1) {
            return Err(self.lost_its_shape(&format!(
                "node 4's log was synced up to {last:?} before the commit and to {first:?} by the \
                 first sync after it"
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
        let took = self.records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftProposed {
                server,
                range,
                client: STALE,
                ..
            } => Some((range, server)),
            _ => None,
        });
        took.collect()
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

/// Asks for P's lead to go to `to`, and waits for it.
fn give_the_lead(cluster: &mut Cluster, to: u64) {
    let seed = cluster.sim.seed();
    let answer = cluster.call(PARENT, Command::Transfer { to });
    cluster.sim.run_for(SETTLE);
    let leads = leader_of_range(&cluster.sim, PARENT);
    assert_eq!(
        (answer, leads),
        (Reply::Outcome(Outcome::Done), to),
        "seed {seed}: P's lead did not go to node {to}"
    );
}

/// Nodes 1 to 4 with `variants`, and P moved from node 1 to node 4. P as the meta range has it
/// then.
fn moved_cluster(seed: u64, variants: RangeVariants) -> (Cluster, RangeDescriptor) {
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
        give_the_lead(&mut cluster, 2);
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
/// asks P's leader for, and starts it again. The number of the operator's request.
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
    seen = committed + 1;
    let what = "node 4 synced nothing after its commit of the split";
    run_until(cluster, pace, &mut seen, what, |record| {
        on_victim(record) && matches!(record.event, TraceEvent::WalSynced { .. })
    });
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
    run_client(&mut cluster, EARLY, &[parent.clone()], before.into());
    cluster.sim.run_for(SETTLE);
    let seq = crash_at_the_sync(&mut cluster, seed);
    cluster.sim.run_for(SETTLE);
    if leader_of_range(&cluster.sim, PARENT) != VICTIM {
        give_the_lead(&mut cluster, VICTIM);
    }
    let stale = vec![(put(STALE_KEY, 1), Some(VICTIM))];
    run_client(&mut cluster, STALE, &[parent], stale);
    let routes = [LEFT_KEY, RIGHT_KEY].map(|key| lookup(&mut cluster, key));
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

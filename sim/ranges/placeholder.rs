//! Placeholders whose node holds no route to their leader (SHARD.md §5, Q22; D-180).
//!
//! Five nodes. Configuration names the three bootstrap nodes to every node and nobody
//! else, so nodes 4 and 5, which range 0 registers, reach each other only by the address
//! each looks up there (§2, Q8; D-159), or that a configuration on the node carries (§7;
//! D-223). A restart forgets the first kind. Node 4 leads the ranges these runs are about.
//! Node 5 comes back with no route to it while range 0 cannot answer:
//!
//! - [`cut`]: node 5 is cut off from every replica of range 0. One range makes it a learner
//!   there, so it holds a placeholder of it. Of another it holds a replica whose configuration
//!   is from before node 4 voted there.
//! - [`lost_voter`]: range 0 has no leader, and node 5 has lost the store it was a voter
//!   with. Clients read at the leader, whose other follower is quarantined (D-129).
//! - [`three_streams`]: the same outage and loss at a receive cap of two. Two ranges are led
//!   by node 4 and a third by a bootstrap node, which node 5 has a route to. Node 4 is no
//!   voter of the third.
//!
//! In [`cut`] and [`three_streams`] a configuration that node 5 has or is fed may name node 4
//! all the same. Those runs ([`Arm::Named`], [`Third::NamesTheLeader`]) show the route that
//! this gives.
//!
//! No message is lost at random, as in `reseed::run_unconfirmable_reads` and for its reason:
//! each state is built on every seed, and what does not arrive was cut or was never sent.
//! Duplicates, delays, reordering and the disk's latency stay.
// D-180

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RangeCause, StartOver, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::Variant;
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_raft::store::mark_store_lost;
use ananke_raft::types::Payload;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use bytes::Bytes;

use super::fixture::{self, Cluster};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::collection::{least_silence, silence};
use crate::raft::{self, TICK, messages_of, server_addr};
use crate::reseed::{self, ReadersHeard};

/// The node that leads the ranges these runs are about. It joined, so no configuration
/// names it.
pub const LEADER: u64 = 4;
/// The node whose placeholders the runs are about. It joined too.
pub const HOLDER: u64 = 5;

/// The bootstrap nodes' snapshot threshold: few enough entries for [`WRITES`] to pass, so
/// that nodes 4 and 5 join by a snapshot. Theirs is not reached here. Node 4 then compacts
/// nothing past a silent follower (D-037), and opens a stream only where an answer asks.
const SNAPSHOT_THRESHOLD: u64 = 4;
/// The writes that take a range past [`SNAPSHOT_THRESHOLD`].
const WRITES: u8 = 8;
/// The voters that [`Run::place`] takes on: nodes 4 and 5.
// D-216
pub(super) const PLACED: usize = 2;
/// The longest a run waits for one step of its setup.
const BUDGET: Duration = Duration::from_secs(8);
/// The slice a run advances by while it waits.
const SLICE: Duration = Duration::from_millis(5);
/// How long a transfer has before the lead is asked for again: several elections.
const TRANSFER: Duration = Duration::from_millis(500);

/// Starts `node` on `config`. A node that fails stops and says so in the trace, where
/// [`sound`] reads it.
fn start(sim: &Sim, node: NodeId, config: ServerConfig) {
    let env = sim.env(node);
    env.clone().spawn("node", async move {
        let _ = ananke_shard::server::run(env, config).await;
    });
}

/// The nodes, driven step by step. A step that does not come about ends the run with an error
/// naming the seed. `super::held` and `super::left` drive their runs with it too.
pub(super) struct Run {
    seed: u64,
    pub(super) cluster: Cluster,
    /// The right half [`split`](Self::split) made, and its first key.
    // D-214
    right: Option<(u64, &'static str)>,
}

impl Run {
    /// The five nodes up, and nodes 4 and 5 registered.
    fn new(seed: u64) -> Result<Self, String> {
        Self::fed_by_snapshots(seed, HOLDER, RangeVariants::correct())
    }

    /// Nodes 1 to `last` up under `ranges`, those that are no bootstrap nodes registered, and
    /// the snapshot threshold of these runs.
    // D-223
    pub(super) fn fed_by_snapshots(
        seed: u64,
        last: u64,
        ranges: RangeVariants,
    ) -> Result<Self, String> {
        Self::fed_and_naming(seed, last, ranges, &[])
    }

    /// The same, where the bootstrap nodes' own files name `named` too, and nobody else's do.
    // D-223
    pub(super) fn fed_and_naming(
        seed: u64,
        last: u64,
        ranges: RangeVariants,
        named: &[u64],
    ) -> Result<Self, String> {
        Self::of(seed, last, |config| {
            config.range_variants = ranges;
            if config.id.0 <= NODES {
                config.raft.snapshot_threshold = SNAPSHOT_THRESHOLD;
                let named = named.iter().map(|&id| (ServerId(id), server_addr(id)));
                config.servers.extend(named);
            }
        })
    }

    /// Nodes 1 to `last` up, each on its configuration as `tune` leaves it, and those that
    /// are no bootstrap nodes registered.
    // D-214
    pub(super) fn of(
        seed: u64,
        last: u64,
        tune: impl Fn(&mut ServerConfig),
    ) -> Result<Self, String> {
        let mut sim = reseed::config(seed);
        sim.net.p_drop = 0.0;
        let configs = (1..=last).map(|id| {
            let mut config = fixture::config(id);
            tune(&mut config);
            config
        });
        let cluster = Cluster::with_sim(sim, configs, start);
        let mut run = Self {
            seed,
            cluster,
            right: None,
        };
        for id in NODES + 1..=last {
            run.done(ROOT_RANGE, fixture::add(id, server_addr(id)))?;
        }
        Ok(run)
    }

    pub(super) fn not_built<T>(&self, what: impl Display) -> Result<T, String> {
        Err(format!("seed {}: the run was not built: {what}", self.seed))
    }

    pub(super) fn sim(&mut self) -> &mut Sim {
        &mut self.cluster.sim
    }

    pub(super) fn node(&self, id: u64) -> NodeId {
        self.cluster.nodes[usize::try_from(id - 1).expect("small")].0
    }

    /// Runs on until a record from `from` on satisfies `seen`, and returns where it is.
    pub(super) fn until(
        &mut self,
        from: usize,
        what: &str,
        seen: impl FnMut(&TraceRecord) -> bool,
    ) -> Result<usize, String> {
        self.until_by(SLICE, from, what, seen)
    }

    /// [`until`](Self::until), which looks at the trace every `slice`.
    pub(super) fn until_by(
        &mut self,
        slice: Duration,
        from: usize,
        what: &str,
        mut seen: impl FnMut(&TraceRecord) -> bool,
    ) -> Result<usize, String> {
        let deadline = self.sim().now() + BUDGET;
        let mut scanned = from;
        loop {
            let records = self.sim().trace_from(scanned);
            if let Some(at) = records.iter().position(&mut seen) {
                return Ok(scanned + at);
            }
            scanned += records.len();
            if self.sim().now() >= deadline {
                return self.not_built(format!("{what}, in {BUDGET:?}"));
            }
            self.sim().run_for(slice);
        }
    }

    /// Has `range`'s leader carry out `command`, and returns where the trace stood when it
    /// was asked.
    pub(super) fn done(&mut self, range: u64, command: Command) -> Result<usize, String> {
        let from = self.sim().trace_len();
        let target = server_addr(raft::leader_of_range(&self.cluster.sim, range));
        let (_, answer) = self.cluster.send_at(range, command.clone(), target);
        let deadline = self.sim().now() + BUDGET;
        loop {
            self.sim().run_for(SLICE);
            let reply = answer.lock().expect("the operator's answer").take();
            match reply {
                Some(Reply::Outcome(Outcome::Done | Outcome::Value(Some(_)))) => return Ok(from),
                Some(other) => {
                    return self.not_built(format!("{command:?} of {range} answered {other:?}"));
                }
                None if self.sim().now() >= deadline => {
                    return self.not_built(format!("{command:?} of {range} answered nothing"));
                }
                None => {}
            }
        }
    }

    /// Writes the first key of `range` `times` over. One write is answered once its leader
    /// has applied an entry of its own term and all before it, which a change and a
    /// transfer wait for.
    pub(super) fn write(&mut self, range: u64, times: u8) -> Result<(), String> {
        let key = match self.right {
            Some((right, key)) if right == range => Bytes::from(key),
            _ => Bytes::from(format!("k{}", (range - FIRST_RANGE) * 2)),
        };
        for value in 0..times {
            let (key, value) = (key.clone(), Bytes::from(vec![value]));
            self.done(range, Command::Put { key, value })?;
        }
        Ok(())
    }

    /// Splits `range` at `key`. Returns the right half's id and the split's index, once each of
    /// `voters` has applied the split and the right half has a leader.
    // D-214
    pub(super) fn split(
        &mut self,
        range: u64,
        key: &'static str,
        voters: [u64; 3],
    ) -> Result<(u64, u64), String> {
        self.write(range, 1)?;
        let split = Command::Split {
            key: Bytes::from(key),
            right: 0,
        };
        let from = self.done(range, split)?;
        let mut waits = BTreeSet::from(voters);
        let mut made = (0, 0);
        self.until(from, "a voter did not apply the split", |record| {
            if let TraceEvent::RangeSplit {
                range: of,
                right,
                index,
                ..
            } = record.event
                && of == range
            {
                made = (right, index);
                waits.retain(|voter| !on(record, *voter));
            }
            waits.is_empty()
        })?;
        self.until(from, "the right half elected no leader", |record| {
            matches!(record.event, TraceEvent::RaftLeader { range: of, .. } if of == made.0)
        })?;
        self.right = Some((made.0, key));
        Ok(made)
    }

    /// Changes `range`'s voters, and waits for its leader to be on them alone.
    pub(super) fn change(&mut self, range: u64, voters: [u64; 3]) -> Result<(), String> {
        self.write(range, 1)?;
        let leader = raft::leader_of_range(&self.cluster.sim, range);
        let wanted = BTreeSet::from(voters);
        let from = self.done(
            range,
            Command::Change {
                voters: voters.to_vec(),
            },
        )?;
        let what = format!("range {range} did not reach voters {voters:?}");
        self.until(from, &what, |record| {
            matches!(&record.event, TraceEvent::RaftConfig {
                server, range: of, old, joint: false, ..
            } if (*server, *of) == (leader, range)
                && old.iter().copied().collect::<BTreeSet<_>>() == wanted)
        })?;
        Ok(())
    }

    /// Writes [`WRITES`] more to `range`, and waits until its leader has compacted its log past
    /// the configuration in force. Whoever has to be fed then gets that configuration from a
    /// snapshot, and from no entry. Returns the configuration's index.
    // D-223
    pub(super) fn compact_past_the_change(&mut self, range: u64) -> Result<u64, String> {
        let leader = raft::leader_of_range(&self.cluster.sim, range);
        let Some(changed) = in_force(&self.sim().trace(), leader, range) else {
            return self.not_built(format!("range {range} has not changed its voters"));
        };
        let from = self.sim().trace_len();
        self.write(range, WRITES)?;
        self.until(
            from,
            "the log was not compacted past the change",
            |record| {
                matches!(record.event, TraceEvent::RaftCompacted { server, range: of, through }
                if (server, of) == (leader, range) && through >= changed)
            },
        )?;
        Ok(changed)
    }

    /// Has `server` lead `range`, and waits until each of its other voters has acknowledged
    /// its log: each then has a route to it, which range 0 gave where `server` joined.
    ///
    /// The lead is asked for again where a transfer did not hold. An old leader that learns
    /// of the new term from an answer, before the vote request reaches it, campaigns at its
    /// next tick, because its election timer ran through all of its own term. It may then
    /// lead again.
    pub(super) fn lead<const N: usize>(
        &mut self,
        range: u64,
        server: u64,
        voters: [u64; N],
    ) -> Result<(), String> {
        let deadline = self.sim().now() + BUDGET;
        let mut ask = self.sim().now();
        let mut read = 0;
        // Who has acknowledged `server`'s log since it was elected. `None` while another
        // server leads.
        let mut behind: Option<BTreeSet<u64>> = None;
        loop {
            let records = self.sim().trace_from(read);
            read += records.len();
            for record in &records {
                match record.event {
                    TraceEvent::RaftLeader {
                        server: elected,
                        range: of,
                        ..
                    } if of == range => {
                        behind = (elected == server).then(|| BTreeSet::from([server]));
                    }
                    TraceEvent::RaftMatchStarted {
                        range: of,
                        follower,
                        ..
                    } if of == range && on(record, server) => {
                        if let Some(behind) = &mut behind {
                            behind.insert(follower);
                        }
                    }
                    _ => {}
                }
            }
            let now = self.sim().now();
            match &behind {
                Some(behind) if voters.iter().all(|voter| behind.contains(voter)) => return Ok(()),
                _ if now >= deadline => {
                    return self.not_built(format!(
                        "server {server} leads range {range} with {behind:?} of {voters:?} \
                         behind it, after {BUDGET:?}"
                    ));
                }
                None if now >= ask => {
                    self.write(range, 1)?;
                    self.done(range, Command::Transfer { to: server })?;
                    ask = self.sim().now() + TRANSFER;
                }
                _ => {}
            }
            self.sim().run_for(SLICE);
        }
    }

    /// Moves `range` to bootstrap node `stay` and nodes 4 and 5, one voter at a time, each
    /// joiner fed a snapshot, and has `leader` lead it.
    pub(super) fn place(&mut self, range: u64, stay: u64, leader: u64) -> Result<(), String> {
        self.place_on(range, stay, [LEADER, HOLDER], leader)
    }

    /// [`place`](Self::place) for any two nodes that joined.
    // D-223
    fn place_on(
        &mut self,
        range: u64,
        stay: u64,
        joined: [u64; PLACED],
        leader: u64,
    ) -> Result<(), String> {
        let [first, second] = joined;
        self.write(range, WRITES)?;
        self.lead(range, stay, [1, 2, 3])?;
        self.change(range, [stay, stay % NODES + 1, first])?;
        self.change(range, [stay, first, second])?;
        self.lead(range, leader, [stay, first, second])
    }

    pub(super) fn crash(&mut self, id: u64) {
        let node = self.node(id);
        self.sim().crash(node);
    }

    /// Crashes every bootstrap node but `stay`, so that range 0 has no majority, elects
    /// nobody and answers no lookup.
    pub(super) fn root_outage(&mut self, stay: u64) {
        for id in (1..=NODES).filter(|id| *id != stay) {
            self.crash(id);
        }
    }

    /// Starts `id` again, on the configuration `change` leaves it, and returns where the
    /// trace stood. `lost` marks its store lost first: the node starts over on an empty one.
    pub(super) fn restart(
        &mut self,
        id: u64,
        lost: bool,
        change: impl FnOnce(&mut ServerConfig),
    ) -> usize {
        let (node, mut config) =
            self.cluster.nodes[usize::try_from(id - 1).expect("small")].clone();
        change(&mut config);
        let from = self.sim().trace_len();
        self.sim().restart(node);
        if !lost {
            start(&self.cluster.sim, node, config);
            return from;
        }
        let env = self.sim().env(node);
        env.clone().spawn("node", async move {
            mark_store_lost(&env, &config.engine.dir, "lost by the run")
                .await
                .expect("the mark is written");
            let _ = ananke_shard::server::run(env, config).await;
        });
        from
    }
}

/// The whole run under the checks every run of a node is read by: no server stopped, checks
/// 1 to 4 over the memberships the run goes through, the range layer's folds, every payload
/// well formed, and no vote after a loss. The runs place replicas, so check 15 is asked among
/// the folds.
///
/// Check 13 has to have compared the log of each voter that the run took on. Each run waits
/// for its changes to end, so it owes the same number on every seed: one for each voter that
/// a change adds, which `taken_on` counts. A check that compares nobody fails the run.
// D-168
// D-216: the voters that check 13 compared.
pub(super) fn sound(seed: u64, records: &[TraceRecord], taken_on: usize) -> Result<(), String> {
    let failed = records.iter().find_map(|record| match &record.event {
        TraceEvent::RaftServerFailed { server, reason } => Some((server, reason)),
        _ => None,
    });
    if let Some((server, reason)) = failed {
        return Err(format!("seed {seed}: server {server} stopped: {reason}"));
    }
    let raft = raft_checks(records);
    raft.verdict()
        .map_err(|violation| format!("seed {seed}: {violation}"))?;
    let voters = raft.incoming_judged().voters;
    if voters < taken_on {
        return Err(format!(
            "seed {seed}: check 13 compared the logs of {voters} incoming voters, and the run \
             took on {taken_on}"
        ));
    }
    ananke_shard::invariants::all_for_moves(records)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    raft::payload_is_well_formed(records, &raft::Cluster::Node.hosted())
        .map_err(|why| format!("seed {seed}: {why}"))?;
    // D-212
    ananke_raft::invariants::settled_once(crate::traced(records))
        .and_then(|()| ananke_raft::invariants::no_vote_after_a_loss(crate::traced(records)))
        .map_err(|why| format!("seed {seed}: {why}"))
}

/// The Raft checks of a run whose ranges change their voters, check 13 among them, folded over
/// `records`.
fn raft_checks(records: &[TraceRecord]) -> Checker {
    let checker = Checker::for_membership(
        usize::try_from(NODES).expect("small"),
        fixture::config(LEADER).raft.election_ticks.0,
    );
    crate::answers::judged(checker, records)
}

/// How often check 13 had an incoming voter to judge in a run of this module.
// D-216
#[must_use]
pub fn incoming(records: &[TraceRecord]) -> IncomingJudged {
    raft_checks(records).incoming_judged()
}

/// The term and the previous index of the append a placeholder rejects, if `message` is a
/// placeholder's rejection, the whole of it (SHARD.md §5, Q22). `rebuilt` says whether the
/// node's engine is one that a re-seed built: only there does the rejection carry the re-seeded
/// mark.
// D-212
fn rejected(message: &Message, rebuilt: bool) -> Option<(u64, u64)> {
    match *message {
        Message::AppendEntriesResponse {
            term,
            success: false,
            prev_index,
            match_index: 0,
            hint: 1,
            echo: 0,
            local: _,
            incarnation: 0,
            refused: true,
            reseeded,
        } if reseeded == rebuilt => Some((term, prev_index)),
        _ => None,
    }
}

/// Where node 5's replica of `range` was created by a snapshot, if it was.
fn installed(records: &[TraceRecord], range: u64) -> Option<usize> {
    records.iter().position(|record| {
        on(record, HOLDER)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == range)
    })
}

/// Where the configuration of `range` that `server` was on last is, which it was not joint on.
// D-223
fn in_force(records: &[TraceRecord], server: u64, range: u64) -> Option<u64> {
    records.iter().rev().find_map(|record| match record.event {
        TraceEvent::RaftConfig {
            server: by,
            range: of,
            index,
            joint: false,
            ..
        } if (by, of) == (server, range) => Some(index),
        _ => None,
    })
}

/// That a snapshot alone told server `to` the configuration of `range` that `leader` is on. From
/// `from` on `to` installed one that covers the entry of that configuration, and no append of
/// the range that reached it had a configuration in it.
// D-223
pub(super) fn told_by_a_snapshot_alone(
    records: &[TraceRecord],
    from: usize,
    (leader, to): (u64, u64),
    range: u64,
) -> Result<(), String> {
    let changed = in_force(records, leader, range);
    let covered = records[from..].iter().any(|record| {
        matches!(record.event, TraceEvent::RaftSnapshot {
            server, range: of, last_index, taken: false, ..
        } if (server, of) == (to, range) && changed.is_some_and(|at| last_index >= at))
    });
    if !covered {
        return Err(format!(
            "server {to} installed no snapshot of range {range} that covers the change at \
             {changed:?}"
        ));
    }
    let mut carrying = BTreeSet::new();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::MessageSent {
                id,
                to: target,
                payload,
                ..
            } if *target == server_addr(to) && brings_a_configuration(payload.bytes(), range) => {
                carrying.insert(*id);
            }
            TraceEvent::MessageDelivered { id, .. } if at >= from && carrying.contains(id) => {
                return Err(format!(
                    "an append brought server {to} a configuration of range {range}"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Whether an append of `range` in `payload` has an entry with a configuration.
// D-223
fn brings_a_configuration(payload: &Bytes, range: u64) -> bool {
    messages_of(&payload.clone().into())
        .iter()
        .any(|(of, message)| {
            *of == range
                && matches!(message, Message::AppendEntries { entries, .. }
                if entries.iter().any(|entry| matches!(entry.payload, Payload::Config(_))))
        })
}

/// Whether `record` is node `id`'s.
pub(super) fn on(record: &TraceRecord, id: u64) -> bool {
    record.node.is_some_and(|node| u64::from(node.get()) == id)
}

/// The range [`cut`] makes node 5 a learner of.
pub const JOINED: u64 = FIRST_RANGE;
/// The range [`cut`] leaves node 5 a replica of.
pub const HELD: u64 = FIRST_RANGE + 1;
/// How long node 5 is cut off from range 0: several times what a node with a route takes to
/// be fed the range in. The leader's patience with a server that says nothing is as long
/// (D-245), so under [`Arm::Dropped`] the cut lasts until it is over.
const CUT: Duration = Duration::from_secs(2);

/// Node 5 inside [`cut`]'s cut, and its leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    /// The correct node. It starts with no route to its leader, and answers it where the
    /// leader's requests came from (D-230).
    Correct,
    /// The correct node, and node 4 votes in [`HELD`] from before node 5's crash. So the
    /// configuration that node 5 starts with carries the address of its leader (D-223).
    Named,
    /// The correct node with its leader's address in its configuration: the control, a node
    /// that has a route.
    Configured,
    /// [`RangeVariant::UnroutedAnswerDropped`], the node before D-230. Of its answers without a
    /// route a placeholder's rejection alone goes back, as D-180 had it.
    Before,
    /// That and [`NodeVariant::PlaceholderRefusalDropped`], the node before D-180. Its leader
    /// hears nothing of it, and gives up the change that was to add it (D-245).
    Dropped,
    /// The same node, and a leader that never gives a change up
    /// ([`Variant::SilentServerHoldsTheChange`]), the leader before D-245.
    // D-245
    Awaited,
}

impl Arm {
    /// Whether node 5 has its leader's address from its start on.
    // D-223
    fn has_a_route(self) -> bool {
        matches!(self, Arm::Named | Arm::Configured)
    }

    /// Whether node 5 can answer its leader more than a placeholder's rejection inside the cut.
    // D-230
    fn answers(self) -> bool {
        self != Arm::Before && self.is_heard()
    }

    /// Whether node 5 can say anything to its leader inside the cut.
    fn is_heard(self) -> bool {
        !matches!(self, Arm::Dropped | Arm::Awaited)
    }

    /// Whether the leader gives up the change that was to add node 5 to [`JOINED`].
    // D-245
    fn gives_up(self) -> bool {
        self == Arm::Dropped
    }
}

/// One run of [`cut`].
#[derive(Clone, Debug)]
pub struct Cut {
    /// The seed.
    pub seed: u64,
    /// What node 5 was.
    pub arm: Arm,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The cut in the trace: from node 5's restart inside it to its heal.
    pub inside: Range<usize>,
}

/// What passed between node 5, its leader and range 0 while node 5 was cut off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    /// The leader's appends of [`JOINED`] that reached node 5.
    pub appends: usize,
    /// Node 5's rejections of them that left it, and those that reached the leader.
    pub rejections: usize,
    /// See `rejections`.
    pub received: usize,
    /// The streams of [`JOINED`] the leader opened to node 5, and their chunks that reached
    /// it.
    pub streams: usize,
    /// See `streams`.
    pub chunks: usize,
    /// Node 5's answers to those chunks that went back to where the chunks came from.
    // D-230
    pub chunks_returned: usize,
    /// The leader's appends of [`HELD`] that reached node 5.
    pub held_appends: usize,
    /// Acknowledgements of [`HELD`] that left node 5 for the leader.
    pub held_answers: usize,
    /// Node 5's answers to appends of [`HELD`] that went back to where the appends came from.
    // D-230
    pub held_returned: usize,
    /// Node 5's requests for its leader's address.
    pub lookups: usize,
    /// How long after the last answer that it had of node 5 for [`JOINED`], or after it accepted
    /// the change, the leader gave the change up. `None` where it did not.
    // D-245
    pub gave_up_after: Option<Duration>,
}

/// Node 5 back up while it is cut off from every bootstrap node, for `seed`.
///
/// Node 4 leads [`JOINED`], of which node 5 is no member, and [`HELD`], of which it is a
/// voter. Node 5 crashes, is cut off from nodes 1 to 3 and starts again, so it has forgotten
/// node 4's address and can ask nobody for it. The operator then has node 4 take node 5 into
/// [`JOINED`], and node 4's appends of both ranges reach it through the cut, which heals
/// after two seconds.
///
/// Under [`Arm::Dropped`] node 4 gives the change up at about that time, and the cut heals once
/// it has. The run then goes on for as long as the cut lasted, which is far longer than the other
/// arms need to be fed after it (D-245).
///
/// Node 4 comes into [`HELD`] while node 5 is down, so the configuration that node 5 has of it
/// does not name node 4. Under [`Arm::Named`] it comes in before the crash.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn cut(seed: u64, arm: Arm) -> Result<Cut, String> {
    let mut run = Run::of(seed, HOLDER, |config| {
        if config.id.0 <= NODES {
            config.raft.snapshot_threshold = SNAPSHOT_THRESHOLD;
        }
        if arm == Arm::Awaited {
            config.raft.variants = Variant::SilentServerHoldsTheChange.into();
        }
    })?;
    let stay = raft::leader_of_range(&run.cluster.sim, JOINED);
    run.write(JOINED, WRITES)?;
    let voters = [stay, stay % NODES + 1, LEADER];
    run.change(JOINED, voters)?;
    run.lead(JOINED, LEADER, voters)?;
    let held = raft::leader_of_range(&run.cluster.sim, HELD);
    if arm == Arm::Named {
        run.place(HELD, held, LEADER)?;
    } else {
        run.write(HELD, WRITES)?;
        run.lead(HELD, held, [1, 2, 3])?;
        run.change(HELD, [held, held % NODES + 1, HOLDER])?;
    }

    run.write(JOINED, 1)?;
    run.crash(HOLDER);
    if arm != Arm::Named {
        run.change(HELD, [held, LEADER, HOLDER])?;
        run.lead(HELD, LEADER, [held, LEADER])?;
    }
    let cut_off = run.node(HOLDER);
    let bootstrap: Vec<NodeId> = (1..=NODES).map(|id| run.node(id)).collect();
    run.sim().partition(&[cut_off], &bootstrap);
    let from = run.restart(HOLDER, false, |config| {
        if arm == Arm::Configured {
            config.servers.push((ServerId(LEADER), server_addr(LEADER)));
        }
        if !arm.answers() {
            config.range_variants = RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]);
        }
        if !arm.is_heard() {
            config.node = NodeVariants::of(&[NodeVariant::PlaceholderRefusalDropped]);
        }
    });
    let voters = vec![stay, LEADER, HOLDER];
    run.done(JOINED, Command::Change { voters })?;
    run.sim().run_for(CUT);
    if arm.gives_up() {
        run.until(from, "node 4 never gave the change up", |record| {
            matches!(
                record.event,
                TraceEvent::RaftChangeGivenUp { range: JOINED, .. }
            )
        })?;
    }
    let healed = run.sim().trace_len();
    run.sim().heal();
    if arm.gives_up() {
        run.sim().run_for(CUT);
    } else {
        run.until(from, "node 5 was never fed the range", |record| {
            installed(std::slice::from_ref(record), JOINED).is_some()
        })?;
        // Past the change the install lets through, so that its entries are in the checks.
        run.sim().run_for(Duration::from_millis(500));
    }
    Ok(Cut {
        seed,
        arm,
        records: run.sim().trace(),
        inside: from..healed,
    })
}

impl Cut {
    /// The run's verdict: sound as a whole, and node 5 what its arm says.
    ///
    /// The correct node starts without a route to its leader and answers it all the same: each
    /// answer goes back to where its request came from, until node 5 has a route. So the replica
    /// of [`HELD`] answers node 4's appends, the first one before anything can have brought it a
    /// route, and acknowledges them. The rejections of [`JOINED`] draw a stream, and node 5 is fed
    /// inside the cut, where range 0 answers nobody. It asks range 0 for the address, and sends
    /// node 4 no message of its own before it has one.
    ///
    /// The node before D-230 reaches its leader by no route until range 0's first answer reaches
    /// node 5, which is after the heal. All it sends its leader until then is a rejection of
    /// [`JOINED`] for an append it took from it. Its rejections draw a stream, which it leaves
    /// unanswered, and the snapshot installs only after the heal. The replica of [`HELD`]
    /// acknowledges nothing until then either. The node before D-180 sends nothing at all, and no
    /// stream is opened. Check 25 catches both, at an answer that node 5 dropped.
    ///
    /// The leader of the node before D-180 hears nothing of it. It gives the change up ten maximum
    /// election timeouts after it accepted it (D-245), and sends node 5 nothing of [`JOINED`]
    /// from there on, so node 5 is not fed after the heal either. The leader before D-245 waits
    /// for as long as it leads, and node 5 is fed once range 0 has answered it. No other arm has
    /// a change that is given up.
    ///
    /// The two arms with a route from the start send all of it over that route, are fed inside
    /// the cut, and ask range 0 for nothing.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Traffic, String> {
        let Self { seed, arm, .. } = *self;
        // Two in [`HELD`], and two more in [`JOINED`], by a change each. The change that is given
        // up takes nobody on.
        let voters = PLACED + 2 - usize::from(arm.gives_up());
        if arm.answers() {
            sound(seed, &self.records, voters)?;
        } else {
            dropped_an_answer(seed, &self.records, voters)?;
        }
        let mut wrong: Vec<String> = Vec::new();
        let created = installed(&self.records, JOINED);
        let fed_inside = created.is_some_and(|at| self.inside.contains(&at));
        if fed_inside != arm.answers() {
            wrong.push(format!(
                "node 5 was fed range {JOINED} inside the cut: {fed_inside}"
            ));
        }
        if created.is_some() == arm.gives_up() {
            wrong.push(format!(
                "node 5 was fed range {JOINED} in the end: {}",
                created.is_some()
            ));
        }
        let traffic = match self.traffic() {
            Ok(traffic) => traffic,
            Err(why) => {
                wrong.push(why);
                return Err(format!("seed {seed}, {arm:?}: {}", wrong.join("; ")));
            }
        };
        let Traffic {
            appends,
            rejections,
            received,
            streams,
            chunks,
            chunks_returned: _,
            held_appends,
            held_answers,
            held_returned,
            lookups,
            gave_up_after,
        } = traffic;
        let mut hold = |clause: bool, what: &str| {
            if !clause {
                wrong.push(what.to_owned());
            }
        };
        hold(
            appends > 0 && held_appends > 0,
            "the leader's appends did not reach node 5",
        );
        let routed = arm.has_a_route();
        hold(
            (lookups == 0) == routed,
            "node 5 asks for an address it was not given",
        );
        hold(
            (held_answers > 0) == arm.answers(),
            "a replica acknowledges its leader's appends",
        );
        hold(
            (held_returned > 0) == (arm == Arm::Correct),
            "a replica's answers go back where there is no route",
        );
        let heard = arm.is_heard();
        hold(
            (rejections > 0) == heard && (received > 0) == heard,
            "the leader hears the placeholder reject its appends",
        );
        hold(
            (streams > 0) == heard && (chunks > 0) == heard,
            "the rejection draws a stream",
        );
        hold(
            gave_up_after.is_some() == arm.gives_up(),
            "the leader gives up the change of a node that is silent",
        );
        if wrong.is_empty() {
            Ok(traffic)
        } else {
            wrong.push(format!("{traffic:?}"));
            Err(format!("seed {seed}, {arm:?}: {}", wrong.join("; ")))
        }
    }

    /// What the wire carried inside the cut, with every message node 5 sent its leader from
    /// its restart on held to the arm's rule:
    ///
    /// - each answer is to one request of its range that had reached node 5, and no request is
    ///   answered twice ([`answers`]);
    /// - until something can have brought node 5 a route, every message is such an answer and is
    ///   traced as one that goes back, at the time its frame left. The first that can is an
    ///   append with a configuration, or the end of a snapshot's file (D-223);
    /// - once node 5 has a route, by a configuration that names node 4 or by range 0's answer,
    ///   and at all times in the two arms that have one, nothing is sent back for want of it;
    /// - in the arms before D-230 every message is a placeholder's rejection until then.
    ///
    /// Of the leader it asks that a change of [`JOINED`] is given up once at the most, for node 5's
    /// silence, and that node 5 is sent nothing more of the range then (D-245).
    ///
    /// D-127's `Waiting` is held to none of it where it is not traced: the `net` task sends that
    /// one itself, to the chunk's sender, beside the answer that the chunk gets.
    fn traffic(&self) -> Result<Traffic, String> {
        let (leader, holder) = (server_addr(LEADER), server_addr(HOLDER));
        let mut traffic = Traffic::default();
        let mut frames = BTreeMap::new();
        let mut addresses = BTreeSet::new();
        let mut unanswered: Vec<(u64, Message)> = Vec::new();
        let mut returned: Vec<(Instant, Returned)> = Vec::new();
        let mut routed = self.arm.has_a_route().then(Instant::default);
        let mut may_have_a_route = routed.is_some();
        let mut heard = false;
        // The term in which the leader took the change that adds node 5, and since when it has
        // waited for a word of node 5.
        let mut waits: Option<(u64, Instant)> = None;
        for (i, record) in self.records.iter().enumerate() {
            // A frame may be sent before the restart and arrive after it.
            if let TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } = &record.event
                && (*from, *to) == (leader, holder)
            {
                let messages = messages_of(payload);
                if traffic.gave_up_after.is_some() && messages.iter().any(|(of, _)| *of == JOINED) {
                    return Err(format!(
                        "node 4 goes on with a change that it gave up: {record:?}"
                    ));
                }
                frames.insert(*id, messages);
            }
            if i < self.inside.start {
                continue;
            }
            let inside = usize::from(self.inside.contains(&i));
            if let Some((server, to, answer)) = went_back(&record.event) {
                if (server, to) != (HOLDER, LEADER) {
                    return Err(format!("an answer nobody here sends back: {record:?}"));
                }
                if routed.is_some_and(|since| record.at > since) {
                    return Err(format!("an answer sent back past a route: {record:?}"));
                }
                returned.push((record.at, answer));
            }
            match &record.event {
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } if (*from, *to) == (holder, leader) => {
                    let messages = messages_of(payload);
                    if messages.is_empty() {
                        return Err(format!("no Raft frame, from node 5 to node 4: {record:?}"));
                    }
                    for (range, message) in &messages {
                        // Node 5 has lost no store here, so its rejections carry no mark.
                        let rejection = rejected(message, false);
                        let answer = (*range, message.kind(), rejection);
                        let back = returned.iter().position(|b| *b == (record.at, answer));
                        if let Some(back) = back {
                            returned.remove(back);
                        } else if says_waiting(message) {
                            continue;
                        }
                        let back = back.is_some();
                        let request = unanswered
                            .iter()
                            .position(|(of, asked)| of == range && answers(asked, message));
                        if let Some(request) = request {
                            unanswered.swap_remove(request);
                        } else if !may_have_a_route || back || rejection.is_some() {
                            return Err(format!(
                                "node 5 sent node 4 a message of range {range} that answers \
                                 nothing: {message:?}"
                            ));
                        }
                        let before = !self.arm.answers() && routed.is_none();
                        if (!back && !may_have_a_route) || (before && rejection.is_none()) {
                            return Err(format!(
                                "node 5 sent node 4 a message of range {range} by no route: \
                                 {message:?}"
                            ));
                        }
                        traffic.rejections += inside * usize::from(rejection.is_some());
                        match message {
                            Message::AppendEntriesResponse { success, .. } if *range == HELD => {
                                traffic.held_answers += inside * usize::from(*success);
                                traffic.held_returned += inside * usize::from(back);
                            }
                            Message::InstallSnapshotResponse { .. } if *range == JOINED => {
                                traffic.chunks_returned += inside * usize::from(back);
                            }
                            _ => {}
                        }
                    }
                    frames.insert(*id, messages);
                }
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == holder && names_the_leader(payload.bytes()) => {
                    addresses.insert(*id);
                }
                TraceEvent::MessageSent { from, payload, .. }
                    if *from == holder && asks_for(payload.bytes(), LEADER) =>
                {
                    traffic.lookups += inside;
                }
                TraceEvent::MessageDelivered { id, .. } if addresses.contains(id) => {
                    routed.get_or_insert(record.at);
                    may_have_a_route = true;
                }
                TraceEvent::RaftConfig {
                    server: HOLDER,
                    old,
                    new,
                    ..
                } if old.iter().chain(new).any(|voter| *voter == LEADER) => {
                    routed.get_or_insert(record.at);
                    may_have_a_route = true;
                }
                TraceEvent::MessageDelivered { id, to, .. } if *to == holder => {
                    for (range, message) in frames.get(id).into_iter().flatten() {
                        match message {
                            Message::AppendEntries { entries, .. } => {
                                may_have_a_route |= entries
                                    .iter()
                                    .any(|entry| matches!(entry.payload, Payload::Config(_)));
                                match *range {
                                    JOINED => traffic.appends += inside,
                                    HELD => traffic.held_appends += inside,
                                    _ => {}
                                }
                            }
                            Message::InstallSnapshot { done, .. } => {
                                may_have_a_route |= *done;
                                traffic.chunks += inside * usize::from(*range == JOINED);
                            }
                            _ => {}
                        }
                        unanswered.push((*range, message.clone()));
                    }
                }
                TraceEvent::MessageDelivered { id, to, .. } if *to == leader => {
                    let messages = frames.get(id).into_iter().flatten();
                    let refusals = messages
                        .filter(|(_, m)| rejected(m, false).is_some())
                        .count();
                    traffic.received += inside * refusals;
                    heard |= refusals > 0;
                    let messages = frames.get(id).into_iter().flatten();
                    if messages.filter(|(range, _)| *range == JOINED).count() > 0 {
                        waits = waits.map(|(term, _)| (term, record.at));
                    }
                }
                // The network can bring the request twice. The leader accepts the second one too,
                // since it asks for what is under way, and has waited since the first.
                TraceEvent::RaftChangeAccepted {
                    range: JOINED,
                    voters,
                    term,
                    ..
                } if on(record, LEADER)
                    && voters.contains(&HOLDER)
                    && waits.is_none_or(|(of, _)| of != *term) =>
                {
                    waits = Some((*term, record.decided));
                }
                TraceEvent::RaftChangeGivenUp {
                    range: JOINED,
                    silent,
                    ..
                } => {
                    let (Some((_, since)), None, HOLDER, true) =
                        (waits, traffic.gave_up_after, *silent, on(record, LEADER))
                    else {
                        return Err(format!("a change that nobody waits for: {record:?}"));
                    };
                    // The clocks of these runs do not drift.
                    let after = record.decided.duration_since(since);
                    let least = least_silence(&self.records, record.node, since);
                    if after < least || after > silence() + TICK {
                        return Err(format!(
                            "node 4 gave the change up {after:?} after its last word of node 5, and \
                             {least:?} is the least"
                        ));
                    }
                    traffic.gave_up_after = Some(after);
                }
                TraceEvent::RaftSnapshotStreams {
                    server: LEADER,
                    range: JOINED,
                    to: HOLDER,
                    ..
                } => {
                    if !heard {
                        return Err("a stream opened before the leader heard node 5".to_owned());
                    }
                    traffic.streams += inside;
                }
                _ => {}
            }
        }
        if !returned.is_empty() {
            return Err(format!("traced, and in no frame: {returned:?}"));
        }
        Ok(traffic)
    }
}

/// An answer that went back to where its request came from: its range and its kind, and of a
/// placeholder's rejection the term and the previous index of the append that it rejects.
// D-230
type Returned = (u64, &'static str, Option<(u64, u64)>);

/// Which server sent which one what answer back, if `event` says that.
// D-230
fn went_back(event: &TraceEvent) -> Option<(u64, u64, Returned)> {
    match *event {
        TraceEvent::PlaceholderRefusalReturned {
            server,
            leader,
            range,
            term,
            prev_index,
        } => {
            let rejection = Some((term, prev_index));
            Some((
                server,
                leader,
                (range, "append-entries-response", rejection),
            ))
        }
        TraceEvent::AnswerReturned {
            server,
            range,
            to,
            kind,
        } => Some((server, to, (range, kind, None))),
        _ => None,
    }
}

/// Whether `message` answers `asked`, a request of the same range: it is of the answer's kind,
/// and an append's answer names the append's previous index and has no earlier term. A
/// placeholder has no term of its own, so its rejection has the append's.
// D-230
fn answers(asked: &Message, message: &Message) -> bool {
    match (asked, message) {
        (
            Message::AppendEntries {
                term: asked,
                prev_index: at,
                ..
            },
            Message::AppendEntriesResponse {
                term, prev_index, ..
            },
        ) => {
            let of_a_placeholder = rejected(message, false).is_some();
            at == prev_index && asked <= term && (asked == term || !of_a_placeholder)
        }
        (Message::PreVote { .. }, Message::PreVoteResponse { .. })
        | (Message::RequestVote { .. }, Message::RequestVoteResponse { .. })
        | (Message::InstallSnapshot { .. }, Message::InstallSnapshotResponse { .. }) => true,
        _ => false,
    }
}

/// Whether `message` tells a snapshot's sender to wait.
fn says_waiting(message: &Message) -> bool {
    matches!(
        message,
        Message::InstallSnapshotResponse {
            status: SnapshotStatus::Waiting,
            ..
        }
    )
}

/// What a run of a node that drops an answer for want of a route is caught at: check 25 is the
/// first check to fail, at an answer to node 4 that node 5 dropped. Its words.
///
/// # Errors
///
/// What [`sound`] said instead, with the seed.
// D-230
fn dropped_an_answer(seed: u64, records: &[TraceRecord], voters: usize) -> Result<String, String> {
    let dropped = format!("server {HOLDER} has no address of server {LEADER}, which asked it");
    match sound(seed, records, voters) {
        Err(why) if why.contains(&dropped) && why.contains("it dropped the answer") => Ok(why),
        other => Err(format!(
            "seed {seed}: check 25 did not come first: {other:?}"
        )),
    }
}

/// Whether `payload` is a request to range 0 for the address of node `of`.
pub(super) fn asks_for(payload: &Bytes, of: u64) -> bool {
    RangedRequest::decode(payload.clone()).is_ok_and(
        |asked| matches!(asked.request.command, Command::LookupNode { node } if node == of),
    )
}

/// Whether `payload` is range 0's answer to that request, with the address in it.
fn names_the_leader(payload: &Bytes) -> bool {
    RangedResponse::decode(payload.clone()).is_ok_and(|answer| {
        answer.range.get() == ROOT_RANGE
            && answer.response.seq == LEADER
            && matches!(answer.response.reply, Reply::Outcome(Outcome::Value(Some(ref address)))
                if *address == server_addr(LEADER).to_string())
    })
}

/// The range [`lost_voter`]'s clients read, which node 5 was a voter of.
pub const READ: u64 = reseed::READS_RANGE;
/// The readers, on the pace of `reseed::run_unconfirmable_reads`'s and for its reason: the
/// leader that keeps their reads passes its bound of 38 well inside [`READS_HOLD`].
const READERS: u64 = 2;
/// How long node 5 is down while the clients read: short, since a read waits on a silent
/// follower and the bound covers that much (D-076).
const DOWN: Duration = Duration::from_millis(300);
/// How long the leader is held with node 5 a placeholder and the clients reading.
const READS_HOLD: Duration = Duration::from_secs(4);
/// How long after the leader is told it can confirm nothing a read may still be confirmed: a
/// round already on its way.
const READS_SETTLED: Duration = Duration::from_millis(200);

/// One run of [`lost_voter`].
#[derive(Clone, Debug)]
pub struct LostVoter {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where node 5 starts again, its store lost.
    pub from: usize,
    /// Whether a write was still answered after the hold.
    pub committed: bool,
    /// Whether node 5 was the node before D-230.
    // D-230
    only_rejects: bool,
}

/// What [`lost_voter`]'s leader did with its clients' reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reads {
    /// From node 5's restart to its first rejection's arrival at the leader.
    pub heard_after: Duration,
    /// The reads it dropped at the step that took it.
    pub dropped: u64,
    /// The reads it refused from there on.
    pub refused: usize,
    /// The most reads it held registered at once.
    pub outstanding: u64,
    /// From node 5's restart to the install that fed it, and to the end of its loss (D-212).
    // D-230
    pub fed_after: Duration,
    /// See `fed_after`.
    // D-230
    pub settled_after: Duration,
    /// The longest that it counted node 5 able to confirm a read after that install.
    // D-230
    pub able_for: Duration,
}

/// A voter that loses its store while range 0 has no leader, for `seed`. Node 5 comes back
/// under `node` and `ranges`.
///
/// [`READ`]'s voters are one bootstrap node, node 4, which leads, and node 5. The bootstrap
/// node loses its store first, while range 0 still answers, and is re-seeded: quarantined,
/// it commits with node 4 once its loss is settled (D-212), and confirms no read (D-129). The
/// other two bootstrap nodes then
/// crash, and range 0 has no leader for the rest of the run. Node 5 loses its store last,
/// with clients reading at node 4. It comes back a placeholder, and nobody can give it
/// node 4's address. Whether a read can ever be confirmed is now node 5's to say.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn lost_voter(
    seed: u64,
    node: NodeVariants,
    ranges: RangeVariants,
) -> Result<LostVoter, String> {
    let mut run = Run::new(seed)?;
    let stay = raft::leader_of_range(&run.cluster.sim, READ);
    run.place(READ, stay, LEADER)?;

    run.crash(stay);
    let from = run.restart(stay, true, |_| {});
    let what = "the bootstrap voter's re-seed never counted";
    run.until(from, what, |record| {
        on(record, LEADER)
            && matches!(record.event, TraceEvent::RaftMatchStarted { range: READ, follower, .. }
                if follower == stay)
    })?;
    // D-212: it counts once its leader has committed a fence without it, with node 5's help.
    let what = "the bootstrap voter's loss was never settled";
    run.until(from, what, |record| {
        on(record, stay)
            && matches!(
                record.event,
                TraceEvent::RaftReseedSettled { range: READ, .. }
            )
    })?;
    run.root_outage(stay);

    run.crash(HOLDER);
    let clients = run.sim().add_node();
    let heard: Arc<Mutex<ReadersHeard>> = Arc::default();
    for client in 1..=READERS {
        let env = run.sim().env(clients);
        let reader = reseed::reader(env.clone(), client, LEADER, heard.clone());
        env.spawn("reader", reader);
    }
    run.sim().run_for(DOWN);
    let from = run.restart(HOLDER, true, |config| {
        config.node = node;
        config.range_variants = ranges;
    });
    run.sim().run_for(READS_HOLD);
    let last = Command::Put {
        key: Bytes::from_static(b"k0"),
        value: Bytes::from_static(b"after"),
    };
    let (_, answer) = run.cluster.send_at(READ, last, server_addr(LEADER));
    run.sim().run_for(Duration::from_millis(300));
    let answer = answer.lock().expect("the operator's answer").take();
    let committed = answer == Some(Reply::Outcome(Outcome::Done));
    Ok(LostVoter {
        seed,
        records: run.sim().trace(),
        from,
        committed,
        only_rejects: ranges.contains(RangeVariant::UnroutedAnswerDropped),
    })
}

impl LostVoter {
    /// Where the first record from node 5's restart on satisfies `seen`.
    fn first(&self, seen: impl Fn(&TraceEvent) -> bool) -> Option<usize> {
        let records = &self.records[self.from..];
        let at = records.iter().position(|record| seen(&record.event))?;
        Some(self.from + at)
    }

    /// The most reads the leader held registered at once.
    fn outstanding(&self) -> u64 {
        let held = self.records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftReadsOutstanding {
                server: LEADER,
                range: READ,
                outstanding,
            } => Some(outstanding),
            _ => None,
        });
        held.max().unwrap_or(0)
    }

    /// The reads the leader refused from `from` in the trace on.
    fn refused(&self, from: usize) -> usize {
        let records = self.records[from..].iter();
        records
            .filter(|record| {
                matches!(
                    record.event,
                    TraceEvent::RaftReadRefused {
                        server: LEADER,
                        range: READ,
                        ..
                    }
                )
            })
            .count()
    }

    /// Where node 5's first frame to the leader since its restart arrived.
    fn heard(&self) -> Option<usize> {
        self.first(|event| {
            matches!(event, TraceEvent::MessageDelivered { from, to, .. }
                if (*from, *to) == (server_addr(HOLDER), server_addr(LEADER)))
        })
    }

    /// The first message that node 5 sent the leader from its restart until it had a route to
    /// it and that is neither an answer nor, for a node that only rejects, a placeholder's
    /// rejection with the mark of the store it lost. With its range, if it sent one.
    fn out_of_place(&self) -> Option<(u64, Message)> {
        let routed = self.first(|event| {
            matches!(event, TraceEvent::RaftConfig { server: HOLDER, old, new, .. }
                if old.iter().chain(new).any(|voter| *voter == LEADER))
        });
        let sent = self.records[self.from..routed.unwrap_or(self.records.len())]
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } if (*from, *to) == (server_addr(HOLDER), server_addr(LEADER)) => {
                    Some(messages_of(payload))
                }
                _ => None,
            });
        sent.flatten().find(|(_, message)| {
            if self.only_rejects {
                rejected(message, true).is_none()
            } else {
                !message.kind().ends_with("-response")
            }
        })
    }

    /// Where node 5's replica of the range was made again from a snapshot, and where its leader
    /// told it that its loss is settled.
    // D-230
    fn fed(&self) -> (Option<usize>, Option<usize>) {
        let made = installed(&self.records[self.from..], READ);
        let settled = self.first(|event| {
            matches!(
                event,
                TraceEvent::RaftReseedSettled {
                    server: HOLDER,
                    range: READ,
                    ..
                }
            )
        });
        (made.map(|at| self.from + at), settled)
    }

    /// Where the leader's trace says that an answer of node 5's left it unable to confirm.
    fn told(&self) -> Option<usize> {
        self.first(|event| {
            matches!(
                event,
                TraceEvent::RaftReadsConfirmable {
                    server: LEADER,
                    range: READ,
                    follower: HOLDER,
                    confirmable: false,
                    ..
                }
            )
        })
    }

    /// The run's verdict: sound as a whole, and the leader told by the placeholder's first
    /// frame what no silence could tell it.
    ///
    /// Range 0 never tells node 5 its leader's address. So the rejection goes back for want of a
    /// route. The leader takes the first
    /// frame of them at the instant it arrives: its clients only read until then, and no
    /// write holds the range's core. At that instant it forgets the follower's old log
    /// (D-042), finds that no round can confirm a read, and drops the reads that wait. A
    /// leader that passes that frame over and acts on a later one fails here. From there on
    /// the leader refuses every read, confirms none, holds no more than before, and goes on
    /// committing.
    ///
    /// The correct node answers the chunks of the snapshot the same way, so it is fed, and its
    /// leader settles its loss (D-212): it counts for commits again, though range 0 is silent.
    /// Both followers stay quarantined, so still no read is confirmed.
    ///
    /// The leader counts node 5 able for a moment. Node 5's `Installed` names its new store, so
    /// the leader forgets what the old one said, a zero echo among it. Node 5's first answer to
    /// an append echoes zero again, since it is quarantined, and ends that. On seed 0 the two
    /// answers reach node 4 9.2 ms apart. The reads that the leader took on in between are
    /// dropped there.
    ///
    /// The node before D-230 sends the leader nothing but
    /// rejections and is never fed.
    ///
    /// # Errors
    ///
    /// The first clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Reads, String> {
        let seed = self.seed;
        sound(seed, &self.records, PLACED)?;
        let no = |what: &str| Err(format!("seed {seed}: {what}"));
        let returned = self.first(|event| {
            matches!(
                event,
                TraceEvent::PlaceholderRefusalReturned {
                    server: HOLDER,
                    leader: LEADER,
                    range: READ,
                    ..
                }
            )
        });
        let (Some(returned), Some(heard)) = (returned, self.heard()) else {
            return no("node 5's placeholder never reached its leader");
        };
        if heard < returned {
            return no("node 5 was heard before it sent a rejection back");
        }
        if let Some((range, message)) = self.out_of_place() {
            return no(&format!(
                "node 5 sent node 4 a message of range {range} by no route: {message:?}"
            ));
        }
        let reset = self.first(|event| {
            matches!(
                event,
                TraceEvent::RaftProgressReset {
                    server: LEADER,
                    range: READ,
                    follower: HOLDER,
                    incarnation: 0,
                }
            )
        });
        let (Some(told), Some(reset)) = (self.told(), reset) else {
            return no("the rejection left node 5's old progress, or its reads, standing");
        };
        let (step, arrived) = (self.records[told].decided, self.records[heard].at);
        if told < heard || step != arrived || self.records[reset].decided != step {
            return no(&format!(
                "node 5's first frame reached the leader at {arrived:?}, and its reads and \
                 node 5's progress changed at {step:?} and {:?}",
                self.records[reset].decided
            ));
        }
        let TraceEvent::RaftReadsConfirmable { dropped, .. } = self.records[told].event else {
            unreachable!("`told` finds nothing else")
        };
        if dropped == 0 {
            return no("no read had waited on node 5 while it was silent");
        }
        let fed = self.fed();
        // From node 5's `Installed` to its first answer to an append, as the doc comment says.
        let mut able: Option<Instant> = None;
        let mut able_for = Duration::ZERO;
        for (at, record) in self.records.iter().enumerate().skip(told + 1) {
            let TraceEvent::RaftReadsConfirmable {
                server: LEADER,
                range: READ,
                confirmable,
                ..
            } = record.event
            else {
                continue;
            };
            if confirmable && !fed.0.is_some_and(|fed| fed < at) {
                return no("the leader counts node 5 able before it is fed");
            }
            match (confirmable, able.take()) {
                (true, _) => able = Some(record.at),
                (false, since) => {
                    let since = since.unwrap_or(record.at);
                    able_for = able_for.max(record.at.duration_since(since));
                }
            }
        }
        if able.is_some() || able_for > READS_SETTLED {
            return no(&format!(
                "the leader goes on counting node 5 able: from {able:?}, for {able_for:?}"
            ));
        }
        let confirmed = self.records[told..].iter().any(|record| {
            record.at > step + READS_SETTLED
                && matches!(
                    record.event,
                    TraceEvent::RaftRead {
                        server: LEADER,
                        range: READ,
                        lease: false,
                        ..
                    }
                )
        });
        if confirmed {
            return no("the leader confirmed a read that nobody can confirm");
        }
        let refused = self.refused(told);
        // Each reader waits 80 ms on a refused read and then asks again, so the hold has at
        // least this many in it even if half of it was one reader's.
        if (refused as u128) < READS_HOLD.as_millis() / 80 / 2 {
            return no(&format!("the leader refused {refused} reads in the hold"));
        }
        if !self.committed {
            return no("the leader stopped committing");
        }
        let after = |at: usize| {
            self.records[at]
                .at
                .duration_since(self.records[self.from].at)
        };
        let (fed_after, settled_after) = match fed {
            (Some(fed), Some(settled)) if fed < settled && !self.only_rejects => {
                (after(fed), after(settled))
            }
            (None, None) if self.only_rejects => Default::default(),
            other => return no(&format!("node 5 was fed again and settled: {other:?}")),
        };
        Ok(Reads {
            heard_after: after(heard),
            dropped,
            refused,
            outstanding: self.outstanding(),
            fed_after,
            settled_after,
            able_for,
        })
    }

    /// The verdict on [`NodeVariant::PlaceholderRefusalDropped`]'s run, `Ok` when it is
    /// caught: the leader heard nothing from node 5, was never told, refused no read, and
    /// its node stopped on the bound.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    pub fn caught(&self) -> Result<Reads, String> {
        let seed = self.seed;
        if let Some(at) = self.heard().or(self.told()) {
            let record = &self.records[at];
            return Err(format!("seed {seed}: node 5 was not silent: {record:?}"));
        }
        let refused = self.refused(self.from);
        let bound = format!("range {READ} holds 39 registered reads, over the 38");
        match sound(seed, &self.records, PLACED) {
            Err(why) if why.contains(&bound) && refused == 0 => Ok(Reads {
                outstanding: self.outstanding(),
                ..Reads::default()
            }),
            other => Err(format!(
                "seed {seed}: {refused} reads refused, and not stopped by the bound: {other:?}"
            )),
        }
    }
}

/// The two ranges of [`three_streams`] whose leader node 5 has no route to.
pub const UNROUTED: [u64; 2] = [FIRST_RANGE, FIRST_RANGE + 1];
/// The range of [`three_streams`] whose leader it has a route to.
pub const ROUTED: u64 = FIRST_RANGE + 2;
/// The bootstrap node that leads [`ROUTED`] and stays up through the outage.
const STAYS: u64 = 1;
/// The node that votes in [`ROUTED`] in node 4's place. It joined as node 4 did.
// D-223
const BESIDE: u64 = 6;

/// Whom [`ROUTED`]'s configuration names beside node 1 and node 5.
// D-223
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Third {
    /// Node 6. So no configuration that node 5 is fed names the leader of the other two.
    NamesAnother,
    /// Node 4, the leader of the other two.
    NamesTheLeader,
}
/// Node 5's cap on the streams it assembles at once in [`three_streams`]: the re-seed
/// shape's (SHARD.md §12).
const RECEIVE_CAP: usize = 2;
/// How long the third stream has to be fed whole once its leader reaches node 5.
const FEED: Duration = Duration::from_secs(3);

/// One run of [`three_streams`].
#[derive(Clone, Debug)]
pub struct ThreeStreams {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Where node 5 starts again, its store lost.
    pub from: usize,
    /// Where [`ROUTED`]'s leader reaches it.
    pub joined: usize,
}

/// What node 5 did with the three streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Slots {
    /// The chunks that reached it of the two streams whose sender it has no route to.
    pub unrouted: usize,
    /// Its answers to those that went back to where the chunks came from.
    // D-230
    pub returned: usize,
    /// How often it told [`ROUTED`]'s leader to wait for a slot.
    pub waits: usize,
    /// From that leader reaching node 5 to its snapshot's install.
    pub fed_after: Option<Duration>,
}

/// Two streams from a leader that node 5 has no route to, and then a third from one that it has
/// a route to, for `seed`. Node 5 comes back under `node` and `ranges`.
///
/// The voters of the two of [`UNROUTED`] are node 1 and nodes 4 and 5, and node 4 leads them.
/// Node 1 leads [`ROUTED`], whose voters are itself, node 5 and the one that `third` says.
/// Nodes 2 and 3 crash, so range 0 answers
/// nobody. Node 5 loses its store and comes back under a receive cap of two, holding a
/// placeholder of each range its leaders name. Node 1 cannot reach it until both of node
/// 4's streams have, so where those take slots they take both.
///
/// Under [`Third::NamesTheLeader`] node 1 has compacted [`ROUTED`] past the change that made
/// node 4 a voter, so the snapshot has node 4's address and no entry after it does.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn three_streams(
    seed: u64,
    node: NodeVariants,
    ranges: RangeVariants,
    third: Third,
) -> Result<ThreeStreams, String> {
    streams(seed, (node, ranges), third, RECEIVE_CAP)
}

/// The same on the correct node with one receive slot, for the two streams of node 4 to share.
///
/// # Errors
///
/// What of this did not come about, with the seed.
// D-230
pub fn three_streams_at_one_slot(seed: u64) -> Result<ThreeStreams, String> {
    let correct = (NodeVariants::correct(), RangeVariants::correct());
    streams(seed, correct, Third::NamesAnother, 1)
}

fn streams(
    seed: u64,
    (node, ranges): (NodeVariants, RangeVariants),
    third: Third,
    cap: usize,
) -> Result<ThreeStreams, String> {
    let (last, beside) = match third {
        Third::NamesAnother => (BESIDE, BESIDE),
        Third::NamesTheLeader => (HOLDER, LEADER),
    };
    let mut run = Run::fed_by_snapshots(seed, last, RangeVariants::correct())?;
    for range in UNROUTED {
        run.place(range, STAYS, LEADER)?;
    }
    run.place_on(ROUTED, STAYS, [beside, HOLDER], STAYS)?;
    // The other arm's runs stay what they were.
    if third == Third::NamesTheLeader {
        run.compact_past_the_change(ROUTED)?;
    }
    run.root_outage(STAYS);
    run.crash(HOLDER);
    let (holder, stays) = (run.node(HOLDER), run.node(STAYS));
    run.sim().partition(&[holder], &[stays]);
    let from = run.restart(HOLDER, true, |config| {
        config.node = node;
        config.range_variants = ranges;
        config.snapshot_cap = cap;
    });
    let mut sent = BTreeMap::new();
    let mut fed = BTreeSet::new();
    run.until(from, "node 4's streams did not reach node 5", |record| {
        fed.extend(chunk_of(&mut sent, record, LEADER));
        UNROUTED.iter().all(|range| fed.contains(range))
    })?;
    // For the chunks to be staged, where they are.
    run.sim().run_for(Duration::from_millis(50));
    let joined = run.sim().trace_len();
    run.sim().heal();
    run.sim().run_for(FEED);
    Ok(ThreeStreams {
        seed,
        records: run.sim().trace(),
        from,
        joined,
    })
}

/// Whether `record` is an answer of node 5 to node 4 that only a route takes there in the node
/// before D-230: one to a snapshot chunk, and no `Waiting`. That node sends two answers back to where
/// their message came from, so
/// they are no sign of a route: a placeholder's rejection of an append (D-180), and the
/// `Waiting` that a node gives every chunk while it makes an install, of whatever range (D-127).
// D-223
fn answers_by_a_route(record: &TraceRecord) -> bool {
    match &record.event {
        TraceEvent::MessageSent {
            from, to, payload, ..
        } if (*from, *to) == (server_addr(HOLDER), server_addr(LEADER)) => {
            messages_of(payload).iter().any(|(_, message)| {
                matches!(message, Message::InstallSnapshotResponse { status, .. }
                    if *status != SnapshotStatus::Waiting)
            })
        }
        _ => false,
    }
}

/// The range of the snapshot chunk each frame carries.
type Chunks = BTreeMap<ananke_env::MessageId, u64>;

/// The range of the snapshot chunk `record` delivers to node 5 from server `from`, if it
/// delivers one. `sent` is what the calls before saw leave.
fn chunk_of(sent: &mut Chunks, record: &TraceRecord, from: u64) -> Option<u64> {
    match &record.event {
        TraceEvent::MessageSent {
            id,
            from: source,
            to,
            payload,
        } if (*source, *to) == (server_addr(from), server_addr(HOLDER)) => {
            // The task puts each chunk in a frame of its own (D-075).
            if let [(range, Message::InstallSnapshot { .. })] = messages_of(payload)[..] {
                sent.insert(*id, range);
            }
            None
        }
        TraceEvent::MessageDelivered { id, .. } => sent.get(id).copied(),
        _ => None,
    }
}

impl ThreeStreams {
    /// The correct node's verdict: sound as a whole, and fed all three ranges, though nobody
    /// tells it where node 4 is before one of node 4's two is there.
    ///
    /// Until then its answers to node 4's chunks go back to where the chunks came from, each traced
    /// as it leaves. Both of node 4's streams are at node 5 before node 1's, and there are two
    /// slots. A stream that is answered ends, and gives its slot back, so node 1's is fed too,
    /// whether it waited or not.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    // D-230
    pub fn check(&self) -> Result<Slots, String> {
        let seed = self.seed;
        sound(seed, &self.records, 3 * PLACED)?;
        let records = &self.records[self.from..];
        let slots = self.slots();
        let ([Some(one), Some(other)], Some(_)) = (
            UNROUTED.map(|range| installed(records, range)),
            slots.fed_after,
        ) else {
            return Err(format!(
                "seed {seed}: node 5 was not fed all three: {slots:?}"
            ));
        };
        let before = &records[..one.min(other)];
        let goes_back = |at: Instant, range: u64, message: &Message| {
            let answer = Some((HOLDER, LEADER, (range, message.kind(), None)));
            let mut back = before.iter().filter(|record| record.at == at);
            back.any(|record| went_back(&record.event) == answer)
        };
        let mut answered = 0;
        for record in before {
            let TraceEvent::MessageSent {
                from, to, payload, ..
            } = &record.event
            else {
                continue;
            };
            if (*from, *to) != (server_addr(HOLDER), server_addr(LEADER)) {
                continue;
            }
            for (range, message) in messages_of(payload) {
                let to_a_chunk = matches!(message, Message::InstallSnapshotResponse { .. });
                if to_a_chunk && !says_waiting(&message) {
                    if !goes_back(record.at, range, &message) {
                        return Err(format!(
                            "seed {seed}: node 5 answered a chunk of range {range} by a route that \
                             nobody gave it: {message:?}"
                        ));
                    }
                    answered += 1;
                }
            }
        }
        if answered == 0 {
            return Err(format!("seed {seed}: no answer to a chunk went back"));
        }
        Ok(slots)
    }

    /// The verdict on the run at one slot: [`check`](Self::check)'s, and whether a stream was told
    /// to wait for the slot. Node 5 takes in one stream at a time, so each gets the slot from the
    /// one before it. The first to be fed is one of node 4's, by answers that all went back, so it
    /// held the slot with no route to its sender. The two after it are fed too. So it gave the slot
    /// back when it ended, since a slot that is kept would leave both empty.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    // D-230
    pub fn one_after_the_other(&self) -> Result<(Slots, bool), String> {
        let slots = self.check()?;
        let waited = self.records[self.from..].iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftSnapshotStartOver {
                    server: HOLDER,
                    reason: StartOver::Cap,
                    ..
                }
            )
        });
        let records = &self.records[self.from..];
        let of_the_two = UNROUTED.map(|range| installed(records, range));
        let first = installed(records, ROUTED) > of_the_two[0].min(of_the_two[1]);
        let at_once = self.two_at_once();
        if at_once || !first {
            return Err(format!(
                "seed {}: node 5 took in two streams at once: {at_once}; one of node 4's was fed \
                 first: {first}: {slots:?}",
                self.seed
            ));
        }
        Ok((slots, waited))
    }

    /// Whether node 5 took a chunk of a range that it did not have yet, while it was still taking
    /// in the snapshot of another. It says `More` to a chunk that it takes. A stream that finds
    /// the only slot taken, or an install under way, is told to wait.
    // D-230
    fn two_at_once(&self) -> bool {
        let mut taking = BTreeSet::new();
        let mut had = BTreeSet::new();
        for record in &self.records[self.from..] {
            match &record.event {
                TraceEvent::MessageSent { from, payload, .. } if *from == server_addr(HOLDER) => {
                    taking.extend(messages_of(payload).into_iter().filter_map(
                        |(range, message)| {
                            let took = matches!(
                                message,
                                Message::InstallSnapshotResponse {
                                    status: SnapshotStatus::More,
                                    ..
                                }
                            );
                            (took && !had.contains(&range)).then_some(range)
                        },
                    ));
                }
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Snapshot,
                    ..
                } if on(record, HOLDER) => {
                    taking.remove(range);
                    had.insert(*range);
                }
                _ => {}
            }
            if taking.len() > 1 {
                return true;
            }
        }
        false
    }

    /// The verdict on [`RangeVariant::UnroutedAnswerDropped`]'s run, `Ok` where it is caught:
    /// neither of node 4's ranges is ever fed, since no answer to a chunk of them leaves.
    ///
    /// Everything else is as D-180 had it. The run is sound, for that node does not even take
    /// a chunk that it cannot answer. So the two hold no slot, and node 1's stream is fed whole
    /// and never waits for one.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    // D-230
    pub fn unfed(&self) -> Result<Slots, String> {
        let seed = self.seed;
        self.feeds_no_other()?;
        let slots = self.slots();
        if slots.returned > 0 || slots.waits > 0 || slots.fed_after.is_none() {
            return Err(format!(
                "seed {seed}: the stream node 5 could answer waited for a slot: {slots:?}"
            ));
        }
        sound(seed, &self.records, 3 * PLACED)?;
        Ok(slots)
    }

    /// The verdict under [`Third::NamesTheLeader`]: sound as a whole, and
    /// fed all three. The snapshot of [`ROUTED`] comes first, and its configuration has the
    /// address of node 4. No append of [`ROUTED`] brings node 5 a configuration, and range 0
    /// has told it nothing. The other two follow.
    ///
    /// It is asked of [`RangeVariant::UnroutedAnswerDropped`]'s run, where the configuration is
    /// the only way to answer node 4. The correct node answers it without one.
    ///
    /// No answer of node 5 takes a route to node 4 until that snapshot is there, and one does
    /// before another is. Node 1 may compact its log again while it sends the first, and then
    /// it sends a second. That one goes onto a replica that is there, and the node reads its
    /// addresses in another place. So a run in which it may have been the route would say
    /// nothing about the snapshot that made the replica.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    // D-223: a snapshot's configuration carries its voters' addresses.
    pub fn told_by_a_snapshot(&self) -> Result<Slots, String> {
        let seed = self.seed;
        sound(seed, &self.records, 3 * PLACED)?;
        let slots = self.slots();
        let records = &self.records[self.from..];
        if records.iter().any(|record| {
            matches!(&record.event, TraceEvent::MessageSent { to, payload, .. }
                if *to == server_addr(HOLDER) && names_the_leader(payload.bytes()))
        }) {
            return Err(format!("seed {seed}: range 0 told node 5 where node 4 is"));
        }
        told_by_a_snapshot_alone(&self.records, self.from, (STAYS, HOLDER), ROUTED)
            .map_err(|why| format!("seed {seed}: {why}"))?;
        let [first, second] = UNROUTED.map(|range| installed(records, range));
        let made = match (installed(records, ROUTED), first, second) {
            (Some(made), Some(first), Some(second)) if made < first.min(second) => made,
            fed => {
                return Err(format!(
                    "seed {seed}: node 5 was not fed range {ROUTED} and then the other two: {fed:?}"
                ));
            }
        };
        let Some(answered) = records.iter().position(answers_by_a_route) else {
            return Err(format!("seed {seed}: node 5 answered no chunk of node 4"));
        };
        if answered < made {
            return Err(format!(
                "seed {seed}: node 5 had a route to node 4 before a snapshot gave it one"
            ));
        }
        let again = records
            .iter()
            .enumerate()
            .filter(|(_, record)| {
                matches!(
                    record.event,
                    TraceEvent::RaftSnapshot {
                        server: HOLDER,
                        range: ROUTED,
                        taken: false,
                        ..
                    }
                )
            })
            .nth(1);
        if again.is_some_and(|(again, _)| again < answered) {
            return Err(format!(
                "seed {seed}: no answer of node 5 took a route to node 4 before a second snapshot \
                 of range {ROUTED} was there"
            ));
        }
        Ok(slots)
    }

    /// That node 5 was fed neither range whose leader it has no route to, and that none of its
    /// answers took one there ([`answers_by_a_route`]).
    fn feeds_no_other(&self) -> Result<(), String> {
        let records = &self.records[self.from..];
        if records.iter().any(answers_by_a_route) {
            return Err(format!(
                "seed {}: an answer of node 5 took a route to node 4, and it has none",
                self.seed
            ));
        }
        UNROUTED.into_iter().try_for_each(|range| {
            installed(records, range).map_or(Ok(()), |_| {
                Err(format!(
                    "seed {}: node 5 was fed range {range} with no route to its leader",
                    self.seed
                ))
            })
        })
    }

    /// What node 5 did with the streams, whichever node it is.
    fn slots(&self) -> Slots {
        let mut sent = BTreeMap::new();
        let mut slots = Slots::default();
        for record in &self.records[self.from..] {
            slots.unrouted += usize::from(chunk_of(&mut sent, record, LEADER).is_some());
            slots.returned += usize::from(went_back(&record.event).is_some_and(|back| {
                matches!(
                    back,
                    (HOLDER, LEADER, (_, "install-snapshot-response", None))
                )
            }));
            slots.waits += usize::from(matches!(
                record.event,
                TraceEvent::RaftSnapshotStartOver {
                    server: HOLDER,
                    range: ROUTED,
                    from: STAYS,
                    reason: StartOver::Cap,
                }
            ));
        }
        let records = &self.records[self.from..];
        let joined = self.records[self.joined].at;
        slots.fed_after =
            installed(records, ROUTED).map(|at| records[at].at.duration_since(joined));
        slots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::run_end::two_voters_in_force;

    /// [`sound`] asks check 15: seed 0's cut passes, and fails once its records end with a
    /// configuration of two voters in force on a leader. No other check sees that.
    // D-168
    #[test]
    fn a_runs_verdict_asks_for_the_replication_factor() {
        let mut run = cut(0, Arm::Correct).expect("the cut is built");
        run.check().expect("the run passes");
        run.records = two_voters_in_force(&run.records);
        let why = run.check().expect_err("two voters are too few");
        assert!(why.starts_with("seed 0: replication factor: "), "{why}");
    }

    /// [`sound`] asks that check 13 compared the log of every voter the run took on. Without its
    /// joint entries seed 0's cut takes nobody on, and no other check fails it for that.
    // D-216
    #[test]
    fn a_runs_verdict_asks_for_every_voter_that_check_13_owes() {
        let mut run = cut(0, Arm::Correct).expect("the cut is built");
        assert_eq!(incoming(&run.records).voters, PLACED + 2);
        run.records
            .retain(|record| !matches!(record.event, TraceEvent::RaftConfig { joint: true, .. }));
        assert_eq!(
            run.check().expect_err("nobody was compared"),
            "seed 0: check 13 compared the logs of 0 incoming voters, and the run took on 4"
        );
    }

    /// The network can bring the request for a change twice, and the leader accepts the second one
    /// too: it asks for what is under way. The time after which the leader gives the change up runs
    /// from the first. Seed 0's leader is given the second one here three ticks after the first,
    /// and has waited as long as before.
    // D-245
    #[test]
    fn a_change_that_is_asked_for_twice_waits_since_the_first_time() {
        let mut run = cut(0, Arm::Dropped).expect("the cut is built");
        let once = run.check().expect("the run passes").gave_up_after;
        assert!(once.is_some(), "node 4 gives the change up");
        let accepted = |record: &&TraceRecord| {
            matches!(
                &record.event,
                TraceEvent::RaftChangeAccepted { range: JOINED, voters, .. }
                    if voters.contains(&HOLDER)
            )
        };
        assert_eq!(run.records.iter().filter(accepted).count(), 1);
        let mut second = run.records.iter().find(accepted).expect("one").clone();
        second.at += 3 * TICK;
        second.decided = second.at;
        let to = run.records.partition_point(|record| record.at < second.at);
        assert!(run.inside.contains(&to), "node 5 is cut off by then");
        run.records.insert(to, second);
        run.inside.end += 1;
        assert_eq!(run.check().expect("the run passes").gave_up_after, once);
    }
}

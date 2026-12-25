//! Placeholders whose node holds no route to their leader (SHARD.md §5, Q22; D-180).
//!
//! Five nodes. Configuration names the three bootstrap nodes to every node and nobody
//! else, so nodes 4 and 5, which range 0 registers, reach each other only by the address
//! each looks up there (§2, Q8; D-159), and a restart forgets it. Node 4 leads the ranges
//! these runs are about. Node 5 comes back with no route to it while range 0 cannot answer:
//!
//! - [`cut`]: node 5 is cut off from every replica of range 0. One range makes it a learner
//!   there, so it holds a placeholder of it, and of another it holds a replica from before.
//! - [`lost_voter`]: range 0 has no leader, and node 5 has lost the store it was a voter
//!   with. Clients read at the leader, whose other follower is quarantined (D-129).
//! - [`three_streams`]: the same outage and loss at a receive cap of two. Two ranges are led
//!   by node 4 and a third by a bootstrap node, which node 5 has a route to.
//!
//! No message is lost at random, as in `reseed::run_unconfirmable_reads` and for its reason:
//! each state is built on every seed, and what does not arrive was cut or was never sent.
//! Duplicates, delays, reordering and the disk's latency stay.
// D-180

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Display;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RangeCause, StartOver, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_raft::message::Message;
use ananke_raft::store::mark_store_lost;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use bytes::Bytes;

use super::fixture::{self, Cluster};
use super::{FIRST_RANGE, NODES, ROOT_RANGE};
use crate::raft::{self, messages_of, server_addr};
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
const PLACED: usize = 2;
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
        Self::of(seed, HOLDER, |config| {
            if config.id.0 <= NODES {
                config.raft.snapshot_threshold = SNAPSHOT_THRESHOLD;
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
    fn write(&mut self, range: u64, times: u8) -> Result<(), String> {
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

    /// Has `server` lead `range`, and waits until each of its other voters has acknowledged
    /// its log: each then has a route to it, which range 0 gave where `server` joined.
    ///
    /// The lead is asked for again where a transfer did not hold. An old leader that learns
    /// of the new term from an answer, before the vote request reaches it, campaigns at its
    /// next tick, because its election timer ran through all of its own term. It may then
    /// lead again.
    pub(super) fn lead(&mut self, range: u64, server: u64, voters: [u64; 3]) -> Result<(), String> {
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
    fn place(&mut self, range: u64, stay: u64, leader: u64) -> Result<(), String> {
        self.write(range, WRITES)?;
        self.lead(range, stay, [1, 2, 3])?;
        self.change(range, [stay, stay % NODES + 1, LEADER])?;
        self.change(range, [stay, LEADER, HOLDER])?;
        self.lead(range, leader, [stay, LEADER, HOLDER])
    }

    pub(super) fn crash(&mut self, id: u64) {
        let node = self.node(id);
        self.sim().crash(node);
    }

    /// Crashes every bootstrap node but `stay`, so that range 0 has no majority, elects
    /// nobody and answers no lookup.
    fn root_outage(&mut self, stay: u64) {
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
    let mut checker = Checker::for_membership(
        usize::try_from(NODES).expect("small"),
        fixture::config(LEADER).raft.election_ticks.0,
    );
    checker.extend(crate::traced(records));
    checker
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

/// Whether `record` is node `id`'s.
pub(super) fn on(record: &TraceRecord, id: u64) -> bool {
    record.node.is_some_and(|node| u64::from(node.get()) == id)
}

/// The range [`cut`] makes node 5 a learner of.
pub const JOINED: u64 = FIRST_RANGE;
/// The range [`cut`] leaves node 5 a replica of.
pub const HELD: u64 = FIRST_RANGE + 1;
/// How long node 5 is cut off from range 0: several times what a node with a route takes to
/// be fed the range in.
const CUT: Duration = Duration::from_secs(2);

/// Node 5 inside [`cut`]'s cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    /// The correct node, which has no route to its leader.
    Correct,
    /// The correct node with its leader's address in its configuration: the control, a node
    /// that has a route.
    Configured,
    /// [`NodeVariant::PlaceholderRefusalDropped`], the node before D-180.
    Dropped,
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
    /// The leader's appends of [`HELD`] that reached node 5.
    pub held_appends: usize,
    /// Acknowledgements of [`HELD`] that left node 5 for the leader.
    pub held_answers: usize,
    /// Node 5's requests for its leader's address.
    pub lookups: usize,
}

/// Node 5 back up while it is cut off from every bootstrap node, for `seed`.
///
/// Node 4 leads [`JOINED`], of which node 5 is no member, and [`HELD`], of which it is a
/// voter. Node 5 crashes, is cut off from nodes 1 to 3 and starts again, so it has forgotten
/// node 4's address and can ask nobody for it. The operator then has node 4 take node 5 into
/// [`JOINED`], and node 4's appends of both ranges reach it through the cut, which heals
/// after two seconds.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn cut(seed: u64, arm: Arm) -> Result<Cut, String> {
    let mut run = Run::new(seed)?;
    let stay = raft::leader_of_range(&run.cluster.sim, JOINED);
    run.write(JOINED, WRITES)?;
    let voters = [stay, stay % NODES + 1, LEADER];
    run.change(JOINED, voters)?;
    run.lead(JOINED, LEADER, voters)?;
    let held = raft::leader_of_range(&run.cluster.sim, HELD);
    run.place(HELD, held, LEADER)?;

    run.write(JOINED, 1)?;
    run.crash(HOLDER);
    let cut_off = run.node(HOLDER);
    let bootstrap: Vec<NodeId> = (1..=NODES).map(|id| run.node(id)).collect();
    run.sim().partition(&[cut_off], &bootstrap);
    let from = run.restart(HOLDER, false, |config| match arm {
        Arm::Correct => {}
        Arm::Configured => config.servers.push((ServerId(LEADER), server_addr(LEADER))),
        Arm::Dropped => config.node = NodeVariants::of(&[NodeVariant::PlaceholderRefusalDropped]),
    });
    let voters = vec![stay, LEADER, HOLDER];
    run.done(JOINED, Command::Change { voters })?;
    run.sim().run_for(CUT);
    let healed = run.sim().trace_len();
    run.sim().heal();
    run.until(from, "node 5 was never fed the range", |record| {
        installed(std::slice::from_ref(record), JOINED).is_some()
    })?;
    // Past the change the install lets through, so that its entries are in the checks.
    run.sim().run_for(Duration::from_millis(500));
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
    /// The correct node and the variant reach their leader by no route from the restart until
    /// range 0's first answer reaches node 5, which is after the heal. All the correct node
    /// sends its leader until then is a rejection of [`JOINED`] for an append it took from
    /// it. Its rejections draw a stream, which it leaves unanswered, and the snapshot installs
    /// only after the heal. The replica of [`HELD`] acknowledges nothing until then either. The
    /// variant sends nothing at all, and no stream is opened. The control sends all of it,
    /// and is fed inside the cut.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Traffic, String> {
        let Self { seed, arm, .. } = *self;
        // Two in [`HELD`], and two more in [`JOINED`], by a change each.
        sound(seed, &self.records, PLACED + 2)?;
        let mut wrong: Vec<String> = Vec::new();
        let created = installed(&self.records, JOINED);
        let fed_inside = created.is_some_and(|at| self.inside.contains(&at));
        if fed_inside != (arm == Arm::Configured) {
            wrong.push(format!(
                "node 5 was fed range {JOINED} inside the cut: {fed_inside}"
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
            held_appends,
            held_answers,
            lookups,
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
        let routed = arm == Arm::Configured;
        hold(
            (lookups == 0) == routed,
            "node 5 asks for an address it was not given",
        );
        hold(
            (held_answers > 0) == routed,
            "a replica answers its leader where there is a route",
        );
        let heard = arm != Arm::Dropped;
        hold(
            (rejections > 0) == heard && (received > 0) == heard,
            "the leader hears the placeholder reject its appends",
        );
        hold(
            (streams > 0) == heard && (chunks > 0) == heard,
            "the rejection draws a stream",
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
    /// - each rejection answers one append of its range, term and previous index that had
    ///   reached node 5, and no append is answered twice;
    /// - until range 0 answers node 5, every message is a rejection, traced at the time its
    ///   frame left. D-127's `Waiting` may leave without a route too, but none does here: the
    ///   `net` task sends it only while the node makes an install, and node 5 takes no chunk
    ///   before it has a route. So a `Waiting` is held to the rule as any answer to a chunk
    ///   is;
    /// - once range 0 has answered, and at all times in the control, nothing is sent back
    ///   for want of a route.
    fn traffic(&self) -> Result<Traffic, String> {
        let (leader, holder) = (server_addr(LEADER), server_addr(HOLDER));
        let mut traffic = Traffic::default();
        let mut frames = BTreeMap::new();
        let mut answers = BTreeSet::new();
        let mut unanswered: BTreeMap<(u64, u64, u64), usize> = BTreeMap::new();
        let mut returned: VecDeque<(Instant, (u64, u64, u64))> = VecDeque::new();
        let mut routed = (self.arm == Arm::Configured).then(Instant::default);
        let mut heard = false;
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
                frames.insert(*id, messages_of(payload));
            }
            if i < self.inside.start {
                continue;
            }
            let inside = usize::from(self.inside.contains(&i));
            match &record.event {
                TraceEvent::PlaceholderRefusalReturned {
                    server,
                    leader: to,
                    range,
                    term,
                    prev_index,
                } => {
                    if (*server, *to, *range) != (HOLDER, LEADER, JOINED) {
                        return Err(format!("a rejection nobody here sends: {record:?}"));
                    }
                    if routed.is_some_and(|since| record.at > since) {
                        return Err(format!("a rejection sent back past a route: {record:?}"));
                    }
                    returned.push_back((record.at, (*range, *term, *prev_index)));
                }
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
                        if let Some((term, prev_index)) = rejected(message, false) {
                            traffic.rejections += inside;
                            let append = (*range, term, prev_index);
                            let taken = unanswered.entry(append).or_default();
                            if *taken == 0 {
                                return Err(format!("no append was rejected by {append:?}"));
                            }
                            *taken -= 1;
                            if returned.front() == Some(&(record.at, append)) {
                                returned.pop_front();
                            } else if routed.is_none() {
                                return Err(format!("not traced as it left: {append:?}"));
                            }
                            continue;
                        }
                        if routed.is_none() {
                            return Err(format!(
                                "node 5 sent node 4 a message of range {range} by no route: \
                                 {message:?}"
                            ));
                        }
                        if *range == HELD
                            && matches!(
                                message,
                                Message::AppendEntriesResponse { success: true, .. }
                            )
                        {
                            traffic.held_answers += inside;
                        }
                    }
                    frames.insert(*id, messages);
                }
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == holder && names_the_leader(payload) => {
                    answers.insert(*id);
                }
                TraceEvent::MessageSent { from, payload, .. }
                    if *from == holder && asks_for_the_leader(payload) =>
                {
                    traffic.lookups += inside;
                }
                TraceEvent::MessageDelivered { id, .. } if answers.contains(id) => {
                    routed.get_or_insert(record.at);
                }
                TraceEvent::MessageDelivered { id, to, .. } if *to == holder => {
                    for (range, message) in frames.get(id).into_iter().flatten() {
                        match message {
                            Message::AppendEntries {
                                term, prev_index, ..
                            } => {
                                let append = (*range, *term, *prev_index);
                                *unanswered.entry(append).or_default() += 1;
                                match *range {
                                    JOINED => traffic.appends += inside,
                                    HELD => traffic.held_appends += inside,
                                    _ => {}
                                }
                            }
                            Message::InstallSnapshot { .. } if *range == JOINED => {
                                traffic.chunks += inside;
                            }
                            _ => {}
                        }
                    }
                }
                TraceEvent::MessageDelivered { id, to, .. } if *to == leader => {
                    let messages = frames.get(id).into_iter().flatten();
                    let refusals = messages
                        .filter(|(_, m)| rejected(m, false).is_some())
                        .count();
                    traffic.received += inside * refusals;
                    heard |= refusals > 0;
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

/// Whether `payload` is node 5's request to range 0 for its leader's address.
fn asks_for_the_leader(payload: &Bytes) -> bool {
    RangedRequest::decode(payload.clone())
        .is_ok_and(|asked| matches!(asked.request.command, Command::LookupNode { node: LEADER }))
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
}

/// A voter that loses its store while range 0 has no leader, for `seed`.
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
pub fn lost_voter(seed: u64, node: NodeVariants) -> Result<LostVoter, String> {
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
    let from = run.restart(HOLDER, true, |config| config.node = node);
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

    /// The first message node 5 sent the leader since its restart that is no placeholder's
    /// rejection with the mark of the store it lost, with its range, if it sent one.
    fn besides_rejections(&self) -> Option<(u64, Message)> {
        let sent = self.records[self.from..]
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } if (*from, *to) == (server_addr(HOLDER), server_addr(LEADER)) => {
                    Some(messages_of(payload))
                }
                _ => None,
            });
        sent.flatten()
            .find(|(_, message)| rejected(message, true).is_none())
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

    /// The correct run's verdict: sound as a whole, and the leader told by the placeholder's
    /// first frame what no silence could tell it.
    ///
    /// Node 5 never learns its leader's address. So from its restart on it sends the leader
    /// nothing but rejections, each sent back for want of a route. The leader takes the first
    /// frame of them at the instant it arrives: its clients only read until then, and no
    /// write holds the range's core. At that instant it forgets the follower's old log
    /// (D-042), finds that no round can confirm a read, and drops the reads that wait. A
    /// leader that passes that frame over and acts on a later one fails here. From there on
    /// the leader refuses every read, confirms none, holds no more than before, and goes on
    /// committing.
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
        if let Some((range, message)) = self.besides_rejections() {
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
        let changed = self.records[told..].iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftReadsConfirmable {
                    server: LEADER,
                    range: READ,
                    confirmable: true,
                    ..
                }
            )
        });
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
        if changed || confirmed {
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
        Ok(Reads {
            heard_after: arrived.duration_since(self.records[self.from].at),
            dropped,
            refused,
            outstanding: self.outstanding(),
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

/// The two ranges of [`three_streams`] whose streams node 5 cannot answer.
pub const UNROUTED: [u64; 2] = [FIRST_RANGE, FIRST_RANGE + 1];
/// The range of [`three_streams`] whose stream it can.
pub const ROUTED: u64 = FIRST_RANGE + 2;
/// The bootstrap node that leads [`ROUTED`] and stays up through the outage.
const STAYS: u64 = 1;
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
    /// The chunks that reached it of the two streams it cannot answer.
    pub unanswerable: usize,
    /// How often it told [`ROUTED`]'s leader to wait for a slot.
    pub waits: usize,
    /// From that leader reaching node 5 to its snapshot's install.
    pub fed_after: Option<Duration>,
}

/// Two streams that node 5 cannot answer, and then a third that it can, for `seed`.
///
/// The three ranges' voters are node 1 and nodes 4 and 5. Node 4 leads the two of
/// [`UNROUTED`] and node 1 leads [`ROUTED`]. Nodes 2 and 3 crash, so range 0 answers
/// nobody. Node 5 loses its store and comes back under a receive cap of two, holding a
/// placeholder of each range its leaders name. Node 1 cannot reach it until both of node
/// 4's streams have, so where those take slots they take both.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn three_streams(seed: u64, node: NodeVariants) -> Result<ThreeStreams, String> {
    let mut run = Run::new(seed)?;
    for range in UNROUTED {
        run.place(range, STAYS, LEADER)?;
    }
    run.place(ROUTED, STAYS, STAYS)?;
    run.root_outage(STAYS);
    run.crash(HOLDER);
    let (holder, stays) = (run.node(HOLDER), run.node(STAYS));
    run.sim().partition(&[holder], &[stays]);
    let from = run.restart(HOLDER, true, |config| {
        config.node = node;
        config.snapshot_cap = RECEIVE_CAP;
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
    /// The run's verdict: sound as a whole, both of node 4's streams at node 5 before node
    /// 1's and neither ever fed, and node 1's fed whole without waiting for a slot.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Slots, String> {
        let seed = self.seed;
        sound(seed, &self.records, 3 * PLACED)?;
        let slots = self.slots()?;
        if slots.waits > 0 || slots.fed_after.is_none() {
            return Err(format!(
                "seed {seed}: the stream node 5 could answer waited for a slot: {slots:?}"
            ));
        }
        Ok(slots)
    }

    /// The verdict on [`NodeVariant::UnanswerableStreamTakesASlot`]'s run, `Ok` when it is
    /// caught: node 1's stream was told to wait and was not fed in the three seconds it had.
    ///
    /// # Errors
    ///
    /// What else the run did, with the seed.
    pub fn starved(&self) -> Result<Slots, String> {
        let seed = self.seed;
        sound(seed, &self.records, 3 * PLACED)?;
        let slots = self.slots()?;
        if slots.waits == 0 || slots.fed_after.is_some() {
            return Err(format!(
                "seed {seed}: the two streams left the third a slot: {slots:?}"
            ));
        }
        Ok(slots)
    }

    /// What node 5 did with the streams, whichever node it is.
    fn slots(&self) -> Result<Slots, String> {
        let mut sent = BTreeMap::new();
        let mut slots = Slots::default();
        for record in &self.records[self.from..] {
            slots.unanswerable += usize::from(chunk_of(&mut sent, record, LEADER).is_some());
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
        if let Some(range) = UNROUTED
            .into_iter()
            .find(|range| installed(records, *range).is_some())
        {
            return Err(format!(
                "seed {}: node 5 was fed range {range} with no route to its leader",
                self.seed
            ));
        }
        let joined = self.records[self.joined].at;
        slots.fed_after =
            installed(records, ROUTED).map(|at| records[at].at.duration_since(joined));
        Ok(slots)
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

    /// The review's trial of pull request 358, never merged. What one run of [`parted`] ended in.
    #[derive(Debug)]
    struct Parted {
        /// Whether the majority rule calls [`READ`] live (D-186), and range 0.
        live: bool,
        root_live: bool,
        /// The voters of [`READ`] it counts as unable.
        impaired: BTreeSet<u64>,
        /// Who was elected leader of [`READ`] after nodes 4 and 5 started again, and how long
        /// after.
        elected: Option<(u64, Duration)>,
        /// The last index that nodes 4 and 5 hold of [`READ`], each by its own restatement at
        /// that start or by a later append.
        ends: BTreeMap<u64, u64>,
        /// The frames each of the two sent the other after that start, and the times it asked
        /// range 0 for the other's address.
        frames: BTreeMap<u64, usize>,
        lookups: BTreeMap<u64, usize>,
        /// The placeholders of [`READ`] on nodes 4 and 5 after that start.
        placeholders: usize,
    }

    /// Range [`READ`] on one bootstrap node, node 4 and node 5, node 4 leading. Two bootstrap
    /// nodes lose their stores, that one among them, and are re-seeded. The third starts again
    /// on its own store, so range 0 has one voter left that may campaign, of three, and elects
    /// nobody from there on. Then nodes 4 and 5 start again on their own stores. Every node is
    /// up from there on, nothing is cut, and two of the range's three voters hold all of its
    /// log. `named` puts the address of each of the two in the other's configuration, and is the
    /// one thing that the control changes.
    fn parted(seed: u64, named: bool) -> Result<Parted, String> {
        let mut run = Run::new(seed)?;
        let stay = raft::leader_of_range(&run.cluster.sim, READ);
        run.place(READ, stay, LEADER)?;
        let other = stay % NODES + 1;
        let third = other % NODES + 1;
        for id in [stay, other] {
            run.crash(id);
            run.sim().run_for(DOWN);
            run.restart(id, true, |_| {});
            run.sim().run_for(Duration::from_secs(1));
        }
        run.crash(third);
        run.sim().run_for(DOWN);
        run.restart(third, false, |_| {});
        run.sim().run_for(Duration::from_secs(1));
        for id in [LEADER, HOLDER] {
            run.crash(id);
        }
        run.sim().run_for(DOWN);
        let from = run.sim().trace_len();
        for id in [LEADER, HOLDER] {
            run.restart(id, false, |config| {
                if named {
                    for peer in [LEADER, HOLDER] {
                        config.servers.push((ServerId(peer), server_addr(peer)));
                    }
                }
            });
        }
        let healed = run.sim().now();
        run.sim().run_for(Duration::from_secs(5));

        let sim = &run.cluster.sim;
        let records = sim.trace();
        sound(seed, &records, PLACED)?;
        let after = &records[from..];
        let elected = after.iter().find_map(|record| match record.event {
            TraceEvent::RaftLeader { server, range, .. } if range == READ => {
                Some((server, record.at.duration_since(healed)))
            }
            _ => None,
        });
        let mut ends = BTreeMap::new();
        let (mut frames, mut lookups) = (BTreeMap::new(), BTreeMap::new());
        let mut placeholders = 0;
        for record in after {
            match &record.event {
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    last_index,
                    ..
                } if *range == READ && *server > NODES => {
                    ends.insert(*server, *last_index);
                }
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index,
                    ..
                } if *range == READ && *server > NODES => {
                    ends.insert(*server, *index);
                }
                TraceEvent::RangeReplicaCreated { range } if *range == READ => {
                    placeholders += usize::from(on(record, LEADER) || on(record, HOLDER));
                }
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } => {
                    for (one, two) in [(LEADER, HOLDER), (HOLDER, LEADER)] {
                        if *from != server_addr(one) {
                            continue;
                        }
                        *frames.entry(one).or_default() += usize::from(*to == server_addr(two));
                        let asks = RangedRequest::decode(payload.clone()).is_ok_and(|asked| {
                            matches!(asked.request.command, Command::LookupNode { node } if node == two)
                        });
                        *lookups.entry(one).or_default() += usize::from(asks);
                    }
                }
                _ => {}
            }
        }
        let report = raft::Report::over_a_run(raft::Run {
            seed,
            variants: ananke_raft::core::Variants::correct(),
            policy: sim.policy(),
            header: sim.run_header(),
            last_heal: healed,
            ended: sim.now(),
            isolations: Vec::new(),
            history: crate::lin::History::from_trace(&records),
            clients: raft::ClientStats::default(),
            ranges: raft::Cluster::Node.hosted(),
            key_range: crate::ranges::range_of_key,
            stopped: None,
            records,
        });
        let live = report.ranges_with_a_majority_up();
        Ok(Parted {
            live: live.contains(&READ),
            root_live: live.contains(&ROOT_RANGE),
            impaired: report.impaired_voters().remove(&READ).unwrap_or_default(),
            elected,
            ends,
            frames,
            lookups,
            placeholders,
        })
    }

    /// What D-186 claims of its rule, on both arms: a range that it calls live can elect a
    /// leader. The whole run is sound by every other check, and the logs are equal.
    fn f320_called_live_and_led(named: bool) {
        let mut parted_seeds = Vec::new();
        for seed in 0..crate::seeds() {
            let run = parted(seed, named).unwrap_or_else(|why| panic!("{why}"));
            println!("f320 named {named} seed {seed}: {run:?}");
            assert_eq!(run.placeholders, 0, "seed {seed}: no placeholder is needed");
            assert_eq!(run.ends.len(), 2, "seed {seed}: both hold the range");
            if run.live && run.elected.is_none() {
                parted_seeds.push(seed);
            }
        }
        assert!(
            parted_seeds.is_empty(),
            "f320: called live, and nobody elected in five seconds, on seeds {parted_seeds:?}"
        );
    }

    #[test]
    fn f320_a_range_called_live_has_a_leader_where_the_two_have_no_route() {
        f320_called_live_and_led(false);
    }

    #[test]
    fn f320_a_range_called_live_has_a_leader_where_the_two_have_a_route() {
        f320_called_live_and_led(true);
    }

    /// Range [`READ`] moves from the bootstrap nodes to two of them and node 4 while one of the
    /// two is cut off, so that one has the old configuration. Then the other two are gone and it
    /// is back. Whether the majority rule calls the range live, and who was elected how soon.
    fn lagging(seed: u64, named: bool) -> Result<(bool, Option<(u64, Duration)>), String> {
        let mut run = Run::new(seed)?;
        let led = raft::leader_of_range(&run.cluster.sim, READ);
        let behind = led % NODES + 1;
        let third = behind % NODES + 1;
        let cut = run.cluster.node(behind).0;
        run.cluster.isolate(cut);
        let voters = vec![led, behind, LEADER];
        let answer = run.cluster.call(READ, Command::Change { voters });
        let done = ananke_raft::client::Reply::Outcome(ananke_raft::apply::Outcome::Done);
        if answer != done {
            return Err(format!("seed {seed}: the change was answered {answer:?}"));
        }
        run.sim().run_for(Duration::from_secs(2));
        for id in [led, third, behind] {
            run.crash(id);
        }
        run.sim().heal();
        run.sim().run_for(DOWN);
        let from = run.sim().trace_len();
        run.restart(behind, false, |config| {
            if named {
                config.servers.push((ServerId(LEADER), server_addr(LEADER)));
            }
        });
        let healed = run.sim().now();
        run.sim().run_for(Duration::from_secs(5));
        let sim = &run.cluster.sim;
        let records = sim.trace();
        let elected = records[from..]
            .iter()
            .find_map(|record| match record.event {
                TraceEvent::RaftLeader { server, range, .. } if range == READ => {
                    Some((server, record.at.duration_since(healed)))
                }
                _ => None,
            });
        println!(
            "f320 lagging named {named} seed {seed}: sound {:?}",
            sound(seed, &records, 1)
        );
        let report = raft::Report::over_a_run(raft::Run {
            seed,
            variants: ananke_raft::core::Variants::correct(),
            policy: sim.policy(),
            header: sim.run_header(),
            last_heal: healed,
            ended: sim.now(),
            isolations: Vec::new(),
            history: crate::lin::History::from_trace(&records),
            clients: raft::ClientStats::default(),
            ranges: raft::Cluster::Node.hosted(),
            key_range: crate::ranges::range_of_key,
            stopped: None,
            records,
        });
        Ok((report.ranges_with_a_majority_up().contains(&READ), elected))
    }

    fn f320_a_lagging_voter(named: bool) {
        let mut silent = Vec::new();
        for seed in 0..crate::seeds() {
            let (live, elected) = lagging(seed, named).unwrap_or_else(|why| panic!("{why}"));
            println!("f320 lagging named {named} seed {seed}: live {live}, elected {elected:?}");
            assert!(live, "seed {seed}: the majority rule calls the range live");
            if elected.is_none() {
                silent.push(seed);
            }
        }
        assert!(
            silent.is_empty(),
            "f320 lagging: called live, and nobody elected in five seconds, on seeds {silent:?}"
        );
    }

    #[test]
    fn f320_a_voter_that_lags_answers_one_it_has_no_route_to() {
        f320_a_lagging_voter(false);
    }

    #[test]
    fn f320_a_voter_that_lags_answers_one_it_has_a_route_to() {
        f320_a_lagging_voter(true);
    }
}

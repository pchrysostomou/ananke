//! Two neighbouring ranges of a whole cluster, of which the right one is frozen for a merge and
//! freed again (SHARD.md §6).
//!
//! The nodes are the ranges' sweep's three ([`crate::ranges`]), so [`LEFT`] and [`RIGHT`] have the
//! same voters. The sweeps' clients work on the keys of both. A driver does by hand what the
//! coordinator of a merge does: it proposes each entry to the leader of its range, and the next one
//! only once the trace shows that the one before took effect on every replica. The network loses,
//! repeats and delays messages, so the driver proposes an entry again until then. It also sends
//! entries again that have taken effect, and asks for changes of voters that a merge forbids.
//! In [`crash`] a node crashes at one of the entries, in [`fed`] a snapshot brings a replica the
//! state that one of them left, and in [`window`] a change of voters is asked for before one of them
//! applies.
//!
//! These nodes carry no attempt on by themselves ([`RangeVariant::MergesByHand`]). A coordinator would
//! freeze the range again where it has not heard of the freeze yet, and free it when it likes, so the
//! driver could not choose how long the range stays frozen. Where the nodes as they ship carry the
//! merge out, see [`coordinated`].
// D-259

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{ApplyEffect, ClientOp, Environment, Instant, NodeId, RangeState, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_shard::client::Cache;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::Checker;
use ananke_shard::invariants::merge::proposals::{Proposals, proposals};
use ananke_shard::invariants::merge::{AfterHeal, Merges, merges};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::{ServerConfig, merge_client, merge_tick_client};
use ananke_shard::system::META_RANGE;
use bytes::Bytes;

use crate::raft::{
    self, ClientKeys, ClientStats, Script, Scripted, SharedStats, client_with, node_range_of_key,
};
use crate::ranges::fixture::{self, Cluster};
use crate::ranges::{FIRST_RANGE, NODES};
use crate::split::watch;

pub mod across;
pub mod after;
pub mod apart;
pub mod behind;
pub mod changed;
pub mod coordinated;
pub mod crash;
pub mod early;
pub mod fed;
pub mod found;
pub mod gone;
pub mod insists;
pub mod late;
pub mod moved;
pub mod outside;
mod placed;
pub mod resplit;
pub mod stalled;
pub mod told;
pub mod unapplied;
pub mod unaware;
pub mod unfed;
pub mod unheard;
pub mod whole;
pub mod window;
/// The range that would take its neighbour in.
pub const LEFT: u64 = FIRST_RANGE;
/// Its neighbour to the right, which is frozen for it.
pub const RIGHT: u64 = FIRST_RANGE + 1;
/// The clients.
const CLIENTS: u64 = 3;
/// The chance that the network loses a message, and that it repeats one, while they work.
const FAULTS: f64 = 0.05;
/// The keys they draw from: `k0` and `k1` in [`LEFT`], `k2` and `k3` in [`RIGHT`].
const KEYS: u64 = 4;
/// After this long without an effect the driver proposes an entry again.
const AGAIN: Duration = Duration::from_millis(100);
/// The most that one entry may take until every replica has applied it.
const STEP: Duration = Duration::from_secs(5);
/// Longer than a message's longest way, and so the time in which a copy has reached its server.
const LANDS: Duration = Duration::from_millis(20);
/// The setting of the nodes whose merges the driver carries out. No other run has it.
const BY_HAND: RangeVariants = RangeVariants::of(&[RangeVariant::MergesByHand]);
/// How often the driver looks at the trace.
const SLICE: Duration = Duration::from_millis(1);

/// Where the answer to an operator's request goes once it comes.
type Answer = Arc<Mutex<Option<Reply>>>;

/// The cluster, its clients and the driver of a merge.
pub struct Pair {
    pub(crate) cluster: Cluster,
    stats: SharedStats,
    /// The entries that the driver has proposed, each with its range.
    proposed: Vec<(u64, Command)>,
    /// What the leaders said to each request for a merge.
    // D-267
    requests: Vec<Answer>,
}

impl Pair {
    /// Three nodes that have elected, and three clients at work, on the network and the disk of the
    /// ranges' sweep.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let mut pair = Self::quiet(seed, FAULTS);
        pair.clients_work();
        pair
    }

    /// Adds the three clients.
    fn clients_work(&mut self) {
        for n in 1..=CLIENTS {
            let at = self.cluster.sim.add_node();
            self.client(at, n, raft::Cluster::Node.initial_cache(n), None);
        }
    }

    /// The nodes without a client, on a network that loses and repeats a message with chance
    /// `faults` each. They leave a merge to the driver.
    #[must_use]
    pub fn quiet(seed: u64, faults: f64) -> Self {
        Self::configured(seed, faults, fixture::config)
    }

    /// As [`quiet`](Self::quiet), with each node as `config` has it.
    fn configured(seed: u64, faults: f64, config: impl Fn(u64) -> ServerConfig) -> Self {
        Self::on(seed, faults, |node| {
            let mut config = config(node);
            assert!(
                config.range_variants.is_correct(),
                "the driver's one setting"
            );
            config.range_variants = BY_HAND;
            config
        })
    }

    /// The nodes on that network, each as `config` has it. Those that ship carry a merge on by
    /// themselves.
    fn on(seed: u64, faults: f64, config: impl Fn(u64) -> ServerConfig) -> Self {
        Self::of(seed, faults, 1..=NODES, config)
    }

    /// The same with `servers`. The ranges are on the first three, whoever else there is.
    // D-267
    fn of(
        seed: u64,
        faults: f64,
        servers: std::ops::RangeInclusive<u64>,
        config: impl Fn(u64) -> ServerConfig,
    ) -> Self {
        let mut sim = SimConfig::new(seed);
        sim.net.p_drop = faults;
        sim.net.p_duplicate = faults;
        sim.net.delay_min = Duration::from_millis(1);
        sim.net.delay_max = Duration::from_millis(10);
        sim.fs.latency_min = Duration::from_micros(100);
        sim.fs.latency_max = Duration::from_millis(2);
        let nodes = servers.map(config);
        Self {
            cluster: Cluster::with_sim(sim, nodes, fixture::start),
            stats: SharedStats::default(),
            proposed: Vec::new(),
            requests: Vec::new(),
        }
    }

    /// The sweeps' client `n` on node `at`, on `script` or without end.
    pub(crate) fn client(&self, at: NodeId, n: u64, cache: Cache, script: Option<Script>) {
        let env = self.cluster.sim.env(at);
        env.clone().spawn(
            "client",
            client_with(
                raft::Cluster::Node,
                env,
                (n, NODES),
                self.stats.clone(),
                RangeVariants::correct(),
                ClientKeys {
                    count: KEYS,
                    ..raft::Cluster::Node.client_keys()
                },
                cache,
                script,
            ),
        );
    }

    /// Lets the cluster and its clients run.
    pub fn run_for(&mut self, long: Duration) {
        self.cluster.sim.run_for(long);
    }

    /// `MergeBegin` in [`LEFT`]'s log. Returns its index, which names the attempt.
    pub fn begin(&mut self) -> u64 {
        let command = self.begins();
        self.takes_effect(LEFT, &command, |event| match event {
            TraceEvent::RangeDescriptor {
                range: LEFT,
                state: RangeState::Merging { begun, .. },
                ..
            } => Some(*begun),
            _ => None,
        })
    }

    /// `Subsume` in [`RIGHT`]'s log, for the attempt `begun`. Returns its index.
    pub fn freeze(&mut self, begun: u64) -> u64 {
        let command = self.freezes(begun);
        self.takes_effect(RIGHT, &command, |event| match event {
            TraceEvent::RangeSubsumed {
                range: RIGHT,
                begun: of,
                index,
                ..
            } if *of == begun => Some(*index),
            _ => None,
        })
    }

    /// `MergeAbort` in [`LEFT`]'s log, which gives the attempt `begun` up.
    pub fn abort(&mut self, begun: u64) {
        self.takes_effect(LEFT, &aborts(begun), |event| {
            matches!(event, TraceEvent::RangeMergeAborted { range: LEFT, begun: of, .. }
                if *of == begun)
            .then_some(())
        });
    }

    /// `Unfreeze` in [`RIGHT`]'s log, which ends the freeze at `index`.
    pub fn unfreeze(&mut self, begun: u64, index: u64) {
        self.takes_effect(RIGHT, &unfreezes(begun, index), |event| {
            matches!(event, TraceEvent::RangeUnfrozen { range: RIGHT, subsumed, .. }
                if *subsumed == index)
            .then_some(())
        });
    }

    /// The `MergeBegin` that fits the two ranges as they stand.
    fn begins(&self) -> Command {
        let right = self.descriptor(RIGHT);
        Command::MergeBegin {
            right: RIGHT,
            right_generation: right.generation,
            boundary: right.start,
            voters: right.voters.iter().map(|voter| voter.0).collect(),
        }
    }

    /// The `Subsume` of the attempt `begun` that fits the two ranges as they stand.
    fn freezes(&self, begun: u64) -> Command {
        let right = self.descriptor(RIGHT);
        Command::Subsume {
            into: LEFT,
            into_start: self.descriptor(LEFT).start,
            begun,
            right_generation: right.generation,
            voters: right.voters.iter().map(|voter| voter.0).collect(),
        }
    }

    /// Sends the entries that have taken effect and that `which` takes once more, each to the
    /// leader of its range, as the network can bring a late copy.
    pub fn send_again(&mut self, which: impl Fn(&Command) -> bool) {
        for (range, command) in self.proposed.clone() {
            if which(&command) {
                self.send(range, command);
            }
        }
    }

    /// Asks the leader of `range` to take its last voter out. Returns where its answer goes.
    pub fn ask_for_a_change(&mut self, range: u64) -> Answer {
        let mut voters: Vec<u64> = (1..=NODES).collect();
        voters.pop();
        self.send(range, Command::Change { voters })
    }

    /// Sends `command` to `range`'s leader and waits for nothing. Returns where its answer goes.
    fn send(&mut self, range: u64, command: Command) -> Answer {
        let leader = raft::leader_of_range(&self.cluster.sim, range);
        let merges = matches!(command, Command::RequestMerge { .. });
        let (_, answer) = (self.cluster).send_at(range, command, raft::server_addr(leader));
        if merges {
            self.requests.push(answer.clone());
        }
        answer
    }

    /// Ends a run in which a wait ran out. What the checks name comes first: it can be the reason. Then
    /// come the steps of the merges, by which such a run is read.
    fn give_up(&self, waited_for: &str) -> ! {
        let report = self.so_far();
        let steps = report.steps().join("\n");
        if let Err(violation) = report.check() {
            panic!("{violation}; and {waited_for}\n{steps}");
        }
        panic!("seed {}: {waited_for}\n{steps}", report.seed)
    }

    /// Runs until `operations` of the clients' operations have returned in all.
    fn returns(&mut self, operations: u64) {
        let limit = self.cluster.sim.now() + STEP;
        while self.stats.lock().unwrap().completed < operations {
            if self.cluster.sim.now() >= limit {
                let counted = self.stats.lock().unwrap().clone();
                self.give_up(&format!(
                    "fewer than {operations} operations returned within {STEP:?}: {counted:?}"
                ));
            }
            self.run_for(SLICE);
        }
    }

    /// Ends the run.
    #[must_use]
    pub fn end(self) -> Report {
        self.so_far()
    }

    /// What the run has left until now.
    fn so_far(&self) -> Report {
        let stats = self.stats.lock().unwrap().clone();
        Report {
            seed: self.cluster.sim.seed(),
            records: self.cluster.sim.trace(),
            stats,
            split_open: self.split_open(),
            shrunk: None,
        }
    }

    /// How many requests for a merge were refused until now since a split was open.
    // D-271
    fn split_open(&self) -> usize {
        let open = Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen));
        let answers = self.requests.iter();
        answers
            .filter(|answer| answer.lock().unwrap().as_ref() == Some(&open))
            .count()
    }

    /// `range`'s newest descriptor in the trace.
    fn descriptor(&self, range: u64) -> RangeDescriptor {
        let records = self.cluster.sim.trace();
        // D-280: a range that has gained keys is asked under the generation at which it did.
        let since = gained_at(&records, range);
        let shown = records.iter().filter_map(|record| match &record.event {
            TraceEvent::RangeDescriptor {
                range: of,
                start,
                end,
                generation,
                voters,
                state,
                ..
            } if *of == range => Some(RangeDescriptor {
                range: RangeId(range),
                start: start.clone(),
                end: end.clone(),
                generation: *generation,
                voters: voters.iter().copied().map(ServerId).collect(),
                state: state.clone(),
                since,
            }),
            _ => None,
        });
        shown
            .max_by_key(|own| own.generation)
            .expect("every node states its ranges when it starts")
    }

    /// Proposes `command` to `range`'s leader, and again after every [`AGAIN`], until `shown` has
    /// found its effect in a record of every node. Returns what it found.
    fn takes_effect<T>(
        &mut self,
        range: u64,
        command: &Command,
        shown: impl Fn(&TraceEvent) -> Option<T>,
    ) -> T {
        let every: Vec<u64> = (1..=NODES).collect();
        self.takes_effect_on(&every, range, command, shown)
    }

    /// As [`takes_effect`](Self::takes_effect), with a record of each of `servers`.
    fn takes_effect_on<T>(
        &mut self,
        servers: &[u64],
        range: u64,
        command: &Command,
        shown: impl Fn(&TraceEvent) -> Option<T>,
    ) -> T {
        let on = |server: &u64| self.cluster.node(*server).0;
        let on: Vec<NodeId> = servers.iter().map(on).collect();
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STEP;
        while self.cluster.sim.now() < limit {
            self.send(range, command.clone());
            let mut nodes = Vec::new();
            let found = watch(&mut self.cluster.sim, from, AGAIN, SLICE, |record| {
                let node = record.node.filter(|node| on.contains(node))?;
                let found = shown(&record.event)?;
                if !nodes.contains(&node) {
                    nodes.push(node);
                }
                (nodes.len() == on.len()).then_some(found)
            });
            if let Some(found) = found {
                self.proposed.push((range, command.clone()));
                return found;
            }
        }
        self.give_up(&format!(
            "{command:?} did not take effect on every node of {servers:?} within {STEP:?}"
        ))
    }
}

/// Who proposed the `Unfreeze` that ended a freeze.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Freer {
    /// The coordinator of the attempt on this node, which asked the leader of the frozen range.
    Coordinator(u64),
    /// The frozen range's leader by itself: it found out that the attempt had been given up.
    OwnLeader,
    /// The driver of the run.
    Driver,
}

/// The generation at which `range` last gained keys, or zero if it never did: the trace has no such number,
/// and a merge alone moves a range's end to the right.
// D-280
fn gained_at(records: &[TraceRecord], range: u64) -> u64 {
    let mut ends: BTreeMap<u64, &Bytes> = BTreeMap::new();
    for record in records {
        if let TraceEvent::RangeDescriptor {
            range: of,
            end,
            generation,
            ..
        } = &record.event
            && *of == range
        {
            ends.insert(*generation, end);
        }
    }
    let pairs = ends.iter().zip(ends.iter().skip(1));
    let gains = pairs.filter(|((_, before), (_, after))| before < after);
    gains
        .map(|(_, (generation, _))| *generation)
        .next_back()
        .unwrap_or(0)
}

/// The `MergeAbort` that gives the attempt `begun` up.
fn aborts(begun: u64) -> Command {
    Command::MergeAbort {
        right: RIGHT,
        begun,
    }
}

/// The `Unfreeze` that ends the freeze at `index`.
fn unfreezes(begun: u64, index: u64) -> Command {
    Command::Unfreeze {
        from: LEFT,
        begun,
        index,
    }
}

/// What a run left.
pub struct Report {
    /// The run's seed.
    pub seed: u64,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// What its clients counted.
    pub stats: ClientStats,
    /// How many of the operator's requests for a merge were refused since the left range or the right one
    /// had an open split (SHARD.md §6).
    // D-267
    pub split_open: usize,
    /// The range that the operator left with two voters on purpose, if it did.
    // D-285
    pub shrunk: Option<u64>,
}

impl Report {
    /// The checks of the split's directed runs, checks 12 and 22's clause on a merge (SHARD.md §8),
    /// and one linearizability check over every client's operations.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let named = |violation: String| format!("seed {}: {violation}", self.seed);
        crate::split::checked(self.seed, &self.records, self.shrunk)?;
        let merges = self.merges();
        merges.verdict().map_err(named)?;
        merges.change_verdict().map_err(named)?;
        self.proposals().verdict().map_err(named)?;
        self.linearizable()
    }

    /// Every fold of the range layer over the whole run, each of which can be asked by itself.
    // D-267
    #[must_use]
    pub fn folds(&self) -> Checker {
        let mut checker = Checker::new(true);
        for record in &self.records {
            checker.push(record);
        }
        checker
    }

    /// Whether the clients' history alone can be put in one order, key by key.
    ///
    /// # Errors
    ///
    /// The violation, with the seed.
    pub fn linearizable(&self) -> Result<(), String> {
        crate::lin::check(&crate::lin::History::from_trace(&self.records))
            .map_err(|violation| format!("seed {}: {violation}", self.seed))
    }

    /// The merges and the freezes that the trace shows.
    #[must_use]
    pub fn merges(&self) -> Merges {
        merges(&self.records)
    }

    /// The proposals by which coordinators end their attempts.
    #[must_use]
    pub fn proposals(&self) -> Proposals {
        proposals(&self.records)
    }

    /// Every step of a merge that a node took, one line each.
    fn steps(&self) -> Vec<String> {
        let of_a_merge = |record: &&TraceRecord| {
            matches!(
                record.event,
                TraceEvent::RangeDescriptor {
                    range: LEFT | RIGHT,
                    ..
                } | TraceEvent::RangeMergeProposed { .. }
                    | TraceEvent::RangeSubsumed { .. }
                    | TraceEvent::RangeMergeAborted { .. }
                    | TraceEvent::RangeUnfrozen { .. }
            )
        };
        let steps = self.records.iter().filter(of_a_merge);
        steps
            .map(|record| format!("{:?} {:?} {:?}", record.at, record.node, record.event))
            .collect()
    }

    /// Who proposed the `Unfreeze` that ended each freeze of [`RIGHT`], by the index of its `Subsume`.
    #[must_use]
    pub fn freed_by(&self) -> BTreeMap<u64, Freer> {
        let mut proposed = BTreeMap::new();
        let mut applied = BTreeMap::new();
        let mut unfrozen = BTreeMap::new();
        for record in &self.records {
            match record.event {
                TraceEvent::RaftProposed {
                    range: RIGHT,
                    client,
                    index,
                    term,
                    ..
                } => {
                    proposed.insert((index, term), client);
                }
                TraceEvent::RaftApply {
                    range: RIGHT,
                    index,
                    entry_term,
                    ..
                } => {
                    applied.insert(index, entry_term);
                }
                TraceEvent::RangeUnfrozen {
                    range: RIGHT,
                    subsumed,
                    index,
                    ..
                } => {
                    unfrozen.insert(subsumed, index);
                }
                _ => {}
            }
        }
        let who = |index: u64| {
            let client = proposed[&(index, applied[&index])];
            let on = |of: fn(ServerId) -> u64| {
                let mut nodes = 1..=NODES;
                nodes.find(|node| of(ServerId(*node)) == client)
            };
            if let Some(node) = on(merge_client) {
                Freer::Coordinator(node)
            } else if on(merge_tick_client).is_some() {
                Freer::OwnLeader
            } else {
                Freer::Driver
            }
        };
        unfrozen
            .into_iter()
            .map(|(subsumed, index)| (subsumed, who(index)))
            .collect()
    }

    /// For how long [`RIGHT`] had had its leader at `at`: `None` if that is `lost`, which is cut off.
    #[must_use]
    pub fn led_for(&self, at: Instant, lost: u64) -> Option<Duration> {
        let mut before = self.records.iter().rev().filter(|record| record.at <= at);
        let (leader, since) = before.find_map(|record| match record.event {
            TraceEvent::RaftLeader {
                server,
                range: RIGHT,
                ..
            } => Some((server, record.at)),
            _ => None,
        })?;
        (leader != lost).then(|| at.duration_since(since))
    }

    /// The part of the run in which a freeze is timed: all of it. A node that is cut off in it counts
    /// like any other.
    ///
    /// # Panics
    ///
    /// If the trace is empty.
    #[must_use]
    pub fn whole(&self) -> AfterHeal {
        AfterHeal {
            healed: self.records.first().expect("a trace").at,
            until: self.records.last().expect("a trace").at,
        }
    }

    /// The client commands that applied as nothing because their range was frozen.
    #[must_use]
    pub fn applied_frozen(&self) -> usize {
        let frozen = |record: &&TraceRecord| {
            matches!(&record.event, TraceEvent::RaftApply { effect, .. }
                if *effect == ApplyEffect::Frozen)
        };
        self.records.iter().filter(frozen).count()
    }

    /// The entries of a merge that applied as nothing on [`LEFT`] or [`RIGHT`], each counted once:
    /// those that came late, or a second time.
    #[must_use]
    pub fn applied_as_nothing(&self) -> usize {
        let refused = |record: &TraceRecord| match &record.event {
            TraceEvent::RaftApply {
                range: range @ (LEFT | RIGHT),
                index,
                effect: ApplyEffect::Refused,
                ..
            } => Some((*range, *index)),
            _ => None,
        };
        let entries: std::collections::BTreeSet<_> =
            self.records.iter().filter_map(refused).collect();
        entries.len()
    }

    /// How many entries that client `n` sent took effect in [`RIGHT`], each counted once.
    fn effects_of(&self, n: u64) -> usize {
        let mut proposed = Vec::new();
        let mut applied = std::collections::BTreeSet::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::RaftProposed {
                    range: RIGHT,
                    client,
                    index,
                    ..
                } if client >> 32 == n => proposed.push(*index),
                TraceEvent::RaftApply {
                    range: RIGHT,
                    index,
                    effect: ApplyEffect::Applied,
                    ..
                } if proposed.contains(index) => {
                    applied.insert(*index);
                }
                _ => {}
            }
        }
        applied.len()
    }

    /// How long after `since` the first operation returned to a client that asked for it after
    /// `since` on a key of `range`: `None` if none did.
    #[must_use]
    pub fn serves_after(&self, range: u64, since: Instant) -> Option<Duration> {
        let mut asked = Vec::new();
        let after = self.records.iter().filter(|record| record.at >= since);
        for record in after {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op }
                    if node_range_of_key(op.key()) == range =>
                {
                    asked.push((*client, *seq));
                }
                TraceEvent::ClientReturn { client, seq, .. }
                    if asked.contains(&(*client, *seq)) =>
                {
                    return Some(record.at.duration_since(since));
                }
                _ => {}
            }
        }
        None
    }
}

/// Two attempts at a merge that are given up while the clients work: each begins, freezes
/// [`RIGHT`] for `held` and 20 ms, aborts and frees it. Then a second in which both ranges serve.
///
/// While [`RIGHT`] is frozen, each range is asked for a change of its voters, and every entry so
/// far comes a second time. After each thaw the aborts and the unfreezes come once more. A late
/// `MergeBegin` or `Subsume` would take effect there: it begins or freezes anew, and only a
/// coordinator ends that (SHARD.md §6).
#[must_use]
pub fn frozen_and_freed_twice(seed: u64, held: Duration) -> Report {
    let mut pair = Pair::new(seed);
    pair.run_for(Duration::from_millis(300));
    for _ in 0..2 {
        let begun = pair.begin();
        let index = pair.freeze(begun);
        pair.ask_for_a_change(LEFT);
        pair.ask_for_a_change(RIGHT);
        pair.send_again(|_| true);
        pair.run_for(LANDS + held);
        pair.abort(begun);
        pair.unfreeze(begun, index);
        pair.send_again(|command| {
            matches!(
                command,
                Command::MergeAbort { .. } | Command::Unfreeze { .. }
            )
        });
        pair.run_for(Duration::from_millis(300));
    }
    pair.run_for(Duration::from_secs(1));
    pair.end()
}

/// The key of the write that the network doubles, in [`RIGHT`].
const DOUBLED: &str = "k2";
/// The writer, whose clock runs so slowly that its wait after a refusal takes two thirds of a
/// second, and its patience two seconds. An abort and an unfreeze fit into the wait.
const WRITER: u64 = 1;
const WRITER_DRIFT: i64 = -970_000;
/// Far shorter than a message's shortest way, and longer than a request takes to leave its socket.
const FINE: Duration = Duration::from_micros(100);

/// What the network's second copy of a write did.
pub struct Doubled {
    /// The run.
    pub run: Report,
    /// How many entries of the writer's took effect in [`RIGHT`].
    pub effects: usize,
    /// Whether the copy reached the server.
    pub copied: bool,
}

/// A write that the network brings twice around a freeze, on a network without other faults.
///
/// 1. [`RIGHT`] is frozen. The writer puts one of its keys at its leader, and the network keeps a
///    second copy. The first one is refused.
/// 2. The attempt is given up and the range is freed. The writer's put goes again and returns.
/// 3. A second client reads it and puts a value of its own.
/// 4. The kept copy arrives, and a third client reads the key.
///
/// The writer may take a new number only after a final refusal ([`ananke_shard::once::is_final`]).
/// If it took the frozen range's for one, the server would propose the copy as a new write: two
/// effects, and the second client's value is gone. It would ask meta first, so its cache holds that
/// range and its leader: one round trip, where a pause of 20 ms on its clock would end its patience.
#[must_use]
pub fn doubled_write(seed: u64) -> Doubled {
    let mut pair = Pair::quiet(seed, 0.0);
    let begun = pair.begin();
    let index = pair.freeze(begun);
    let leader = raft::leader_of_range(&pair.cluster.sim, RIGHT);
    let server = pair.cluster.node(leader).0;
    let writer = pair.cluster.sim.add_node_with_clock(0, WRITER_DRIFT);
    let others = pair.cluster.sim.add_node();
    let key = || Bytes::from_static(DOUBLED.as_bytes());
    let put = |value: &'static str| Scripted {
        op: ClientOp::Put {
            key: key(),
            value: Bytes::from_static(value.as_bytes()),
        },
        first: Some(leader),
    };
    let get = || Scripted::op(ClientOp::Get { key: key() });
    let cache = || Cache::seeded(&raft::node_descriptors());
    let mut knows_meta = cache();
    knows_meta.learn(&pair.descriptor(META_RANGE.get()));
    let answers = raft::leader_of_range(&pair.cluster.sim, META_RANGE.get());
    knows_meta.set_hint(META_RANGE, ServerId(answers));
    let from = pair.cluster.sim.trace_len();
    pair.client(writer, WRITER, knows_meta, Some(vec![put("w")]));
    let sim = &mut pair.cluster.sim;
    let sent = |record: &TraceRecord| {
        matches!(&record.event, TraceEvent::MessageSent { from, to, .. }
            if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader))
        .then_some(())
    };
    watch(sim, from, AGAIN, FINE, sent).expect("the writer sends its put");
    sim.run_for(FINE);
    assert_eq!(sim.copy_frames(writer, server), 1, "seed {seed}: no copy");
    let refused = |record: &TraceRecord| {
        matches!(record.event, TraceEvent::ClientMismatch { .. }).then_some(())
    };
    watch(sim, from, STEP, SLICE, refused).expect("the frozen range refuses the put");
    pair.abort(begun);
    pair.unfreeze(begun, index);
    pair.returns(1);
    pair.client(others, 2, cache(), Some(vec![get(), put("v")]));
    pair.returns(3);
    assert_eq!(
        raft::leader_of_range(&pair.cluster.sim, RIGHT),
        leader,
        "seed {seed}: the copy comes to a server that leads no more"
    );
    let from = pair.cluster.sim.trace_len();
    let released = pair.cluster.sim.release_frames(writer, server);
    assert_eq!(released, 1, "seed {seed}: no copy was kept");
    let arrived = |record: &TraceRecord| {
        matches!(&record.event, TraceEvent::MessageDelivered { from, to, .. }
            if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader))
        .then_some(())
    };
    let copied = watch(&mut pair.cluster.sim, from, STEP, SLICE, arrived).is_some();
    pair.run_for(Duration::from_millis(500));
    pair.client(others, 3, cache(), Some(vec![get()]));
    pair.returns(4);
    let run = pair.end();
    Doubled {
        effects: run.effects_of(WRITER),
        run,
        copied,
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use ananke_env::{File, FileSystem, OpenOptions, RealEnv};

    use super::*;

    /// The sources of the simulator that hold one of `words`, by their paths.
    fn sources_with(words: [&str; 2]) -> Vec<String> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        RealEnv::run(|env| async move {
            let fs = env.fs();
            let (mut found, mut open) = (Vec::new(), vec![root.to_path_buf()]);
            while let Some(path) = open.pop() {
                if path.extension().is_some_and(|kind| kind == "rs") {
                    let file = fs.open(&path, OpenOptions::new().read(true)).await;
                    let file = file.expect("a source");
                    let size = usize::try_from(file.size().await.expect("a size")).expect("small");
                    let text = file.read_at(0, size).await.expect("its text");
                    let text = std::str::from_utf8(&text).expect("text");
                    if words.iter().any(|word| text.contains(word)) {
                        let under = path.strip_prefix(root).expect("under the root");
                        found.push(under.to_string_lossy().into_owned());
                    }
                } else if let Ok(names) = fs.read_dir(&path).await {
                    open.extend(names.iter().map(|name| path.join(name)));
                }
            }
            found.sort();
            found
        })
    }

    /// A range gains keys where its end moves to the right. A split, an abort and a statement that repeats an
    /// older generation change nothing of that.
    // D-280
    #[test]
    fn a_range_gains_keys_at_the_generation_that_moves_its_end_to_the_right() {
        let stated = |range, generation, end: &'static str| TraceRecord {
            at: Instant::from_nanos(0),
            decided: Instant::from_nanos(0),
            node: None,
            event: TraceEvent::RangeDescriptor {
                range,
                index: 0,
                applied: 0,
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(end.as_bytes()),
                generation,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        };
        let split = [
            stated(LEFT, 1, "z"),
            stated(LEFT, 2, "m"),
            stated(RIGHT, 9, "zz"),
        ];
        assert_eq!(gained_at(&split, LEFT), 0);
        let merged = [
            stated(LEFT, 3, "m"),
            stated(LEFT, 4, "z"),
            stated(LEFT, 2, "m"),
        ];
        let merged = [&split[..], &merged[..]].concat();
        assert_eq!(gained_at(&merged, LEFT), 4);
        let again = [&merged[..], &[stated(LEFT, 5, "k")]].concat();
        assert_eq!(gained_at(&again, LEFT), 4);
    }

    /// **Only the runs by hand have nodes that carry no merge on.** A coordinator's runs are on the range
    /// layer as it ships, and so is the ranges' sweep, whose nodes both take. No other source of the
    /// simulator names the setting, and none makes a set of every variant there is.
    #[test]
    fn no_other_run_leaves_a_merge_to_its_driver() {
        let sets = |pair: Pair| {
            let nodes = pair.cluster.nodes.iter();
            nodes
                .map(|(_, config)| config.range_variants)
                .collect::<Vec<_>>()
        };
        assert_eq!(BY_HAND.to_string(), "MergesByHand");
        assert_eq!(sets(Pair::new(0)), [BY_HAND; 3]);
        let configured = Pair::configured(0, 0.0, fixture::config);
        assert_eq!(sets(configured), [BY_HAND; 3]);
        assert_eq!(sets(Pair::merging(0)), [RangeVariants::correct(); 3]);
        assert!(fixture::config(1).range_variants.is_correct());
        assert_eq!(
            sources_with(["MergesByHand", "RangeVariant::BUGS"]),
            ["merge.rs"]
        );
    }
}

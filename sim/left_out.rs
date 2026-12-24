//! A change of the voters that stops half way (D-213), and a leader that an answer deposes
//! (D-219).
//!
//! **The unfinished change (#349, D-213).** A server uses the latest configuration in its log,
//! committed or not. A leader that goes away in the middle of a change can leave the best log
//! on a server that its latest configuration leaves out. The others lose to that log. If the
//! server may not stand either, the range has no leader, although a majority of each side of
//! the change is up. The rule (RAFT.md §1) is that such a server stands until it knows that
//! the range can do without it. It is asked here in three ways:
//!
//! - [`world`]: random worlds of bare cores, no simulator, with one change that a random stop
//!   cuts short. In the end a world has a leader exactly where the majority rule of the sweeps
//!   calls a range live (D-186): some server that is up has, on each side of its own
//!   configuration, a majority of voters that are up and whose logs are not ahead of its own.
//!   In the core as built before D-213 one world in two hundred has no leader for good, so a
//!   seed runs [`WORLDS`] of them. The worlds have no snapshots, no lost stores and no clocks
//!   that differ. The tests of the core have the first two (`tests/membership.rs` of
//!   ananke-raft), and the clusters below have the clocks.
//! - [`unfinished`]: the dead end built on purpose on every seed, on the one-group server and
//!   on the node. The last configuration reaches the server that leaves, and no other, and
//!   then the leader is gone for the hold.
//! - [`started_again`]: a server that knows that it is out crashes and starts again, on both. A
//!   restart keeps what it had applied, and forgets what else it knew to be committed. So it is
//!   silent if it had applied its removal, and stands if it had not.
//!
//! `Variant::LeftOutNeverStands`, the core as built before, has no leader for the whole hold.
//! `Variant::LeftOutCountsItself`, a left-out server that counts its own vote, elects two
//! leaders of one term in some of the worlds.
//!
//! A server that may not stand is still needed for its vote. So no server goes on naming a
//! leader that it has not heard for [`NAMED_UNHEARD`] (#368). `Variant::SilentServerKeepsItsLeader`
//! does. It refuses most pre-votes, and makes a few worlds wait for longer than [`PATIENCE`].
//!
//! **The deposed leader (#353, D-219).** [`handed_over`] hands the lead over and keeps the old
//! leader from hearing its successor: the third server, which has voted, tells it of the new
//! term. The correct leader then waits an election timeout. `Variant::DeposedLeaderStandsAtOnce`
//! stands at its next tick, with the timer it had in office, and takes the lead back.
//!
//! The directed runs lose no message at random, rot no bit and are scheduled uniformly, since
//! each is a claim about time (D-016). Delays, reordering, duplicates and clocks that differ
//! stay.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{ApplyEffect, Environment, Instant, Network, NodeId, Socket, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::client::Request;
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variants};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::message::{self, Message};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::run as run_server;
use ananke_raft::types::{Configuration, Index, Payload, ServerId, Term};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;
use moirae_sched::{Pcg32, Policy};

use crate::membership::{self, INITIAL_VOTERS, SERVERS};
use crate::raft::{Cluster, ELECTION_MIN, admin_addr, leader_of_range, server_addr};

// ------------------------------------------------------------------ worlds of bare cores

/// How many worlds a seed runs: seed `s` runs the worlds `s * WORLDS` and up.
pub const WORLDS: u64 = 100;
/// The servers of a world. The first three are its first voters.
const MEMBERS: u64 = 6;
/// How long a world waits for a leader once its faults are over and two windows of check quorum
/// have passed, in ticks: ten maximum election timeouts, the bound of the sweeps' own liveness
/// check.
pub const PATIENCE: u64 = 200;
/// Two windows of check quorum, in ticks.
const WINDOWS: u64 = 20;
/// For how long a server of a world may name a leader that it does not hear, in ticks: two
/// maximum election timeouts. Its timer runs out after one at the most, and the vote that it
/// gives in that leader's own term starts the timer once more. A world doubles no message. A
/// network that does can bring a copy of the request late, and each copy that is granted starts
/// the timer again.
pub const NAMED_UNHEARD: u64 = 40;
/// The most steps a world takes between the change's request and the stop. A change of three
/// voters takes about thirty deliveries.
const STEPS: u64 = 60;
/// The most ticks a world spends with its links cut at random after the stop.
const APART: u64 = 60;
/// The most messages a world takes off the wire. A world takes some thousands, so one that
/// takes this many never comes to rest, and its test fails and does not hang.
const MAIL: u64 = 1_000_000;

/// What became of one world.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct World {
    /// Its number.
    pub number: u64,
    /// Whether, once the wait for a leader is over, some server that is up has, on each side of
    /// its own configuration, a majority of voters that are up and whose logs are not ahead of
    /// its own: what D-186's majority rule asks of a range.
    pub live: bool,
    /// Whether, when the faults ended, the best log that was up was only on servers that its
    /// configuration leaves out.
    pub left_out_ahead: bool,
    /// The elections that a server won which its configuration left out.
    pub left_out_led: usize,
    /// The first server that named a leader that it had not heard for [`NAMED_UNHEARD`], if one
    /// did.
    pub vouched: Option<u64>,
    /// Ticks from the end of the faults to a leader that is a voter of a plain configuration
    /// and has committed its whole log.
    pub settled_in: Option<u64>,
    /// What checks 1 to 4 and 13 say of everything the world traced.
    pub verdict: Result<(), String>,
}

impl World {
    /// Whether the world has no leader although the majority rule calls it live. A world that
    /// broke a check is over at that instant and is not asked.
    #[must_use]
    pub fn dead(&self) -> bool {
        self.verdict.is_ok() && self.live && self.settled_in.is_none()
    }

    /// Raft's own checks, a leader exactly where the majority rule asks for one, and nobody who
    /// goes on naming a leader that it no longer hears.
    ///
    /// # Errors
    ///
    /// The first check that fails, naming the world.
    pub fn check(&self) -> Result<(), String> {
        let number = self.number;
        self.verdict
            .clone()
            .map_err(|why| format!("world {number}: {why}"))?;
        if self.dead() {
            return Err(format!(
                "world {number}: no leader in {PATIENCE} ticks although a server could be \
                 granted a majority on each side of its own configuration"
            ));
        }
        if !self.live && self.settled_in.is_some() {
            return Err(format!(
                "world {number}: a leader, although the majority rule finds nobody to elect"
            ));
        }
        if let Some(server) = self.vouched {
            return Err(format!(
                "world {number}: server {server} names a leader that it has not heard for \
                 {NAMED_UNHEARD} ticks"
            ));
        }
        Ok(())
    }
}

/// The worlds of `seed`.
#[must_use]
pub fn worlds(seed: u64, variants: impl Into<Variants>) -> Vec<World> {
    let variants = variants.into();
    (seed * WORLDS..(seed + 1) * WORLDS)
        .map(|number| world(number, variants))
        .collect()
}

/// One world: a leader of three, in half of the worlds one whole change of the voters, then
/// one change that a random stop cuts short, then servers down and links cut at random, and
/// then the wait.
#[must_use]
pub fn world(number: u64, variants: impl Into<Variants>) -> World {
    let mut bench = Bench::new(number, variants.into());
    let first = 1 + bench.rng.below(INITIAL_VOTERS);
    bench.elect(first);
    if bench.rng.below(2) == 0 {
        bench.whole_change();
    }
    bench.cut_short();
    let left_out_ahead = bench.left_out_ahead();
    // A leader that lost its majority in the stop leads on for two windows of check quorum at
    // most, and is not the leader the world is asked for.
    for _ in 0..WINDOWS {
        bench.tick();
    }
    let settled_in = bench.settle(PATIENCE).map(|ticks| WINDOWS + ticks);
    World {
        number,
        live: bench.live(),
        left_out_ahead,
        left_out_led: bench.left_out_led,
        vouched: bench.vouched,
        settled_in,
        verdict: bench.checker.verdict(),
    }
}

/// The cores of one world, the mail between them and the checks over what they trace.
struct Bench {
    rng: Pcg32,
    variants: Variants,
    up: BTreeMap<u64, Raft>,
    /// The servers that are down, each with what its store holds.
    down: BTreeMap<u64, Raft>,
    mail: Vec<(u64, u64, Message)>,
    /// Answers of servers that left, on the wire until the next change.
    late: Vec<(u64, u64, Message)>,
    /// The links that carry nothing, both ways, the lower server first.
    cut: BTreeSet<(u64, u64)>,
    checker: Checker,
    left_out_led: usize,
    /// How many messages were taken off the wire.
    taken: u64,
    /// For how many ticks each server has not heard the leader that it names.
    unheard: BTreeMap<u64, u64>,
    vouched: Option<u64>,
}

impl Bench {
    fn new(number: u64, variants: Variants) -> Self {
        let mut bench = Self {
            rng: moirae_sched::stream(number, "left-out"),
            variants,
            up: BTreeMap::new(),
            down: BTreeMap::new(),
            mail: Vec::new(),
            late: Vec::new(),
            cut: BTreeSet::new(),
            checker: Checker::for_membership(
                usize::try_from(INITIAL_VOTERS).expect("small"),
                RaftConfig::default().election_ticks.0,
            ),
            left_out_led: 0,
            taken: 0,
            unheard: BTreeMap::new(),
            vouched: None,
        };
        for id in 1..=MEMBERS {
            bench.start(id, None);
        }
        bench
    }

    /// Starts `id` on what `store` held: the term, the vote, the log and the applied index.
    /// The commit index is on no disk.
    fn start(&mut self, id: u64, store: Option<&Raft>) {
        let voters: Vec<ServerId> = (1..=INITIAL_VOTERS).map(ServerId).collect();
        let initial = if id <= INITIAL_VOTERS {
            Configuration::of(&voters)
        } else {
            Configuration::default()
        };
        let config = RaftConfig {
            variants: self.variants,
            max_batch: 1,
            snapshot_threshold: 1 << 30,
            ..RaftConfig::default()
        };
        let seed = self.rng.next_u64();
        let mut core = match store {
            None => Raft::new(ServerId(id), initial, config, seed),
            Some(old) => Raft::restore(
                ServerId(id),
                initial,
                config,
                seed,
                old.term(),
                old.vote(),
                old.log().to_vec(),
            ),
        };
        let outputs = core.step(Input::Applied(store.map_or(0, Raft::applied)));
        assert!(outputs.is_empty(), "a start has nothing to say");
        self.up.insert(id, core);
    }

    /// Whether a check has failed. Such a world is over: no core of it steps or applies any
    /// more. Two leaders of one term can answer each other for ever without a tick, and a
    /// server can lack an entry that it had committed.
    fn broken(&self) -> bool {
        self.checker.verdict().is_err()
    }

    fn step(&mut self, id: u64, input: Input) {
        if self.broken() {
            return;
        }
        let Some(core) = self.up.get_mut(&id) else {
            return;
        };
        let ticks = u64::from(matches!(input, Input::Tick));
        let hears = match &input {
            Input::Message {
                from,
                message: Message::AppendEntries { .. },
                ..
            } => Some(*from),
            _ => None,
        };
        for output in core.step(input) {
            match output {
                Output::Send { to, message } => self.mail.push((id, to.0, message)),
                Output::Trace(event) => {
                    if matches!(event, TraceEvent::RaftLeader { .. })
                        && !core.membership().is_voter(ServerId(id))
                    {
                        self.left_out_led += 1;
                    }
                    self.checker.push(Traced::new(Some(id), &event));
                }
                _ => {}
            }
        }
        let names = core.leader();
        let unheard = self.unheard.entry(id).or_default();
        *unheard = if hears.is_some() && hears == names {
            0
        } else {
            *unheard + ticks
        };
        if *unheard > NAMED_UNHEARD && names.is_some_and(|leader| leader.0 != id) {
            self.vouched.get_or_insert(id);
        }
    }

    /// Applies at `id` through `through`, and traces it as the server does.
    fn apply(&mut self, id: u64, through: Index) {
        if self.broken() {
            return;
        }
        let Some(core) = self.up.get(&id) else {
            return;
        };
        let entries = core.applied() + 1..=through;
        if entries.is_empty() {
            return;
        }
        for index in entries {
            let entry = core.entry(index).expect("a committed entry is in the log");
            let event = TraceEvent::RaftApply {
                server: id,
                range: SINGLE_GROUP,
                index,
                entry_term: entry.term,
                hash: entry.payload.hash(),
                key: None,
                effect: match entry.payload {
                    Payload::Noop | Payload::Config(_) => ApplyEffect::None,
                    Payload::Command(_) => ApplyEffect::Applied,
                },
            };
            self.checker.push(Traced::new(Some(id), &event));
        }
        self.step(id, Input::Applied(through));
    }

    fn crash(&mut self, id: u64) {
        let Some(core) = self.up.remove(&id) else {
            return;
        };
        let node = NodeId::new(u32::try_from(id).expect("small"));
        self.checker
            .push(Traced::new(Some(id), &TraceEvent::NodeCrashed { node }));
        self.down.insert(id, core);
    }

    fn restart(&mut self, id: u64) {
        let store = self.down.remove(&id).expect("it is down");
        self.start(id, Some(&store));
    }

    /// Takes one message in flight off the wire, any of them.
    fn take(&mut self) -> Option<(u64, u64, Message)> {
        if self.mail.is_empty() {
            return None;
        }
        self.taken += 1;
        assert!(
            self.taken < MAIL,
            "the cores never stop answering each other"
        );
        let at = self.rng.below(self.mail.len() as u64);
        Some(self.mail.swap_remove(usize::try_from(at).expect("small")))
    }

    /// Hands one message to its receiver, unless the link is cut or the receiver is down.
    fn hand(&mut self, (from, to, message): (u64, u64, Message)) {
        if self.cut.contains(&(from.min(to), from.max(to))) {
            return;
        }
        let from = ServerId(from);
        self.step(
            to,
            Input::Message {
                from,
                message,
                now: 0,
            },
        );
    }

    /// Delivers until nothing is in flight, in any order.
    fn deliver_all(&mut self) {
        while let Some(mail) = self.take() {
            self.hand(mail);
        }
    }

    /// One tick of every server that is up, everything they say delivered, and everything
    /// that commits applied.
    fn tick(&mut self) {
        let ids: Vec<u64> = self.up.keys().copied().collect();
        for &id in &ids {
            self.step(id, Input::Tick);
        }
        self.deliver_all();
        for id in ids {
            self.apply(id, self.up[&id].commit());
        }
    }

    /// The leader that is a voter of a plain configuration and has committed its whole log.
    fn settled(&self) -> Option<u64> {
        self.up
            .iter()
            .find(|(id, core)| {
                core.role() == Role::Leader
                    && core.membership().new_voters.is_none()
                    && core.membership().is_voter(ServerId(**id))
                    && core.commit() == core.last_index()
            })
            .map(|(&id, _)| id)
    }

    /// Ticks until such a leader is there; how many it took.
    fn settle(&mut self, most: u64) -> Option<u64> {
        for ticks in 0..=most {
            if self.broken() {
                return None;
            }
            if self.settled().is_some() {
                return Some(ticks);
            }
            self.tick();
        }
        None
    }

    /// Makes `id` the first leader: nobody else's clock runs.
    fn elect(&mut self, id: u64) {
        for _ in 0..PATIENCE {
            if self.settled() == Some(id) {
                return self.tick();
            }
            self.step(id, Input::Tick);
            self.deliver_all();
        }
        panic!("server {id} alone has a clock that runs, and does not lead in {PATIENCE} ticks");
    }

    /// One to four voters that are not the ones in force at `leader`.
    fn draw_voters(&mut self, leader: u64) -> Vec<ServerId> {
        loop {
            let size = 1 + self.rng.below(4);
            let mut voters = BTreeSet::new();
            while (voters.len() as u64) < size {
                voters.insert(ServerId(1 + self.rng.below(MEMBERS)));
            }
            let voters: Vec<ServerId> = voters.into_iter().collect();
            if voters != self.up[&leader].membership().voters {
                return voters;
            }
        }
    }

    /// One change to its end. Each answer of a server that leaves is late with one chance in
    /// two: it arrives during the next change.
    fn whole_change(&mut self) {
        let leader = self.settled().expect("the first leader");
        let voters = self.draw_voters(leader);
        self.step(leader, Input::Change(voters.clone()));
        for _ in 0..PATIENCE {
            while let Some(mail) = self.take() {
                let leaves = mail.1 == leader && !voters.contains(&ServerId(mail.0));
                if leaves && self.rng.below(2) == 0 {
                    self.late.push(mail);
                } else {
                    self.hand(mail);
                }
            }
            let core = &self.up[&leader];
            if core.role() != Role::Leader || !core.changing() {
                break;
            }
            self.step(leader, Input::Tick);
        }
        self.tick();
    }

    /// The change under test, and the stop.
    fn cut_short(&mut self) {
        let Some(leader) = self.settle(PATIENCE).and_then(|_| self.settled()) else {
            assert!(self.broken(), "a leader after a whole change");
            return;
        };
        self.mail.append(&mut self.late);
        let voters = self.draw_voters(leader);
        self.step(leader, Input::Change(voters));
        let ids: Vec<u64> = self.up.keys().copied().collect();
        for _ in 0..self.rng.below(STEPS) {
            let any = ids[usize::try_from(self.rng.below(ids.len() as u64)).expect("small")];
            match self.rng.below(20) {
                0..=13 => {
                    if let Some(mail) = self.take() {
                        self.hand(mail);
                    }
                }
                // Lost.
                14 | 15 => drop(self.take()),
                16 | 17 => self.step(leader, Input::Tick),
                18 => self.apply(any, self.up[&any].commit()),
                _ => self.step(any, Input::Tick),
            }
        }
        // The stop. The leader goes away or starts again, and so may any other.
        self.mail.clear();
        for id in ids {
            let (stays_down, starts_again) = if id == leader {
                (self.rng.below(3) != 0, true)
            } else {
                match self.rng.below(6) {
                    0 => (true, true),
                    1 => (false, true),
                    _ => (false, false),
                }
            };
            if starts_again {
                self.crash(id);
                if !stays_down {
                    self.restart(id);
                }
            }
        }
        // Links cut at random for a while, so that two parts of the group go their own way.
        for one in 1..=MEMBERS {
            for other in one + 1..=MEMBERS {
                if self.rng.below(2) == 0 {
                    self.cut.insert((one, other));
                }
            }
        }
        for _ in 0..self.rng.below(APART) {
            self.tick();
        }
        self.cut.clear();
    }

    /// Whether the best log that is up is only on servers that its configuration leaves out.
    fn left_out_ahead(&self) -> bool {
        let best = self.up.values().map(log_end).max();
        self.up
            .values()
            .filter(|core| Some(log_end(core)) == best)
            .all(|core| !core.membership().is_voter(core.id()))
    }

    /// The majority rule of the sweeps, asked of the servers that are up (D-186).
    fn live(&self) -> bool {
        self.up.values().any(|candidate| {
            let grant: Vec<ServerId> = self
                .up
                .values()
                .filter(|core| log_end(core) <= log_end(candidate))
                .map(Raft::id)
                .collect();
            candidate.membership().has_majority(&grant)
        })
    }
}

/// Where a log ends, in the order a voter compares two of them.
fn log_end(core: &Raft) -> (Term, Index) {
    (core.last_term(), core.last_index())
}

// --------------------------------------------------------------- the three directed shapes

/// How long the cluster runs before the scenario starts: every range has a leader that has
/// been in office for several election timeouts.
const WARMUP: Duration = Duration::from_millis(1500);
/// How long a step of the setup may take. The node's joiner is made a placeholder and fed a
/// checkpoint in it.
const SETUP: Duration = Duration::from_millis(3000);
/// How long an answer takes to arrive and be taken, with room: the longest delay is
/// [`DELAY_MAX`] and an operation of the disk takes at most [`DISK_MAX`].
const ANSWER: Duration = Duration::from_millis(20);
/// The longest delay of a message.
const DELAY_MAX: Duration = Duration::from_millis(3);
/// The longest operation of the disk.
const DISK_MAX: Duration = Duration::from_micros(500);
/// How closely the scenario watches the trace for the instant it waits for.
const LOOK: Duration = Duration::from_micros(250);
/// How closely it watches where a server crashes between a commit and its apply: an apply takes
/// a write and a sync of the disk, 200 µs at the least.
const CLOSE: Duration = Duration::from_micros(50);
/// How long the leader of the unfinished change stays away, and how long the voters get for an
/// election after the server that is out has started again: fifteen maximum election timeouts.
pub const AWAY: Duration = Duration::from_millis(3000);
/// How long the new leader goes unheard after the old one is deposed. A timer that had run out
/// already fires within a tick, and the two round trips of an election with their writes take
/// at most 17 ms more. And the new leader must be heard again within its first window of check
/// quorum, 90 ms from its election at the least: the old leader is deposed at most 24 ms after
/// the vote, and a heartbeat and its answer take up to 28 ms.
pub const UNHEARD: Duration = Duration::from_millis(30);
/// How long the run goes on after its situation is over.
const AFTER: Duration = Duration::from_millis(1000);
/// The operator's client id.
const ADMIN: u64 = 97 << 32;

/// Who plays which part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cast {
    /// The leader when the scenario starts. In [`started_again`] it is the one that leaves.
    pub leader: u64,
    /// In [`unfinished`] the voter that stays; in [`handed_over`] the third server; in
    /// [`started_again`] one of the two voters that stay.
    pub third: u64,
    /// In [`unfinished`] the voter that leaves; in [`handed_over`] the one that is to lead; in
    /// [`started_again`] the other voter that stays.
    pub other: u64,
    /// In [`unfinished`] the server that joins; in the two others nobody, 0.
    pub joins: u64,
}

/// How far the server of [`started_again`] got with the entry that leaves it out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    /// It has applied it, and its store says so.
    Applied,
    /// It has committed it, and the apply is not on its disk yet.
    Committed,
}

/// One directed run.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// Which cluster ran.
    pub cluster: Cluster,
    /// Which core ran.
    pub variants: Variants,
    /// The range the scenario is about.
    pub range: u64,
    /// Who played which part.
    pub cast: Cast,
    /// The step of the setup that did not happen in time, if one did not.
    pub missed: Option<&'static str>,
    /// The index of the last configuration's entry in [`unfinished`] and [`started_again`]; the
    /// term the lead was handed over in, in [`handed_over`].
    pub mark: u64,
    /// The hold: while the leader is away, or from the vote or the restart to the end of the
    /// run.
    pub hold: (Instant, Instant),
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`Report::records`] (D-052).
    pub run: RunHeader,
}

/// The cluster, and one thing after another done to it.
struct Stage {
    seed: u64,
    cluster: Cluster,
    variants: Variants,
    range: u64,
    sim: Sim,
    admin: NodeId,
    asked: u64,
    /// The records read so far.
    read: usize,
    /// The links the scenario keeps cut, one way each.
    held: BTreeSet<(u64, u64)>,
    threshold: u64,
    /// The messages under way that [`Stage::stream_only`] is to lose.
    losing: BTreeSet<ananke_env::MessageId>,
}

fn node(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

impl Stage {
    fn new(cluster: Cluster, seed: u64, variants: Variants, servers: u64) -> Self {
        Self::with(
            cluster,
            seed,
            variants,
            servers,
            membership::NODE_SNAPSHOT_THRESHOLD,
            0.05,
        )
    }

    fn with(
        cluster: Cluster,
        seed: u64,
        variants: Variants,
        servers: u64,
        threshold: u64,
        duplicate: f64,
    ) -> Self {
        let mut config = SimConfig::new(seed);
        config.net.p_drop = 0.0;
        config.net.p_duplicate = duplicate;
        config.net.delay_min = Duration::from_millis(1);
        config.net.delay_max = DELAY_MAX;
        config.clock.max_skew = Duration::from_millis(50);
        config.clock.max_drift_ppm = 500;
        config.fs.p_durable = 1.0;
        config.fs.p_bitrot = 0.0;
        config.fs.latency_min = Duration::from_micros(100);
        config.fs.latency_max = DISK_MAX;
        config.policy = Some(Policy::Uniform);
        let mut sim = match cluster {
            Cluster::OneGroup => Sim::with_panic_decoder(config, &message::studio),
            Cluster::Node => Sim::with_panic_decoder(config, &ananke_shard::frame::studio),
        };
        for _ in 0..servers {
            sim.add_node();
        }
        let admin = sim.add_node();
        let stage = Self {
            seed,
            cluster,
            variants,
            range: cluster.ranges()[0],
            sim,
            admin,
            asked: 0,
            read: 0,
            held: BTreeSet::new(),
            threshold,
            losing: BTreeSet::new(),
        };
        for id in 1..=servers {
            stage.spawn(id);
        }
        stage
    }

    fn spawn(&self, id: u64) {
        let env = self.sim.env(node(id));
        let inner = env.clone();
        let variants = self.variants;
        let threshold = self.threshold;
        match self.cluster {
            Cluster::OneGroup => {
                env.spawn("raft", async move {
                    let mut config = membership::node_config(id, variants);
                    config.raft.snapshot_threshold = threshold;
                    let _ = run_server(inner, config).await;
                });
            }
            Cluster::Node => {
                env.spawn("node", async move {
                    let config = membership::node_server_config(
                        id,
                        variants,
                        NodeVariants::correct(),
                        RangeVariants::correct(),
                    );
                    let _ = ananke_shard::server::run(inner, config).await;
                });
            }
        }
    }

    /// Sends one operator's command to `server`, once.
    fn ask(&mut self, server: u64, command: Command) {
        self.asked += 1;
        let seq = self.asked;
        let (cluster, range) = (self.cluster, self.range);
        let env = self.sim.env(self.admin);
        let inner = env.clone();
        env.spawn("admin", async move {
            let Ok(sock) = inner.net().bind(admin_addr(seq)).await else {
                return;
            };
            let request = Request {
                client: ADMIN,
                seq,
                command,
            };
            let _ = sock
                .send(
                    server_addr(server),
                    cluster.encode(range, FIRST_GENERATION, request),
                )
                .await;
        });
    }

    /// Runs until a record not read yet gives an answer, or `budget` passes.
    fn until<T>(
        &mut self,
        budget: Duration,
        answer: impl Fn(&TraceEvent) -> Option<T>,
    ) -> Option<T> {
        self.watch(LOOK, budget, answer)
    }

    /// [`Stage::until`], with a look at the trace every `look`.
    fn watch<T>(
        &mut self,
        look: Duration,
        budget: Duration,
        answer: impl Fn(&TraceEvent) -> Option<T>,
    ) -> Option<T> {
        let mut waited = Duration::ZERO;
        loop {
            let records = self.sim.trace_from(self.read);
            for record in &records {
                self.read += 1;
                if let Some(found) = answer(&record.event) {
                    return Some(found);
                }
            }
            if waited >= budget {
                return None;
            }
            self.sim.run_for(look);
            waited += look;
        }
    }

    /// Runs until a record not read yet gives an answer, or `budget` passes. Of all that `from`
    /// sends to `to` meanwhile only the chunks of a stream and a `TimeoutNow` arrive.
    fn stream_only<T>(
        &mut self,
        (from, to): (u64, u64),
        budget: Duration,
        answer: impl Fn(&TraceEvent) -> Option<T>,
    ) -> Option<T> {
        let mut waited = Duration::ZERO;
        loop {
            let mut found = None;
            for record in self.sim.trace_from(self.read) {
                self.read += 1;
                match &record.event {
                    TraceEvent::MessageSent {
                        id,
                        from: a,
                        to: b,
                        payload,
                    } if (*a, *b) == (server_addr(from), server_addr(to)) => {
                        let frame = message::Frame::decode(payload.clone()).expect("a frame");
                        if !matches!(
                            frame.message,
                            message::Message::InstallSnapshot { .. }
                                | message::Message::TimeoutNow { .. }
                        ) {
                            self.losing.insert(*id);
                        }
                    }
                    TraceEvent::MessageDropped { id, .. } => {
                        self.losing.remove(id);
                    }
                    TraceEvent::MessageDelivered { id, .. } => {
                        assert!(!self.losing.contains(id), "it was to be lost");
                    }
                    event => found = answer(event),
                }
                if found.is_some() {
                    break;
                }
            }
            let cut = self.held.contains(&(from, to));
            if !self.losing.is_empty() && !cut {
                self.hold(from, to);
            } else if self.losing.is_empty() && cut {
                self.release(|a, b| (a, b) == (from, to));
            }
            if found.is_some() {
                return found;
            }
            if waited >= budget {
                return None;
            }
            self.sim.run_for(CLOSE);
            waited += CLOSE;
        }
    }

    /// Cuts the way from `from` to `to`.
    fn hold(&mut self, from: u64, to: u64) {
        self.held.insert((from, to));
        self.sim.block(node(from), node(to));
    }

    /// Opens the ways that `open` names. The simulator only opens them all, so the others are
    /// cut again at the same instant.
    fn release(&mut self, open: impl Fn(u64, u64) -> bool) {
        self.held.retain(|&(from, to)| !open(from, to));
        self.sim.heal();
        for &(from, to) in &self.held {
            self.sim.block(node(from), node(to));
        }
    }

    fn report(
        self,
        cast: Cast,
        mark: u64,
        missed: Option<&'static str>,
        from: Instant,
        to: Instant,
    ) -> Report {
        Report {
            seed: self.seed,
            cluster: self.cluster,
            variants: self.variants,
            range: self.range,
            cast,
            missed,
            mark,
            hold: (from, to),
            records: self.sim.trace(),
            run: self.sim.run_header(),
        }
    }
}

/// The two first voters that are not `leader`, in the order the seed draws.
fn followers(seed: u64, leader: u64) -> (u64, u64) {
    let mut rest = (1..=INITIAL_VOTERS).filter(|&id| id != leader);
    let (one, two) = (
        rest.next().expect("three voters"),
        rest.next().expect("three voters"),
    );
    if moirae_sched::stream(seed, "left-out-cast").below(2) == 0 {
        (one, two)
    } else {
        (two, one)
    }
}

/// One voter of three is swapped, and the leader is gone after the change's first half.
///
/// The voter that stays is cut off, so that the old voters' majority is the leader and the
/// one that leaves. The one that leaves has its answers held until the joiner has answered
/// for the joint entry; then its answer commits that entry, and the last configuration goes to
/// it, as the answer to an answer, and to nobody else that hears. The leader crashes at that
/// instant and everything else is healed. Of the servers that are up, the one that leaves
/// has the best log, and that log's configuration has a majority up: the voter that stays and
/// the joiner.
#[must_use]
pub fn unfinished(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into(), SERVERS);
    stage.sim.run_for(WARMUP);
    let range = stage.range;
    let leader = leader_of_range(&stage.sim, range);
    let (third, other) = followers(seed, leader);
    let joins = INITIAL_VOTERS + 1 + moirae_sched::stream(seed, "left-out-joiner").below(2);
    let cast = Cast {
        leader,
        third,
        other,
        joins,
    };
    let mut target = vec![leader, third, joins];
    target.sort_unstable();
    // Who has a configuration entry of the range, and whether it is the joint one.
    let takes = |event: &TraceEvent, who: u64, is_joint: bool| match event {
        TraceEvent::RaftConfig {
            server,
            range: of,
            index,
            old,
            joint,
            ..
        } if (*server, *of, *joint) == (who, range, is_joint)
            && (is_joint || *old == target)
            && *index > 0 =>
        {
            Some(*index)
        }
        _ => None,
    };
    let start = stage.sim.now();
    for id in (1..=SERVERS).filter(|&id| id != third) {
        stage.hold(id, third);
        stage.hold(third, id);
    }
    stage.read = stage.sim.trace_len();
    stage.ask(
        leader,
        Command::Change {
            voters: target.clone(),
        },
    );
    if stage
        .until(SETUP, |event| takes(event, leader, true))
        .is_none()
    {
        return stage.report(cast, 0, Some("the joint entry"), start, start);
    }
    stage.hold(other, leader);
    if stage
        .until(SETUP, |event| takes(event, joins, true))
        .is_none()
    {
        return stage.report(cast, 0, Some("the joint entry at the joiner"), start, start);
    }
    stage.hold(leader, joins);
    stage.sim.run_for(ANSWER);
    stage.release(|from, to| (from, to) == (other, leader));
    let Some(last) = stage.until(SETUP, |event| takes(event, other, false)) else {
        return stage.report(
            cast,
            0,
            Some("the last configuration at the voter that leaves"),
            start,
            start,
        );
    };
    let gone = stage.sim.now();
    stage.sim.crash(node(leader));
    stage.release(|_, _| true);
    stage.sim.run_for(AWAY);
    let back = stage.sim.now();
    stage.sim.restart(node(leader));
    stage.spawn(leader);
    stage.sim.run_for(AFTER);
    stage.report(cast, last, None, gone, back)
}

/// The leader hands the lead over and hears nothing of its successor.
///
/// Nothing of the server that is to lead reaches the old leader. The third server votes for
/// it, and from that instant hears nothing of it either. So the old leader learns of the new
/// term from the third server's answer to its next heartbeat. The new leader is heard again
/// [`UNHEARD`] later.
#[must_use]
pub fn handed_over(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into(), INITIAL_VOTERS);
    stage.sim.run_for(WARMUP);
    let range = stage.range;
    let leader = leader_of_range(&stage.sim, range);
    let (third, other) = followers(seed, leader);
    let cast = Cast {
        leader,
        third,
        other,
        joins: 0,
    };
    let start = stage.sim.now();
    stage.read = stage.sim.trace_len();
    stage.hold(other, leader);
    stage.ask(leader, Command::Transfer { to: other });
    let voted = stage.until(SETUP, |event| match event {
        TraceEvent::RaftVote {
            server,
            range: of,
            term,
            candidate,
            granted: true,
            pre: false,
        } if (*server, *of, *candidate) == (third, range, other) => Some(*term),
        _ => None,
    });
    let Some(term) = voted else {
        return stage.report(cast, 0, Some("the third server's vote"), start, start);
    };
    let from = stage.sim.now();
    stage.hold(other, third);
    let deposed = stage.until(ELECTION_MIN, |event| match event {
        TraceEvent::RaftTerm {
            server,
            range: of,
            term: new,
            role: "follower",
            ..
        } if (*server, *of) == (leader, range) && *new >= term => Some(*new),
        _ => None,
    });
    if deposed != Some(term) {
        return stage.report(cast, term, Some("the old leader's step-down"), from, from);
    }
    stage.sim.run_for(UNHEARD);
    stage.release(|_, _| true);
    stage.sim.run_for(AFTER);
    let to = stage.sim.now();
    stage.report(cast, term, None, from, to)
}

/// A server that knows that it is out crashes, and starts again at once.
///
/// The leader takes itself out: the change is to the two other voters. So it commits the last
/// configuration itself, and leaves office with that. It crashes when it has got as far with the
/// entry as `removal` says. The run goes on until one of the voters leads, and for a second
/// more.
#[must_use]
pub fn started_again(
    cluster: Cluster,
    seed: u64,
    variants: impl Into<Variants>,
    removal: Removal,
) -> Report {
    let mut stage = Stage::new(cluster, seed, variants.into(), INITIAL_VOTERS);
    stage.sim.run_for(WARMUP);
    let range = stage.range;
    let leader = leader_of_range(&stage.sim, range);
    let (third, other) = followers(seed, leader);
    let cast = Cast {
        leader,
        third,
        other,
        joins: 0,
    };
    let target = vec![third.min(other), third.max(other)];
    let start = stage.sim.now();
    stage.read = stage.sim.trace_len();
    stage.ask(
        leader,
        Command::Change {
            voters: target.clone(),
        },
    );
    let last = stage.until(SETUP, |event| match event {
        TraceEvent::RaftConfig {
            server,
            range: of,
            index,
            old,
            joint: false,
            ..
        } if (*server, *of) == (leader, range) && *old == target && *index > 0 => Some(*index),
        _ => None,
    });
    let Some(last) = last else {
        return stage.report(cast, 0, Some("the last configuration"), start, start);
    };
    let known = stage.watch(CLOSE, SETUP, |event| match event {
        TraceEvent::RaftCommit {
            server,
            range: of,
            index,
            ..
        } if removal == Removal::Committed => {
            ((*server, *of) == (leader, range) && *index >= last).then_some(())
        }
        TraceEvent::RaftApply {
            server,
            range: of,
            index,
            ..
        } if removal == Removal::Applied => {
            ((*server, *of) == (leader, range) && *index >= last).then_some(())
        }
        _ => None,
    });
    if known.is_none() {
        return stage.report(cast, last, Some("the end of the change"), start, start);
    }
    let from = stage.sim.now();
    stage.sim.crash(node(leader));
    stage.sim.restart(node(leader));
    stage.spawn(leader);
    stage.read = stage.sim.trace_len();
    let voter = stage.until(AWAY, |event| match event {
        TraceEvent::RaftLeader {
            server, range: of, ..
        } if *of == range && *server != leader => Some(()),
        _ => None,
    });
    if voter.is_some() {
        stage.sim.run_for(AFTER);
    }
    let to = stage.sim.now();
    let missed = voter.is_none().then_some("a voter in the lead");
    stage.report(cast, last, missed, from, to)
}

impl Report {
    /// The trace as moirae JSONL (D-052).
    ///
    /// # Panics
    ///
    /// If the records do not export, which the export's own tests exclude.
    #[must_use]
    pub fn jsonl(&self) -> String {
        let export = match self.cluster {
            Cluster::OneGroup => Export::new(&message::studio),
            Cluster::Node => Export::new(&ananke_shard::frame::studio),
        };
        self.run
            .to_moirae(&self.records, &export)
            .expect("the trace exports to moirae v2")
    }

    /// The events of the scenario's range in the hold, each with its time.
    fn held(&self) -> impl Iterator<Item = (Instant, &TraceEvent)> {
        let (from, to) = self.hold;
        self.records
            .iter()
            .filter(move |record| from <= record.at && record.at <= to)
            .map(|record| (record.at, &record.event))
    }

    /// Who took the lead of the range in the hold, and in which term.
    #[must_use]
    pub fn led(&self) -> Vec<(u64, u64)> {
        self.held()
            .filter_map(|(_, event)| match event {
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } if *range == self.range => Some((*server, *term)),
                _ => None,
            })
            .collect()
    }

    /// When `server` asked for votes or pre-votes of the range in the hold.
    #[must_use]
    pub fn stood(&self, server: u64) -> Vec<Instant> {
        self.held()
            .filter_map(|(at, event)| match event {
                TraceEvent::RaftTerm {
                    server: who,
                    range,
                    role: "pre-candidate" | "candidate",
                    ..
                } if (*who, *range) == (server, self.range) => Some(at),
                _ => None,
            })
            .collect()
    }

    /// Raft's own checks over the whole run, every range of it.
    fn invariants(&self) -> Result<(), String> {
        let mut checker = Checker::for_membership(
            usize::try_from(INITIAL_VOTERS).expect("small"),
            RaftConfig::default().election_ticks.0,
        );
        checker.extend(crate::traced(&self.records));
        checker
            .verdict()
            .map_err(|why| format!("seed {}: {why}", self.seed))
    }

    fn no(&self, why: impl std::fmt::Display) -> String {
        format!("seed {} on {:?}: {why}", self.seed, self.cluster)
    }

    /// Whether `server`, which is out and led in `term`, has left office since and asked for
    /// nothing after that.
    fn went_quiet(&self, server: u64, term: u64) -> Result<(), String> {
        let gone = self.held().find_map(|(at, event)| match event {
            TraceEvent::RaftTerm {
                server: who,
                range,
                term: of,
                role: "follower",
                ..
            } if (*who, *range) == (server, self.range) && *of >= term => Some(at),
            _ => None,
        });
        let Some(gone) = gone else {
            return Err(self.no("the server that leaves is still in office"));
        };
        if let Some(at) = self.stood(server).into_iter().find(|&at| at > gone) {
            return Err(self.no(format_args!("it left at {gone:?} and stood at {at:?}")));
        }
        Ok(())
    }

    /// Whether [`unfinished`] built its situation: the last configuration at the leader and at
    /// the voter that leaves and at no other, uncommitted, and the leader gone for the hold.
    ///
    /// # Errors
    ///
    /// What is missing.
    pub fn unfinished_was_built(&self) -> Result<(), String> {
        if let Some(step) = self.missed {
            return Err(self.no(format_args!("setup: {step} did not come")));
        }
        let before = || {
            self.records
                .iter()
                .take_while(|record| record.at <= self.hold.0)
        };
        let holders: BTreeSet<u64> = before()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    joint: false,
                    ..
                } if (*range, *index) == (self.range, self.mark) => Some(*server),
                _ => None,
            })
            .collect();
        if holders != BTreeSet::from([self.cast.leader, self.cast.other]) {
            return Err(self.no(format_args!(
                "setup: the last configuration is on {holders:?}"
            )));
        }
        let committed = before().any(|record| {
            matches!(record.event, TraceEvent::RaftCommit { range, index, .. }
                if range == self.range && index >= self.mark)
        });
        if committed {
            return Err(self.no("setup: the last configuration is committed"));
        }
        Ok(())
    }

    /// [`unfinished`]: Raft's checks, and the range goes on without its old leader. The voter
    /// that leaves leads first, since nobody else can; it leaves office in the step that
    /// commits its first entry and asks for nothing after that; and one of the voters that are
    /// up leads at the end of the hold.
    ///
    /// # Errors
    ///
    /// The first of these that does not hold.
    pub fn check_unfinished(&self) -> Result<(), String> {
        self.unfinished_was_built()?;
        self.invariants()?;
        let led = self.led();
        let Some(&(first, term)) = led.first() else {
            return Err(self.no(format_args!(
                "no leader for {AWAY:?} although a majority of each side of the change is up"
            )));
        };
        if first != self.cast.other {
            return Err(self.no(format_args!("server {first} led first, of {led:?}")));
        }
        self.went_quiet(first, term)?;
        let last = led.last().map_or(0, |&(server, _)| server);
        if ![self.cast.third, self.cast.joins].contains(&last) {
            return Err(self.no(format_args!("no voter leads after it: {led:?}")));
        }
        Ok(())
    }

    /// Whether [`handed_over`] built its situation: the old leader left office in the new term
    /// while nothing of the new leader reached it.
    ///
    /// # Errors
    ///
    /// What is missing.
    pub fn handed_over_was_built(&self) -> Result<(), String> {
        match self.missed {
            Some(step) => Err(self.no(format_args!("setup: {step} did not come"))),
            None if !self.led().contains(&(self.cast.other, self.mark)) => {
                Err(self.no("setup: the server that was to lead never led"))
            }
            None => Ok(()),
        }
    }

    /// [`handed_over`]: Raft's checks, and the lead stays where it was handed. The old leader
    /// asks for no vote in the hold and nobody leads a newer term.
    ///
    /// # Errors
    ///
    /// The first of these that does not hold.
    pub fn check_handed_over(&self) -> Result<(), String> {
        self.handed_over_was_built()?;
        self.invariants()?;
        let led = self.led();
        if let Some(&(server, term)) = led.iter().find(|&&(_, term)| term > self.mark) {
            return Err(self.no(format_args!(
                "server {server} took the lead in term {term} from server {}, which got it in \
                 term {}",
                self.cast.other, self.mark
            )));
        }
        if let Some(at) = self.stood(self.cast.leader).first() {
            return Err(self.no(format_args!(
                "the old leader asked for votes at {at:?}, {:?} after the vote",
                at.duration_since(self.hold.0)
            )));
        }
        Ok(())
    }

    /// Whether [`started_again`] built its situation: the server that is out has started again
    /// with the entry that leaves it out in its log, applied or not as `removal` says, and a
    /// voter leads after that.
    ///
    /// # Errors
    ///
    /// What is missing.
    pub fn started_again_was_built(&self, removal: Removal) -> Result<(), String> {
        if let Some(step) = self.missed {
            return Err(self.no(format_args!("setup: {step} did not come")));
        }
        let found = self.held().find_map(|(_, event)| match event {
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                last_index,
                ..
            } if (*server, *range) == (self.cast.leader, self.range) => {
                Some((*applied, *last_index))
            }
            _ => None,
        });
        let last = self.mark;
        match found {
            Some((applied, end))
                if last <= end && (last <= applied) == (removal == Removal::Applied) =>
            {
                Ok(())
            }
            _ => Err(self.no(format_args!(
                "setup: it is out from index {last}, and started again with {found:?} as its \
                 applied index and the end of its log"
            ))),
        }
    }

    /// [`started_again`]: Raft's checks, and the server that is out asks for votes exactly where
    /// its store does not tell it that it is out. If it wins, it leaves office and is silent.
    ///
    /// # Errors
    ///
    /// The first of these that does not hold.
    pub fn check_started_again(&self, removal: Removal) -> Result<(), String> {
        self.started_again_was_built(removal)?;
        self.invariants()?;
        let out = self.cast.leader;
        match (removal, self.stood(out).first()) {
            (Removal::Applied, Some(at)) => {
                return Err(self.no(format_args!(
                    "it had applied its removal and asked for votes {:?} after its start",
                    at.duration_since(self.hold.0)
                )));
            }
            (Removal::Committed, None) => {
                return Err(self.no("it had not applied its removal and asked for no vote"));
            }
            _ => {}
        }
        match self.led().iter().find(|&&(server, _)| server == out) {
            Some(&(_, term)) => self.went_quiet(out, term),
            None => Ok(()),
        }
    }
}

/// What [`installed_first`] saw.
#[derive(Clone, Debug)]
pub struct InstalledFirst {
    /// The step that did not come, if one did not.
    pub missed: Option<&'static str>,
    /// The term of the leader that asks, and the one of the server that it asks, at that time.
    pub terms: (u64, u64),
    /// The term that server is in once the wish has arrived.
    pub after: u64,
    /// What of the raft messages reached that server since it was cut off.
    pub reached: BTreeMap<&'static str, usize>,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
}

/// A server is away while another one wins a newer term and writes. Of what the new leader sends
/// it the checkpoint arrives first. Then an operator asks the new leader to hand it the lead.
#[must_use]
pub fn installed_first(seed: u64) -> InstalledFirst {
    let mut stage = Stage::with(
        Cluster::OneGroup,
        seed,
        Variants::correct(),
        INITIAL_VOTERS,
        4,
        0.0,
    );
    stage.sim.run_for(WARMUP);
    let range = stage.range;
    let old = leader_of_range(&stage.sim, range);
    let (away, new) = followers(seed, old);
    let cut_at = stage.sim.trace_len();
    let done = |stage: Stage, missed, terms, after| {
        let records = stage.sim.trace();
        let mut sent = BTreeMap::new();
        let mut reached = BTreeMap::new();
        for (at, record) in records.iter().enumerate() {
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    if let Ok(frame) = message::Frame::decode(payload.clone()) {
                        sent.insert(*id, frame.message.kind());
                    }
                }
                TraceEvent::MessageDelivered { id, to, .. }
                    if at >= cut_at && *to == server_addr(away) =>
                {
                    *reached.entry(sent[id]).or_default() += 1;
                }
                _ => {}
            }
        }
        InstalledFirst {
            missed,
            terms,
            after,
            reached,
            records,
        }
    };
    let term_of = |stage: &Stage, who: u64| {
        stage
            .sim
            .trace()
            .iter()
            .rev()
            .find_map(|record| match record.event {
                TraceEvent::RaftTerm { server, term, .. } if server == who => Some(term),
                _ => None,
            })
            .unwrap_or(0)
    };
    for id in [old, new] {
        stage.hold(id, away);
        stage.hold(away, id);
    }
    stage.read = stage.sim.trace_len();
    stage.ask(old, Command::Transfer { to: new });
    let led = stage.until(SETUP, |event| match event {
        TraceEvent::RaftLeader { server, term, .. } if *server == new => Some(*term),
        _ => None,
    });
    let Some(term) = led else {
        return done(stage, Some("the new leader"), (0, 0), 0);
    };
    // One write after the other, until a checkpoint of the new leader has the last one.
    let mut covered = None;
    for word in 0..12_u8 {
        stage.ask(
            new,
            Command::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::copy_from_slice(&[word]),
            },
        );
        covered = stage.until(Duration::from_millis(60), |event| match event {
            TraceEvent::RaftSnapshot {
                server,
                last_index,
                taken: true,
                ..
            } if *server == new => Some(*last_index),
            _ => None,
        });
        if covered.is_some() {
            break;
        }
    }
    if covered.is_none() {
        return done(stage, Some("the checkpoint"), (term, 0), 0);
    }
    // The way back is open now, and of the way there the stream alone gets through.
    stage.release(|a, b| (a, b) == (away, new));
    let installed = stage.stream_only((new, away), SETUP, |event| match event {
        TraceEvent::RaftSnapshot {
            server,
            last_index,
            taken: false,
            ..
        } if *server == away => Some(*last_index),
        _ => None,
    });
    if installed.is_none() || installed != covered {
        return done(stage, Some("the install"), (term, 0), 0);
    }
    stage.stream_only((new, away), ANSWER, |_| None::<()>);
    let before = term_of(&stage, away);
    stage.ask(new, Command::Transfer { to: away });
    let asked = stage.stream_only((new, away), ANSWER, |event| match event {
        TraceEvent::RaftTransfer { server, to, .. } if (*server, *to) == (new, away) => Some(()),
        _ => None,
    });
    if asked.is_none() {
        return done(stage, Some("the wish"), (term, before), 0);
    }
    stage.stream_only((new, away), ANSWER, |_| None::<()>);
    let after = term_of(&stage, away);
    done(stage, None, (term, before), after)
}

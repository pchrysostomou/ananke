//! Three nodes that run what `ananke-server node` runs, under clients and faults, with the settings that its
//! file allows.
//!
//! The other sweeps run settings of the simulator's own. Here the seed draws what a file may say ([`file()`]),
//! [`Settings::server_config`] makes the configuration of it, and a node starts by who it is, as the
//! program's does ([`founder`]). The clients are the program's client.
//!
//! Every time of a run is counted in election timeouts of its file, since one file has 100 ms there and
//! another a second. [`Report::check`] says what has to hold, and [`Report::reached`] what the run came to: a
//! run that never cuts a log shows nothing about the cut. Faults that are drawn alone come to two things too
//! seldom, a node that needs a copy and an old leader that is still asked. So each of these has one in three
//! seeds of its own ([`Aim`]), where the run waits for what the trace says and not for a drawn time.
// D-313

pub mod again;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed};
use ananke_env::moirae::Export;
use ananke_env::sim::{NetFaults, RunHeader, Sim, SimConfig, SimEnv, TraceRecord};
use ananke_env::{
    ApplyEffect, ClientOp, ClientResult, Clock, Environment, FileSystem, Instant, NodeId, Rng,
    TraceEvent,
};
use ananke_raft::ServerId;
use ananke_raft::core::{ENTRY_COST, STREAM_ROOM, Variants};
use ananke_server::settings::{self, Cluster, Knob, Settings};
use ananke_shard::client::MAX_VALUE_LEN;
use ananke_shard::identity::Variant as Rules;
use ananke_shard::server::ServerConfig;
use ananke_shard::system::FIRST_USER_RANGE;
use bytes::Bytes;
use moirae_sched::Pcg32;

use crate::copies::Did;
use crate::identity::{FOUNDING, found_by, founder};
use crate::{lin, tally};

/// How many nodes there are.
const NODES: u64 = 3;
/// How many clients.
const CLIENTS: usize = 4;
/// The keys that they share.
const KEYS: [&str; 4] = ["a", "b", "c", "d"];
/// How long a client that asked before the last fault ended may wait for the answer to an operation that it
/// began after it, in election timeouts.
pub const ANSWERS: u32 = 40;
/// How long the three replicas may need after that until they are level, in election timeouts. Twice the
/// longest of 1,000 seeds.
pub const LEVELS: u32 = 20;
/// How long a run waits at the most for each thing that its [`Aim`] needs, in election timeouts.
const AIMED: u32 = 20;

/// What a run makes sure of once, beside the faults that it draws.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aim {
    /// A node is away until the two others have cut their logs past what it has.
    Copy,
    /// The node that leads stands still until another has taken a write. Then a client asks the first one for
    /// that key, and it goes on.
    OldLeader,
    /// Nothing.
    Drawn,
}

/// The aim of the run of `seed`: each has every third seed.
#[must_use]
pub fn aim(seed: u64) -> Aim {
    match seed % 3 {
        0 => Aim::Copy,
        1 => Aim::OldLeader,
        _ => Aim::Drawn,
    }
}

/// Whether the logs of a run that aims at a copy are full by their bytes and not by their entries.
fn by_bytes(seed: u64) -> bool {
    seed % 6 == 3
}

/// What a run has that no file offers.
#[derive(Clone, Copy, Debug, Default)]
pub struct Setup {
    /// The cores' mistakes.
    pub variants: Variants,
    /// Whether a leader answers reads by a lease. The program's does not.
    pub lease_reads: bool,
}

/// What the file of each node says in the run of `seed`: every number at its default, at its least, or
/// between the two. Where the run aims at a copy, one of the log's two bounds is at its least, or no log is
/// cut in time.
#[must_use]
pub fn file(seed: u64) -> Settings {
    let mut rng = moirae_sched::stream(seed, "own-file");
    let mut drawn = |knob: Knob| match rng.below(3) {
        0 => knob.default,
        1 => knob.least,
        _ => knob.least + rng.below(knob.default - knob.least + 1),
    };
    let nodes: Vec<_> = (1..=NODES).map(|id| (ServerId(id), addr(id))).collect();
    let cluster = Cluster {
        bootstrap: nodes.iter().map(|(id, _)| *id).collect(),
        nodes,
    };
    let election_timeout_ms = drawn(settings::ELECTION_TIMEOUT_MS);
    let (mut entries, mut mib) = (
        drawn(settings::SNAPSHOT_THRESHOLD),
        drawn(settings::LOG_MIB),
    );
    match (aim(seed), by_bytes(seed)) {
        (Aim::Copy, false) => entries = settings::SNAPSHOT_THRESHOLD.least,
        (Aim::Copy, true) => mib = settings::LOG_MIB.least,
        _ => {}
    }
    Settings {
        election_timeout_ms,
        snapshot_threshold: entries,
        log_mib: mib,
        memtable_mib: drawn(settings::MEMTABLE_MIB),
        inbox_mib: drawn(settings::INBOX_MIB),
        snapshot_cap: drawn(settings::SNAPSHOT_CAP),
        ..Settings::new(ServerId(1), addr(1), PathBuf::from("data"), cluster)
    }
}

/// The address of the client `i`.
fn client_addr(i: usize) -> SocketAddr {
    addr(10 + i as u64)
}

fn addr(id: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 4, u8::try_from(id).expect("small")], 7_000))
}

/// The network where nothing is wrong with it: a packet in a hundred is lost, and one comes twice.
fn usual() -> NetFaults {
    NetFaults {
        p_drop: 0.01,
        p_duplicate: 0.01,
        delay_min: Duration::from_millis(1),
        delay_max: Duration::from_millis(10),
        ..SimConfig::new(0).net
    }
}

/// What the clients and the run tell each other.
#[derive(Debug, Default)]
struct Shared {
    stop: bool,
    ended: usize,
    /// The operations that a client called not done: its node, and how many it had begun before.
    not_done: Vec<(NodeId, usize)>,
    /// Whether every client puts one value after another now, and whether these are large.
    hurry: Option<bool>,
    /// The client that does what the run says: it gets this key, or without one it begins nothing.
    told: Option<(NodeId, Option<Bytes>)>,
    /// Whether that client has ended what it was at.
    rests: bool,
}

/// One client: it puts, gets and deletes until it is told to stop, and thinks for `think` at most in
/// between. Of a hundred values `large` are 32 KiB to 128 KiB long.
async fn client(
    env: SimEnv,
    config: ClientConfig,
    large: u64,
    think: Duration,
    shared: Arc<Mutex<Shared>>,
) {
    let new = || Client::new(env.clone(), config.clone());
    let mut client = new().await.expect("a socket");
    let mut n = 0;
    while !tally(&shared).stop {
        let (hurry, told) = {
            let shared = tally(&shared);
            (shared.hurry, shared.told.clone())
        };
        let told = told.filter(|(who, _)| *who == env.node());
        if matches!(told, Some((_, None))) {
            tally(&shared).rests = true;
            env.clock().sleep(Duration::from_millis(1)).await;
            continue;
        }
        let told = told.and_then(|(_, key)| key);
        // The program makes a client for each command, and that one knows no leader yet.
        if told.is_none() && env.rng().below(4) == 0 {
            drop(client);
            client = new().await.expect("a socket");
        }
        let what = match (&told, hurry) {
            (Some(_), _) => 0,
            (None, Some(_)) => 9,
            (None, None) => env.rng().below(20),
        };
        let large = hurry.map_or(large, |large| if large { 100 } else { 0 });
        let goes_on = told.is_some() || hurry.is_some();
        let key = told.unwrap_or_else(|| {
            Bytes::from_static(KEYS[pick(env.rng().below(KEYS.len() as u64))].as_bytes())
        });
        let ended = match what {
            0..=8 => client.get(key).await.map(drop),
            9..=17 => {
                let len = match env.rng().below(100) < large {
                    true => (32 << 10) + pick(env.rng().below(96 << 10)),
                    false => pick(env.rng().below(200)),
                };
                let mut value = format!("{:?}-{n}", env.node()).into_bytes();
                value.resize(len.clamp(value.len(), MAX_VALUE_LEN), b'.');
                client.put(key, value.into()).await
            }
            _ => client.delete(key).await,
        };
        if let Err(Failed::NotDone(_)) = ended {
            tally(&shared).not_done.push((env.node(), n));
        }
        n += 1;
        if goes_on {
            continue;
        }
        let share = u32::try_from(env.rng().below(100)).expect("small");
        env.clock().sleep(think * share / 100).await;
    }
    tally(&shared).ended += 1;
}

fn pick(below: u64) -> usize {
    usize::try_from(below).expect("small")
}

/// The nodes and the clients while a run goes on.
struct Stage {
    sim: Sim,
    nodes: Vec<NodeId>,
    configs: Vec<ServerConfig>,
    /// The election timeout of the seed's file.
    timeout: Duration,
    rng: Pcg32,
    seen: usize,
    shared: Arc<Mutex<Shared>>,
    clients: Vec<NodeId>,
    /// The node that led the users' range last.
    leader: u64,
    /// By client's node: when its last operation began, and what it is.
    begun: BTreeMap<NodeId, (Instant, ClientOp)>,
    /// By client's node: which node it sent an operation to last.
    sent: BTreeMap<NodeId, u64>,
    /// By client's node: when the last operation began that has an answer.
    answered: BTreeMap<NodeId, Instant>,
    /// Whether a get went to that leader since this was set back.
    asked: bool,
    /// The last write that a client had an answer to: which node took it, and its key.
    taken: Option<(u64, Bytes)>,
    /// A packet that the run waits for, from one address to another. It goes when one has arrived.
    awaited: Option<(SocketAddr, SocketAddr)>,
    /// By node: where its log of the users' range ended at the most, and through where it is cut.
    ends: BTreeMap<u64, u64>,
    cuts: BTreeMap<u64, u64>,
    level: Level,
    reached: BTreeMap<&'static str, u64>,
}

/// How far the trace says that each range is committed, and that each replica has applied it.
#[derive(Default)]
struct Level {
    committed: BTreeMap<u64, u64>,
    applied: BTreeMap<(u64, u64), u64>,
}

impl Level {
    fn read(&mut self, event: &TraceEvent) {
        match event {
            TraceEvent::RaftCommit { range, index, .. } => {
                let most = self.committed.entry(*range).or_default();
                *most = (*most).max(*index);
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                last_index: index,
                taken: false,
                ..
            } => {
                let most = self.applied.entry((*server, *range)).or_default();
                *most = (*most).max(*index);
            }
            // The record of an apply comes after its write, and a crash between the two leaves a replica
            // that has applied it and no record of that. So what a start finds on the disk counts, whether
            // it is more or less.
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                ..
            } => {
                self.applied.insert((*server, *range), *applied);
            }
            _ => {}
        }
    }

    /// Whether each replica has applied all that is committed.
    fn is_even(&self) -> bool {
        let has = |id, range, index| self.applied.get(&(id, range)) == Some(index);
        let mut ranges = self.committed.iter();
        ranges.all(|(range, index)| (1..=NODES).all(|id| has(id, *range, index)))
    }
}

impl Stage {
    fn at(&self, id: u64) -> NodeId {
        self.nodes[pick(id - 1)]
    }

    fn start(&self, id: u64, founds: bool) {
        let (env, config) = (
            self.sim.env(self.at(id)),
            self.configs[pick(id - 1)].clone(),
        );
        env.clone().spawn("node", async move {
            if founds {
                let made = env.fs().create_dir_all(&config.engine.dir).await;
                made.expect("a directory");
                let written = found_by(env.clone(), &config, Rules::Correct).await;
                written.expect("the disk takes it");
            }
            founder(env, config, FOUNDING, Rules::Correct).await;
        });
    }

    /// Goes on for `time`, and reads what was traced.
    fn wait(&mut self, time: Duration) {
        self.sim.run_for(time);
        let fresh = self.sim.trace_from(self.seen);
        self.seen += fresh.len();
        for record in &fresh {
            self.log(&record.event);
            match (&record.event, record.node) {
                (TraceEvent::RaftLeader { server, range, .. }, _) if *range == FIRST_USER_RANGE => {
                    self.leader = *server;
                }
                (TraceEvent::MessageDelivered { from, to, .. }, _)
                    if self.awaited == Some((*from, *to)) =>
                {
                    self.awaited = None;
                }
                (TraceEvent::ClientInvoke { op, .. }, Some(node)) => {
                    self.begun.insert(node, (record.at, op.clone()));
                }
                (TraceEvent::ClientSend { to, .. }, Some(node)) => {
                    self.sent.insert(node, *to);
                    let get = matches!(self.begun.get(&node), Some((_, ClientOp::Get { .. })));
                    self.asked |= get && *to == self.leader;
                }
                (TraceEvent::ClientReturn { result, .. }, Some(node)) => {
                    let Some((at, op)) = self.begun.get(&node) else {
                        continue;
                    };
                    self.answered.insert(node, *at);
                    if let (ClientResult::Done, Some(to)) = (result, self.sent.get(&node)) {
                        self.taken = Some((*to, op.key().clone()));
                    }
                }
                _ => {}
            }
        }
    }

    /// Reads what one record says of a log.
    fn log(&mut self, event: &TraceEvent) {
        self.level.read(event);
        match event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } if *range == FIRST_USER_RANGE => {
                let most = self.ends.entry(*server).or_default();
                *most = (*most).max(*index);
            }
            TraceEvent::RaftCompacted {
                server,
                range,
                through,
            } if *range == FIRST_USER_RANGE => {
                self.cuts.insert(*server, *through);
            }
            _ => {}
        }
    }

    /// Waits until `done`, for `most` election timeouts at most, and says how long that took.
    fn until(&mut self, most: u32, done: impl Fn(&Self) -> bool) -> Option<Duration> {
        let from = self.sim.now();
        while self.sim.now() < from + self.timeout * most {
            if done(self) {
                return Some(self.sim.now() - from);
            }
            self.wait(self.timeout / 10);
        }
        None
    }

    /// A time between `least` and `most` hundredths of an election timeout.
    fn drawn(&mut self, least: u32, most: u32) -> Duration {
        let more = self.rng.below(u64::from(most - least) + 1);
        self.timeout * (least + u32::try_from(more).expect("small")) / 100
    }

    /// How long a node is away: in one of three times long enough that the others cut their logs past it.
    fn away(&mut self) -> Duration {
        match self.rng.below(3) {
            0 => self.drawn(600, 1_200),
            _ => self.drawn(20, 400),
        }
    }

    /// One fault, from its beginning to its end. Two of three meet the node that leads.
    fn fault(&mut self) {
        let id = match self.rng.below(3) {
            0 => 1 + self.rng.below(NODES),
            _ => self.leader,
        };
        let node = self.at(id);
        let what = match self.rng.below(9) {
            0 | 1 => {
                let away = self.away();
                self.sim.crash(node);
                self.wait(away);
                self.sim.restart(node);
                self.start(id, false);
                "a node is killed"
            }
            2 => {
                let away = self.away();
                let rest = self.all_but(node);
                self.sim.partition(&[node], &rest);
                self.wait(away);
                self.sim.heal();
                "a node is cut off"
            }
            3 => {
                let next = self.rng.below(NODES - 1);
                let other = self.at(1 + (id + next) % NODES);
                let (from, to) = match self.rng.below(2) {
                    0 => (node, other),
                    _ => (other, node),
                };
                self.sim.block(from, to);
                let away = self.drawn(100, 400);
                self.wait(away);
                self.sim.heal();
                "a link is cut one way"
            }
            4 => {
                let mut late = usual();
                (late.p_drop, late.p_duplicate) = (0.2, 0.2);
                late.delay_max += self.drawn(10, 100);
                self.sim.set_net(late);
                let away = self.drawn(100, 400);
                self.wait(away);
                self.sim.set_net(usual());
                "packets are late"
            }
            _ => {
                let clock = self.rng.below(3) > 0;
                self.stands_still(node, clock);
                let still = self.drawn(200, 500);
                self.wait(still);
                self.sim.resume(node);
                match clock {
                    true => "a machine stands still",
                    false => "a process stands still",
                }
            }
        };
        self.count(what);
    }

    fn count(&mut self, what: &'static str) {
        *self.reached.entry(what).or_default() += 1;
    }

    /// The other nodes, and the clients.
    fn all_but(&self, node: NodeId) -> Vec<NodeId> {
        let all = self.nodes.iter().chain(&self.clients).copied();
        all.filter(|at| *at != node).collect()
    }

    /// `node` stands still from now on, its clock too if `clock`.
    fn stands_still(&mut self, node: NodeId, clock: bool) {
        match clock {
            true => self.sim.suspend(node),
            false => self.sim.pause(node),
        }
    }

    /// A node is killed or cut off until the two others have cut their logs past what it has, while the
    /// clients put one value after another. Then it is back, and lacks what no log has any more.
    fn past_the_cut(&mut self, large: bool) {
        let id = match self.rng.below(4) {
            0 => self.leader,
            _ => 1 + (self.leader + self.rng.below(NODES - 1)) % NODES,
        };
        let (node, killed) = (self.at(id), self.rng.below(2) > 0);
        match killed {
            true => self.sim.crash(node),
            false => self.sim.partition(&[node], &self.all_but(node)),
        }
        tally(&self.shared).hurry = Some(large);
        let cut = self.until(AIMED, |stage| {
            let end = stage.ends.get(&id);
            let mut others = (1..=NODES).filter(|other| *other != id);
            others.all(|other| stage.cuts.get(&other) > end)
        });
        tally(&self.shared).hurry = None;
        if killed {
            self.sim.restart(node);
            self.start(id, false);
        } else {
            self.sim.heal();
        }
        if cut.is_some() {
            self.count("a node was away past a cut");
        }
    }

    /// The node that leads becomes an old leader. While a round of its own is under way it stands still, its
    /// clock too in three of four times, with one client on its side of a split and all else on the other.
    /// Once another node has taken a write, that client asks the old one for the same key. The old leader goes
    /// on with that question before it hears of another, and the answers to its round come behind it.
    fn old_leader(&mut self) {
        let clock = self.rng.below(4) > 0;
        let asks = pick(self.rng.below(CLIENTS as u64));
        let client = self.clients[asks];
        {
            let mut shared = tally(&self.shared);
            (shared.rests, shared.told) = (false, Some((client, None)));
        }
        self.until(AIMED, |stage| tally(&stage.shared).rests);
        let (id, node) = (self.leader, self.at(self.leader));
        self.asked = false;
        let end = self.sim.now() + self.timeout * 2;
        while !self.asked && self.sim.now() < end {
            self.wait(Duration::from_millis(1));
        }
        let under_way = 2 + self.rng.below(16);
        self.wait(Duration::from_millis(under_way));
        let others = self.all_but(node);
        for other in &others {
            self.sim.hold_frames(*other, node);
        }
        let rest: Vec<_> = others.iter().copied().filter(|at| *at != client).collect();
        self.sim.partition(&[node, client], &rest);
        self.stands_still(node, clock);
        self.taken = None;
        let by_another = |stage: &Self| stage.taken.as_ref().is_some_and(|(to, _)| *to != id);
        self.until(AIMED, by_another);
        if by_another(self) {
            let key = self.taken.take().map(|(_, key)| key);
            tally(&self.shared).told = Some((client, key));
            self.awaited = Some((client_addr(asks), addr(id)));
            if self.until(AIMED, |stage| stage.awaited.is_none()).is_some() {
                self.count("an old leader was asked");
            }
        }
        self.sim.resume(node);
        let longer = self.drawn(10, 90);
        self.wait(longer);
        self.sim.heal();
        for other in &others {
            self.sim.release_frames(*other, node);
        }
        tally(&self.shared).told = None;
    }
}

/// What a run has shown.
#[derive(Clone, Debug)]
pub struct Report {
    /// The run's seed.
    pub seed: u64,
    /// What the file of each node said.
    pub file: Settings,
    /// What the run had that no file offers.
    pub setup: Setup,
    /// How often the run came to each thing that it is about, the faults among them.
    pub reached: BTreeMap<&'static str, u64>,
    /// How long after the last fault every client had an answer to an operation that it began after it.
    pub answered: Option<Duration>,
    /// How long after that the three replicas of every range were level, with no client asking.
    pub level: Option<Duration>,
    /// The longest that a log stayed above four times its bounds with something to cut, on a node that ran.
    /// It is a figure and no check: how long a cut takes is the disk's affair.
    pub over: Duration,
    /// The logs that were above four times their bounds and were not cut in time: whose, and of which range.
    /// What the node did after it says what in time means (D-301).
    pub late: Vec<(u64, u64)>,
    /// The writes that a client called not done and that took effect.
    pub done_after_all: Vec<(u64, u64)>,
    /// What an exported trace says of the run.
    pub run: RunHeader,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// Runs `seed`.
///
/// # Panics
///
/// If the settings do not fit, which [`file()`] makes impossible.
#[must_use]
pub fn run(seed: u64, setup: Setup) -> Report {
    let file = file(seed);
    let timeout = Duration::from_millis(file.election_timeout_ms);
    let mut rng = moirae_sched::stream(seed, "own-faults");
    let mut config = SimConfig::new(seed);
    config.lean = crate::lean::chosen();
    config.net = usual();
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint = SimConfig::run_length_hint_for(7, timeout * 40);
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let configs = (1..=NODES).map(|id| {
        let own = Settings {
            id: ServerId(id),
            listen: addr(id),
            ..file.clone()
        };
        let mut config = own.server_config().expect("the settings fit");
        config.raft.variants = setup.variants;
        config.lease_reads = setup.lease_reads;
        config
    });
    let shared = Arc::new(Mutex::new(Shared::default()));
    let large = [2, 10, 30][pick(rng.below(3))];
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    for (i, &node) in clients.iter().enumerate() {
        let config = ClientConfig {
            patience: timeout * 10,
            named: true,
            ..ClientConfig::new(client_addr(i), file.cluster.nodes.clone())
        };
        let env = sim.env(node);
        let work = client(env.clone(), config, large, timeout / 5, shared.clone());
        env.spawn("client", work);
    }
    let mut stage = Stage {
        nodes,
        configs: configs.collect(),
        timeout,
        seen: 0,
        leader: 1,
        begun: BTreeMap::new(),
        sent: BTreeMap::new(),
        answered: clients.iter().map(|at| (*at, Instant::ZERO)).collect(),
        shared: shared.clone(),
        clients,
        asked: false,
        taken: None,
        awaited: None,
        ends: BTreeMap::new(),
        cuts: BTreeMap::new(),
        level: Level::default(),
        reached: BTreeMap::new(),
        rng,
        sim,
    };
    (1..=NODES).for_each(|id| stage.start(id, true));
    stage.wait(timeout * 4);
    let faults = 4 + stage.rng.below(3);
    let aimed = stage.rng.below(faults);
    for n in 0..faults {
        let quiet = stage.drawn(10, 250);
        stage.wait(quiet);
        match aim(seed) {
            Aim::Copy if n == aimed => stage.past_the_cut(by_bytes(seed)),
            Aim::OldLeader if n == aimed => stage.old_leader(),
            _ => stage.fault(),
        }
    }
    let healed = stage.sim.now();
    let answered = stage.until(ANSWERS, |stage| {
        stage.answered.values().all(|began| *began >= healed)
    });
    tally(&shared).stop = true;
    let level = stage.until(LEVELS, |stage| {
        tally(&shared).ended == CLIENTS && stage.level.is_even()
    });
    let (run, records) = (stage.sim.run_header(), stage.sim.trace());
    let tick = Duration::from_nanos(stage.configs[0].raft.tick_nanos);
    let most = (
        STREAM_ROOM * file.snapshot_threshold,
        STREAM_ROOM * (file.log_mib << 20),
    );
    let logs = Logs::of(&records, &stage.nodes, most, tick * SOON);
    let mut reached = stage.reached;
    count(&records, &mut reached);
    for (what, times) in [("copies installed", logs.installs), ("logs due", logs.due)] {
        if times > 0 {
            reached.insert(what, times);
        }
    }
    let not_done = std::mem::take(&mut tally(&shared).not_done);
    Report {
        seed,
        file,
        setup,
        reached,
        answered,
        level,
        over: logs.over,
        late: logs.late,
        done_after_all: done_after_all(&records, &not_done),
        run,
        records,
    }
}

/// How often the trace has each thing that the program's settings change.
fn count(records: &[TraceRecord], reached: &mut BTreeMap<&'static str, u64>) {
    for record in records {
        let what = match record.event {
            TraceEvent::RaftLeader { range, .. } if range == FIRST_USER_RANGE => "elections",
            TraceEvent::RaftRead { lease: false, .. } => "reads by a round",
            TraceEvent::RaftRead { lease: true, .. } => "reads by a lease",
            TraceEvent::RaftCompacted { range, .. } if range == FIRST_USER_RANGE => "cuts",
            TraceEvent::RaftSnapshot { taken: true, .. } => "copies taken",
            TraceEvent::MemtableFlushed { .. } => "flushes",
            _ => continue,
        };
        *reached.entry(what).or_default() += 1;
    }
}

/// The writes among `not_done` of which an entry took effect: the client's number and the write's.
fn done_after_all(records: &[TraceRecord], not_done: &[(NodeId, usize)]) -> Vec<(u64, u64)> {
    let mut begun: BTreeMap<NodeId, Vec<(u64, u64)>> = BTreeMap::new();
    let mut sent = BTreeMap::new();
    let mut entries = BTreeMap::new();
    let mut effects = Vec::new();
    for record in records {
        match (&record.event, record.node) {
            (TraceEvent::ClientInvoke { client, seq, .. }, Some(node)) => {
                begun.entry(node).or_default().push((*client, *seq));
            }
            (
                TraceEvent::ClientSend {
                    client,
                    seq,
                    invoked,
                    ..
                },
                _,
            ) => {
                sent.insert((*client, *seq), (*client, *invoked));
            }
            (
                TraceEvent::RaftProposed {
                    range,
                    client,
                    seq,
                    index,
                    term,
                    ..
                },
                _,
            ) => {
                if let Some(op) = sent.get(&(*client, *seq)) {
                    entries.insert((*range, *index, *term), *op);
                }
            }
            (
                TraceEvent::RaftApply {
                    range,
                    index,
                    entry_term,
                    effect: ApplyEffect::Applied,
                    ..
                },
                _,
            ) => effects.push((*range, *index, *entry_term)),
            _ => {}
        }
    }
    let called = not_done.iter().map(|(node, n)| begun[node][*n]);
    let took: Vec<_> = effects.iter().filter_map(|at| entries.get(at)).collect();
    called.filter(|op| took.contains(&op)).collect()
}

/// Within how many ticks a server asks for the record behind which it cuts a log that is above four times its
/// bounds. It looks at its logs in each tick, and a tick waits for the round that is under way.
const SOON: u32 = 2;

/// One log, as the trace shows it.
#[derive(Debug, Default)]
struct Log {
    cut: u64,
    applied: u64,
    /// By index: what the entry counts at least. Its command is a little longer than the key and the value.
    held: BTreeMap<u64, u64>,
    bytes: u64,
    /// Since when it has been above four times its bounds with something to cut.
    over: Option<Instant>,
    /// Each time since which that was so, and what the core has done, both since the node last began to run.
    due: Vec<Instant>,
    did: Did,
    /// The server has made a copy and has applied nothing since.
    copied: bool,
}

/// What a trace says of the logs of the three nodes.
#[derive(Debug, Default)]
struct Logs {
    /// See [`Report::over`].
    over: Duration,
    /// See [`Report::late`].
    late: Vec<(u64, u64)>,
    /// How often a log was due.
    due: u64,
    /// How long a server has until it asks for the record behind which it cuts.
    soon: Duration,
    /// How many copies replaced a log that ended before them.
    installs: u64,
}

impl Logs {
    /// `most` is four times a log's bounds, entries and bytes, and `soon` is [`Logs::soon`].
    fn of(records: &[TraceRecord], nodes: &[NodeId], most: (u64, u64), soon: Duration) -> Self {
        let mut sizes = Sizes::of(records);
        let mut all = Self {
            soon,
            ..Self::default()
        };
        let mut logs: BTreeMap<(u64, u64), Log> = BTreeMap::new();
        for record in records {
            let node = match record.event {
                TraceEvent::NodeCrashed { node }
                | TraceEvent::NodePaused { node }
                | TraceEvent::NodeResumed { node } => node,
                _ => {
                    all.step(record, &mut logs, &mut sizes, most);
                    continue;
                }
            };
            // A node that stands still or is down cuts nothing. One that went down is judged again once its log
            // has grown anew: what a start finds of its log is in no record.
            let Some(id) = nodes.iter().position(|at| *at == node) else {
                continue;
            };
            for (key, log) in logs.iter_mut().filter(|((of, _), _)| *of == id as u64 + 1) {
                if let Some(since) = log.over.take() {
                    all.over = all.over.max(record.at - since);
                }
                all.judge(*key, log);
                match record.event {
                    TraceEvent::NodeCrashed { .. } => {
                        log.held.clear();
                        log.bytes = 0;
                        log.did = Did::default();
                    }
                    TraceEvent::NodeResumed { .. } => log.look(record.at, most),
                    _ => {}
                }
            }
        }
        if let Some(end) = records.last().map(|record| record.at) {
            for since in logs.values().filter_map(|log| log.over) {
                all.over = all.over.max(end - since);
            }
        }
        for (key, log) in &mut logs {
            all.judge(*key, log);
        }
        all
    }

    /// Judges by what the core has done until now whether `log` was cut in time wherever it was due, and
    /// begins anew.
    fn judge(&mut self, key: (u64, u64), log: &mut Log) {
        let did = log.did.begins_anew();
        for since in std::mem::take(&mut log.due) {
            self.due += 1;
            if !did.cut_in_time(since, self.soon) {
                self.late.push(key);
            }
        }
    }

    fn step(
        &mut self,
        record: &TraceRecord,
        logs: &mut BTreeMap<(u64, u64), Log>,
        sizes: &mut Sizes,
        most: (u64, u64),
    ) {
        let (key, cut) = match record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } => {
                let log = logs.entry((server, range)).or_default();
                let size = sizes.entries.get(&(range, index, entry_term));
                let size = ENTRY_COST + size.copied().unwrap_or(0);
                log.bytes = log.bytes + size - log.held.insert(index, size).unwrap_or(0);
                ((server, range), None)
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
                ..
            } => {
                let log = logs.entry((server, range)).or_default();
                let gone = log.held.split_off(&from_index);
                log.bytes -= gone.values().sum::<u64>();
                ((server, range), None)
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => {
                let log = logs.entry((server, range)).or_default();
                if std::mem::take(&mut log.copied) {
                    // A server that makes a copy cuts nothing and applies nothing, and it reads the copy back
                    // before its core has the word. So what is due is due from this entry on.
                    self.judge((server, range), log);
                    log.due.extend(log.over.map(|_| record.decided));
                }
                log.applied = index;
                ((server, range), None)
            }
            TraceEvent::RaftCompacted {
                server,
                range,
                through,
            } => ((server, range), Some(through)),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                let log = logs.entry((server, range)).or_default();
                let last = log.held.keys().last().copied().unwrap_or(log.cut);
                // A start states its last record again, and what it states ends where the log did.
                self.installs += u64::from(last_index > last.max(log.applied));
                ((server, range), Some(last_index))
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                taken: true,
                ..
            } => {
                logs.entry((server, range)).or_default().copied = true;
                return;
            }
            TraceEvent::RaftTerm { server, range, .. }
            | TraceEvent::RaftVote { server, range, .. }
            | TraceEvent::RaftCommit { server, range, .. } => ((server, range), None),
            _ => return,
        };
        let log = logs.entry(key).or_default();
        log.did.note(record);
        if let Some(through) = cut {
            let kept = log.held.split_off(&(through + 1));
            log.bytes = kept.values().sum();
            log.held = kept;
            log.cut = log.cut.max(through);
            // What is above the bound behind a cut needs a cut of its own.
            if let Some(since) = log.over.take() {
                self.over = self.over.max(record.at - since);
            }
        }
        log.look(record.at, most);
    }
}

impl Log {
    /// Looks whether the log is above `most`, entries and bytes, and has something to cut.
    fn look(&mut self, now: Instant, most: (u64, u64)) {
        let full = self.held.len() as u64 > most.0 || self.bytes > most.1;
        if full && self.applied > self.cut {
            if self.over.is_none() {
                self.over = Some(now);
                self.due.push(now);
            }
        } else if self.over.take().is_some() {
            // Another leader took back what had made it so long.
            self.due.pop();
        }
    }
}

/// How many bytes of a key and a value each entry of a client has, by range, index and term.
#[derive(Debug, Default)]
struct Sizes {
    entries: BTreeMap<(u64, u64, u64), u64>,
}

impl Sizes {
    fn of(records: &[TraceRecord]) -> Self {
        let mut ops = BTreeMap::new();
        let mut sent = BTreeMap::new();
        let mut sizes = Self::default();
        for record in records {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op } => {
                    let size = match op {
                        ClientOp::Put { key, value } => key.len() + value.len(),
                        _ => 0,
                    };
                    ops.insert((*client, *seq), size as u64);
                }
                TraceEvent::ClientSend {
                    client,
                    seq,
                    invoked,
                    ..
                } => {
                    let size = ops.get(&(*client, *invoked)).copied();
                    sent.insert((*client, *seq), size.unwrap_or(0));
                }
                TraceEvent::RaftProposed {
                    range,
                    client,
                    seq,
                    index,
                    term,
                    ..
                } => {
                    let size = sent.get(&(*client, *seq)).copied();
                    sizes
                        .entries
                        .insert((*range, *index, *term), size.unwrap_or(0));
                }
                _ => {}
            }
        }
        sizes
    }
}

impl Report {
    /// The figures of the run, in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        let Settings {
            election_timeout_ms: timeout,
            snapshot_threshold: entries,
            log_mib: log,
            memtable_mib: memtable,
            ..
        } = &self.file;
        let in_timeouts =
            |time: Option<Duration>| time.map(|time| time.as_millis() * 10 / u128::from(*timeout));
        format!(
            "seed {}: {timeout} ms, {entries} entries, log {log} MiB, memtable {memtable} MiB; answers after \
             {:?} and level after {:?} tenths of a timeout; over for {:?}; {:?}",
            self.seed,
            in_timeouts(self.answered),
            in_timeouts(self.level),
            self.over,
            self.reached
        )
    }

    /// What has to hold on every run.
    ///
    /// # Errors
    ///
    /// The first violation, with the figures of the run.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        crate::raft_checks(&self.records, NODES, self.setup.variants).or_else(fail)?;
        ananke_shard::invariants::all(&self.records).or_else(fail)?;
        let history = lin::History::from_trace(&self.records);
        lin::check(&history).or_else(|violation| fail(violation.to_string()))?;
        if let Some((client, seq)) = self.done_after_all.first() {
            return fail(format!(
                "client {client} was told that its write {seq} is not done, and it took effect"
            ));
        }
        if let Some((server, range)) = self.late.first() {
            return fail(format!(
                "a log stayed above four times its bounds: server {server} did not cut its log of range \
                 {range} in time"
            ));
        }
        if self.answered.is_none() {
            return fail("a client has no answer after the last fault".to_owned());
        }
        if self.level.is_none() {
            return fail("the three replicas did not end level".to_owned());
        }
        Ok(())
    }

    /// The trace as moirae JSONL (D-052).
    ///
    /// # Panics
    ///
    /// If the records do not export, which the export's own tests exclude.
    #[must_use]
    pub fn jsonl(&self) -> String {
        let export = Export::new(&ananke_shard::frame::studio);
        let trace = self.run.to_moirae(&self.records, &export);
        trace.expect("the trace exports to moirae v2")
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::RecoveredAs;

    use super::*;

    fn append(index: u64) -> TraceEvent {
        TraceEvent::RaftAppend {
            server: 1,
            range: FIRST_USER_RANGE,
            index,
            entry_term: 1,
            hash: 0,
        }
    }

    fn commit(index: u64) -> TraceEvent {
        TraceEvent::RaftCommit {
            server: 1,
            range: FIRST_USER_RANGE,
            term: 1,
            index,
        }
    }

    /// What a trace says of a log of node 1 that has six entries where four are the most. All six are
    /// committed, and the first is applied. Then comes `stops`. From 100 ms on the node applies one entry each
    /// ten milliseconds. The seventh is committed at `seventh`, the eighth at 140 ms, and the log is cut at
    /// `cut`.
    fn trace(stops: &[(u64, TraceEvent)], seventh: u64, cut: u64) -> Logs {
        let (server, range, term) = (1, FIRST_USER_RANGE, 1);
        let apply = |index| TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term: term,
            hash: 0,
            key: None,
            effect: ApplyEffect::Applied,
        };
        let through = 6;
        let compacted = TraceEvent::RaftCompacted {
            server,
            range,
            through,
        };
        let mut all: Vec<_> = (1..=6).map(|index| (0, append(index))).collect();
        all.extend([(1, commit(6)), (2, apply(1))]);
        all.extend(stops.iter().cloned());
        all.extend((2..=8).map(|index| (80 + 10 * index, apply(index))));
        all.extend([(seventh, append(7)), (seventh, commit(7))]);
        all.extend([(140, append(8)), (140, commit(8)), (cut, compacted)]);
        all.sort_by_key(|(at, _)| *at);
        let node = NodeId::new(0);
        let record = |(ms, event)| {
            let at = Instant::ZERO + Duration::from_millis(ms);
            TraceRecord {
                at,
                decided: at,
                node: Some(node),
                event,
            }
        };
        let all: Vec<_> = all.into_iter().map(record).collect();
        Logs::of(&all, &[node], (4, u64::MAX), Duration::from_millis(20))
    }

    /// A server cuts behind a record that waits for what is committed when it asks. If it made a copy, it asks
    /// once its core has the word of the copy, so after what is applied next and behind the seventh entry. If
    /// it stood still, it knew before that six are committed, and the record waits for those alone. If it went
    /// down, it knows only what it has heard since: its log grows anew, four are committed, and the record waits
    /// for no more. A cut that comes later is late.
    #[test]
    fn a_log_is_due_once_its_server_goes_on_and_by_what_it_knew_to_be_committed() {
        let node = NodeId::new(0);
        let copied = TraceEvent::RaftSnapshot {
            server: 1,
            range: FIRST_USER_RANGE,
            last_index: 1,
            last_term: 1,
            taken: true,
        };
        let stood = [
            (3, TraceEvent::NodePaused { node }),
            (90, TraceEvent::NodeResumed { node }),
        ];
        let mut went_down = vec![(3, TraceEvent::NodeCrashed { node })];
        went_down.extend((2..=6).map(|index| (90, append(index))));
        went_down.push((90, commit(4)));
        let each = [
            (&[(3, copied)][..], 50, 155),
            (&stood, 130, 145),
            (&went_down, 130, 125),
        ];
        for (stops, seventh, cut) in each {
            let right = trace(stops, seventh, cut);
            assert_eq!(right.late, [], "cut in time after {stops:?}");
            assert_eq!(right.due, 2, "due again after {stops:?}");
            let late = trace(stops, seventh, cut + 10).late;
            assert_eq!(late, [(1, FIRST_USER_RANGE)], "too late after {stops:?}");
        }
    }

    /// Three nodes have applied seven of the eight entries of one range, and then nodes 1 and 3 the eighth.
    /// Whether they are level after `last`, which is of node 2.
    fn level_after(last: &[TraceEvent]) -> bool {
        let range = FIRST_USER_RANGE;
        let mut level = Level::default();
        let first = (1..=NODES).map(|server| applied(server, range, 7));
        let eighth = [commit(8), applied(1, range, 8), applied(3, range, 8)];
        for event in first.chain(eighth).chain(last.iter().cloned()) {
            level.read(&event);
        }
        level.is_even()
    }

    fn applied(server: u64, range: u64, index: u64) -> TraceEvent {
        TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term: 1,
            hash: 0,
            key: None,
            effect: ApplyEffect::Applied,
        }
    }

    /// The start of node 2 that finds `applied` on its disk.
    fn starts_with(applied: u64) -> TraceEvent {
        TraceEvent::RaftRecovered {
            server: 2,
            range: FIRST_USER_RANGE,
            term: 1,
            applied,
            last_index: 8,
            incarnation: 1,
            state: RecoveredAs::Neither,
        }
    }

    /// A crash can leave a replica that has applied an entry, and no record of that. Its start says it. One of
    /// ten thousand seeds came to that, and was red for it.
    #[test]
    fn a_replica_is_level_by_what_its_start_finds() {
        assert!(!level_after(&[]), "node 2 has not applied the eighth");
        assert!(level_after(&[applied(2, FIRST_USER_RANGE, 8)]), "it has");
        assert!(level_after(&[starts_with(8)]), "its disk had it already");
    }

    /// What a replica had applied before a crash and has not on its disk after it does not count.
    #[test]
    fn a_replica_that_starts_with_less_is_not_level_until_it_has_applied_it_again() {
        let eighth = applied(2, FIRST_USER_RANGE, 8);
        let mut last = vec![eighth.clone(), starts_with(5)];
        assert!(!level_after(&last), "its disk has five");
        last.push(eighth);
        assert!(level_after(&last), "it has applied the rest again");
    }
}

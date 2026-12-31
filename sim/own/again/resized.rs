//! Two nodes of the program lose their engines one after the other, while ranges are split and merged, and
//! then the third is away for good.
//!
//! It is the run of [`super`] with an operator beside the clients. He asks for a split or a merge until it
//! has been done, and asks every node each time, so more than one entry can come of it. The seed says when he
//! begins while node 3 is rebuilt: as it goes down, as its replica of the range that he asks about has its
//! state again, or once every replica there votes. In between the first one can bring the split into the log
//! of a replica that is told just then that it votes again.
//!
//! The second node loses its engine only once every replica of node 3 votes again. In the end each range has
//! one replica of either, and none that never lost its store. So a leader is elected by two stores that were
//! built after a loss.
//!
//! The file of the program has nodes refuse to merge. The run of a merge sets the wait that lets them.
// D-316

use std::collections::{BTreeMap, BTreeSet};
use std::iter::repeat_n;
use std::num::NonZeroU64;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_client::ClientConfig;
use ananke_env::sim::{NetFaults, RunHeader, Sim, SimConfig, SimEnv, TraceRecord};
use ananke_env::{
    Clock, Environment, FileSystem, Network, NodeId, RangeCause, Socket, TraceEvent, race,
};
use ananke_raft::client::Request;
use ananke_raft::{Command, ServerId};
use ananke_server::settings::Settings;
use ananke_shard::client::RangedRequest;
use ananke_shard::identity::{Named, Variant};
use ananke_shard::range::RangeId;
use ananke_shard::server::ServerConfig;
use ananke_shard::system::FIRST_USER_RANGE;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use bytes::Bytes;
use moirae_sched::Pcg32;

use super::{CLIENTS, MOST, Shared, client, holds, loses_its_engine};
use crate::identity::{FOUNDING, found_by, founder};
use crate::own::{KEYS, NODES, addr, client_addr, file, pick, usual};
use crate::tally;

/// The node that loses its engine first.
const FIRST: u64 = 3;
/// Where the operator cuts the user range.
const CUT: &str = KEYS[2];
/// How many ticks a merge's coordinator waits for the range to the right.
const WAIT: u64 = 200;
/// The number that the operator asks by. The three highest bits say which of a node's own tasks asks, and a
/// node drops a client's packet that has the second one.
const OPERATOR: u64 = u64::MAX >> 3;
/// How the nodes start: by the rules, whatever a run breaks.
const RULES: Variant = Variant::Correct;

/// What the operator asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    /// One split, while node 3 is rebuilt.
    Split,
    /// A split before the first loss, a merge while node 3 is rebuilt, a split once its replicas vote again,
    /// and a merge once those of the second node do.
    Merge,
}

/// When the operator begins to ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum When {
    Down,
    Filled,
    Told,
}

/// What the operator is to ask for: the range, its generation, and the command.
type Wanted = Arc<Mutex<Option<(u64, u64, Command)>>>;

/// Asks every node for what is wanted, each time as a new request, until it is wanted no more. What comes of
/// it is in the trace.
async fn operator(env: SimEnv, wanted: Wanted, wait: Duration) {
    let at = client_addr(CLIENTS);
    let sock = env.net().bind(at).await.expect("a socket");
    let sock = Named::client_of(env.clone(), sock, None);
    let mut seq = 0;
    loop {
        let asked = tally(&wanted).clone();
        let mut pause = Duration::from_millis(2);
        if let Some((range, generation, command)) = asked {
            for to in 1..=NODES {
                seq += 1;
                let request = RangedRequest {
                    range: RangeId(range),
                    generation,
                    request: Request {
                        client: OPERATOR,
                        seq,
                        command: command.clone(),
                    },
                };
                let _ = sock.send(addr(to), request.encode()).await;
            }
            pause = wait;
        }
        let until = env.clock().now() + pause;
        while env.clock().now() < until {
            let left = until.duration_since(env.clock().now());
            let _ = race(&env, pin!(sock.recv()), pin!(env.clock().sleep(left))).await;
        }
    }
}

/// What the run has seen of the trace so far. A node goes by the number that its file gives it.
#[derive(Default)]
struct Seen {
    records: usize,
    /// Of each range the latest term that had a leader, and that leader.
    leaders: BTreeMap<u64, (u64, u64)>,
    generations: BTreeMap<u64, u64>,
    /// The nodes that have lost their engine.
    lost: BTreeSet<u64>,
    /// The replicas that have a state and have said whether it is marked, by the node and the range.
    held: BTreeSet<(u64, u64)>,
    /// Those whose store says that it was built after a loss, and those that were told that they vote again.
    marked: BTreeSet<(u64, u64)>,
    told: BTreeSet<(u64, u64)>,
    /// The right halves that splits on this node have made since its loss.
    halves: BTreeSet<(u64, u64)>,
    /// The right range of each split, in the order of their first apply, and of each merge.
    splits: Vec<u64>,
    merges: BTreeSet<u64>,
    /// How many splits a rebuilt node applied that found the right half there, and how many merges one
    /// applied.
    found: usize,
    joined: usize,
}

impl Seen {
    fn read(&mut self, sim: &Sim, nodes: &[NodeId]) {
        let fresh = sim.trace_from(self.records);
        self.records += fresh.len();
        for record in &fresh {
            let on = nodes.iter().position(|node| Some(*node) == record.node);
            let Some(on) = on.map(|at| at as u64 + 1) else {
                continue;
            };
            match &record.event {
                TraceEvent::RaftLeader { range, term, .. } => {
                    let latest = self.leaders.entry(*range).or_default();
                    *latest = (*latest).max((*term, on));
                }
                TraceEvent::RaftRefused { .. } => {
                    self.lost.insert(on);
                    for of in [&mut self.held, &mut self.marked, &mut self.told] {
                        of.retain(|(node, _)| *node != on);
                    }
                }
                TraceEvent::RaftReseeded { range, .. } => {
                    self.marked.insert((on, *range));
                }
                // A start and an install say just before this whether the store is marked, and a split says it of
                // a right half with a mark. One without a mark has its first line as it hears its leader. That a
                // range was made is in the trace some milliseconds before, and says nothing of a mark.
                TraceEvent::RaftRecovered { range, .. } | TraceEvent::RaftTerm { range, .. } => {
                    self.held.insert((on, *range));
                }
                TraceEvent::RaftVotesAgain { range, .. } => {
                    self.told.insert((on, *range));
                }
                TraceEvent::RangeDescriptor {
                    range, generation, ..
                } => {
                    let latest = self.generations.entry(*range).or_default();
                    *latest = (*latest).max(*generation);
                }
                TraceEvent::RangeSplit { right, .. } => {
                    if !self.splits.contains(right) {
                        self.splits.push(*right);
                    }
                    self.found += usize::from(self.held.contains(&(on, *right)));
                }
                TraceEvent::RangeCreated { range, cause, .. } => {
                    if *cause == RangeCause::Split && self.lost.contains(&on) {
                        self.halves.insert((on, *range));
                    }
                }
                TraceEvent::RangeMerged { right, .. } => {
                    self.merges.insert(*right);
                    self.joined += usize::from(self.lost.contains(&on));
                }
                TraceEvent::RangeRemoved { range, .. } => {
                    for of in [&mut self.held, &mut self.marked, &mut self.told] {
                        of.remove(&(on, *range));
                    }
                }
                _ => {}
            }
        }
    }

    /// The ranges that there are.
    fn ranges(&self) -> BTreeSet<u64> {
        let all = self.leaders.keys().chain(&self.splits);
        let live = all.filter(|range| !self.merges.contains(range));
        live.copied().collect()
    }

    /// Whether every range has had a leader and has a replica on `node` that votes. One on a node that never
    /// lost its store does.
    fn votes(&self, node: u64) -> bool {
        self.ranges().iter().all(|range| {
            let (at, led) = ((node, *range), self.leaders.contains_key(range));
            let told = !self.marked.contains(&at) || self.told.contains(&at);
            led && (!self.lost.contains(&node) || self.held.contains(&at) && told)
        })
    }

    /// Whether every replica of every range votes.
    fn all_vote(&self) -> bool {
        (1..=NODES).all(|node| self.votes(node))
    }

    /// The right half of the last split, until a merge takes it in.
    fn right(&self) -> Option<u64> {
        let right = self.splits.last().copied();
        right.filter(|right| !self.merges.contains(right))
    }

    fn is_split(&self) -> bool {
        self.right().is_some()
    }

    fn is_merged(&self) -> bool {
        !self.splits.is_empty() && self.right().is_none()
    }
}

/// A step of a run that did not end in time.
type Late = &'static str;

/// A run while it goes on.
struct Stage {
    sim: Sim,
    seen: Seen,
    nodes: Vec<NodeId>,
    configs: Vec<ServerConfig>,
    timeout: Duration,
    drawn: Pcg32,
    wanted: Wanted,
    shared: Arc<Mutex<Shared>>,
    /// Where the trace stood as the last node went away for good.
    alone: Option<usize>,
}

impl Stage {
    /// Goes on until it is `done`.
    ///
    /// # Errors
    ///
    /// `what`, if it is not done in time. The next steps count on it: a second store is lost only once the
    /// first one votes. So the run ends there.
    fn until(&mut self, what: Late, done: impl Fn(&Seen) -> bool) -> Result<(), Late> {
        // The first steps are short, so that what is asked for at once comes at once.
        let short = repeat_n(Duration::from_millis(1), 1_000);
        let long = repeat_n(self.timeout, pick(MOST.into()));
        let in_time = short.chain(long).any(|step| {
            self.sim.run_for(step);
            self.seen.read(&self.sim, &self.nodes);
            done(&self.seen)
        });
        in_time.then_some(()).ok_or(what)
    }

    /// Has the operator ask for `command` on the user range.
    fn asks(&self, command: Command) {
        let user = FIRST_USER_RANGE;
        let generation = self.seen.generations.get(&user).copied();
        *tally(&self.wanted) = Some((user, generation.unwrap_or_default(), command));
    }

    /// Goes on until what the operator asks for is `done`, and has him ask no more.
    fn until_done(&mut self, what: Late, done: impl Fn(&Seen) -> bool) -> Result<(), Late> {
        self.until(what, done)?;
        *tally(&self.wanted) = None;
        Ok(())
    }

    fn loses_its_engine(&mut self, id: u64, what: Late) -> Result<(), Late> {
        let at = pick(id - 1);
        let (node, config) = (self.nodes[at], &self.configs[at]);
        loses_its_engine(&mut self.sim, node, config, self.timeout, RULES);
        self.until(what, |seen| seen.lost.contains(&id))
    }

    /// By chance the first node goes down once more, and comes back with what it has.
    fn first_goes_down_again(&mut self) {
        if self.drawn.below(2) != 0 {
            return;
        }
        let pause = u32::try_from(self.drawn.below(200)).expect("small");
        self.sim.run_for(self.timeout * pause / 100);
        let first = pick(FIRST - 1);
        self.sim.crash(self.nodes[first]);
        self.sim.run_for(self.timeout);
        self.sim.restart(self.nodes[first]);
        let (env, config) = (self.sim.env(self.nodes[first]), self.configs[first].clone());
        env.clone()
            .spawn("node", founder(env, config, FOUNDING, RULES));
    }

    /// Every step of a run by `course`.
    fn goes(&mut self, course: Course) -> Result<(), Late> {
        let split = || Command::Split {
            key: Bytes::from_static(CUT.as_bytes()),
            right: 0,
        };
        self.until("the start", |seen| {
            seen.leaders.contains_key(&FIRST_USER_RANGE) && seen.all_vote()
        })?;
        self.sim.run_for(self.timeout * 5);
        if course == Course::Merge {
            self.asks(split());
            self.until_done("the first split", Seen::is_split)?;
            self.until("the first right half", Seen::all_vote)?;
        }

        // The first node loses its engine, and the operator asks.
        let when = [When::Down, When::Filled, When::Told][pick(self.drawn.below(3))];
        let (command, done): (Command, fn(&Seen) -> bool) = match course {
            Course::Split => (split(), Seen::is_split),
            Course::Merge => {
                let right = self.seen.right().unwrap_or_default();
                (Command::RequestMerge { right }, Seen::is_merged)
            }
        };
        if when == When::Down {
            self.asks(command.clone());
        }
        self.loses_its_engine(FIRST, "the first loss")?;
        match when {
            When::Down => {}
            When::Filled => self.until("the first range", |seen| {
                seen.held.contains(&(FIRST, FIRST_USER_RANGE))
            })?,
            When::Told => self.until("the first word", |seen| seen.votes(FIRST))?,
        }
        let pause = Duration::from_millis(self.drawn.below(20));
        self.sim.run_for(pause);
        self.asks(command);
        self.first_goes_down_again();
        self.until_done("what the operator asked", done)?;
        self.until("the first node's votes", Seen::all_vote)?;
        if course == Course::Merge {
            self.asks(split());
            self.until_done("the second split", Seen::is_split)?;
            self.until("the second right half", Seen::all_vote)?;
        }

        // Then the second one, once every replica of the first one votes.
        let second = self.drawn.below(2) + 1;
        self.loses_its_engine(second, "the second loss")?;
        self.first_goes_down_again();
        self.until("the second node's votes", Seen::all_vote)?;
        if course == Course::Merge {
            let right = self.seen.right().unwrap_or_default();
            self.asks(Command::RequestMerge { right });
            self.until_done("the second merge", Seen::is_merged)?;
            self.until("the votes after it", Seen::all_vote)?;
        }

        // The one that lost nothing goes for good.
        let away = FIRST - second;
        self.alone = Some(self.sim.trace_len());
        self.sim.crash(self.nodes[pick(away - 1)]);
        self.sim.run_for(self.timeout * 40);
        self.until("a leader for each range", |seen| {
            let led = |range: &u64| seen.leaders[range].1 != away;
            seen.ranges().iter().all(led)
        })?;
        tally(&self.shared).stop = true;
        let shared = self.shared.clone();
        self.until("the clients", |_| tally(&shared).ended == CLIENTS)
    }
}

/// What came of a run.
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// What the operator asked for.
    pub course: Course,
    /// The first step of the run that did not end in time.
    pub late: Option<&'static str>,
    /// How many right halves a split made on a rebuilt node, and how many of them its store marked.
    pub halves: (usize, usize),
    /// How many splits on a rebuilt node found their right half there.
    pub found: usize,
    /// How many merges applied on a node after its loss.
    pub merges: usize,
    /// How often a rebuilt store led, from the last loss on.
    pub led: usize,
    /// The run's header.
    pub run: RunHeader,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// Runs `seed` by `course`, on nodes that make right halves by the rule, or by `bug`.
///
/// # Panics
///
/// If the settings do not fit, or a disk does not take what a start needs.
#[must_use]
pub fn run(seed: u64, course: Course, bug: Option<NodeVariant>) -> Report {
    let file = file(seed);
    let timeout = Duration::from_millis(file.election_timeout_ms);
    let mut drawn = moirae_sched::stream(seed, "again-resized");
    let mut config = SimConfig::new(seed);
    config.lean = crate::lean::chosen();
    // A packet can come after one that was sent much later.
    config.net = NetFaults {
        delay_max: Duration::from_millis([10, 30, 90][pick(drawn.below(3))]),
        ..usual()
    };
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint = SimConfig::run_length_hint_for(6, timeout * 60);
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let configs = (1..=NODES).map(|id| {
        let own = Settings {
            id: ServerId(id),
            listen: addr(id),
            ..file.clone()
        };
        let mut own = own.server_config().expect("the settings fit");
        if course == Course::Merge {
            own.merge_wait = NonZeroU64::new(WAIT);
        }
        if let Some(bug) = bug {
            own.node = NodeVariants::of(&[bug]);
        }
        own
    });
    let configs: Vec<ServerConfig> = configs.collect();
    let shared = Arc::new(Mutex::new(Shared::default()));
    for i in 0..CLIENTS {
        let config = ClientConfig {
            patience: timeout * 10,
            named: true,
            ..ClientConfig::new(client_addr(i), file.cluster.nodes.clone())
        };
        let env = sim.add_node();
        let env = sim.env(env);
        let work = client(env.clone(), config, timeout / 5, shared.clone());
        env.spawn("client", work);
    }
    let wanted = Wanted::default();
    let env = sim.add_node();
    let env = sim.env(env);
    env.clone()
        .spawn("operator", operator(env, wanted.clone(), timeout / 2));
    for (node, config) in nodes.iter().zip(&configs) {
        let (env, config) = (sim.env(*node), config.clone());
        env.clone().spawn("node", async move {
            let made = env.fs().create_dir_all(&config.engine.dir).await;
            made.expect("a directory");
            let written = found_by(env.clone(), &config, RULES).await;
            written.expect("the disk takes it");
            founder(env, config, FOUNDING, RULES).await;
        });
    }

    let mut stage = Stage {
        sim,
        seen: Seen::default(),
        nodes,
        configs,
        timeout,
        drawn,
        wanted,
        shared,
        alone: None,
    };
    let late = stage.goes(course).err();
    let Stage {
        sim, seen, alone, ..
    } = stage;
    let (run, records) = (sim.run_header(), sim.trace());
    let leads = |record: &&TraceRecord| matches!(record.event, TraceEvent::RaftLeader { .. });
    let mut marked = BTreeSet::new();
    for record in &records {
        if let TraceEvent::RaftReseeded { server, range } = record.event {
            marked.insert((server, range));
        }
    }
    Report {
        seed,
        course,
        late,
        halves: (seen.halves.len(), seen.halves.intersection(&marked).count()),
        found: seen.found,
        merges: seen.joined,
        led: alone.map_or(0, |from| records[from..].iter().filter(leads).count()),
        run,
        records,
    }
}

impl Report {
    /// The run in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}: splits made {} right halves on rebuilt nodes, {} of them marked, and found {} there; {} merges; \
             rebuilt stores led {} times at the end; late: {:?}",
            self.seed, self.halves.0, self.halves.1, self.found, self.merges, self.led, self.late
        )
    }

    /// What has to hold of a run.
    ///
    /// # Errors
    ///
    /// The first thing that does not.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        holds(&self.records).or_else(fail)?;
        match self.late {
            Some(what) => fail(format!("not in time: {what}")),
            None => Ok(()),
        }
    }

    /// The trace as moirae JSONL (D-052).
    ///
    /// # Panics
    ///
    /// If the records do not export, which the export's own tests exclude.
    #[must_use]
    pub fn jsonl(&self) -> String {
        let export = ananke_env::moirae::Export::new(&ananke_shard::frame::studio);
        let trace = self.run.to_moirae(&self.records, &export);
        trace.expect("the trace exports to moirae v2")
    }
}

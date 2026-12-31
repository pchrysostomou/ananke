//! Two nodes of the program lose their engines one after the other, while ranges are split and merged, and then the
//! third is away for good.
//!
//! It is the run of [`super`] with an operator beside the clients. He asks for a split or a merge until it has been
//! done, and asks every node each time, so more than one entry can come of it. The seed says when he begins while node 3
//! is rebuilt: as it goes down, as its replica of the range that he asks about has its state again, or once every
//! replica there votes. In between the first one can bring the split into the log of a replica that is told just then
//! that it votes again.
//!
//! The second node loses its engine only once every replica of node 3 votes again. In the end each range has one replica
//! of either, and none that never lost its store. So a leader is elected by two stores that were built after a loss.
//!
//! The file of the program has nodes refuse to merge. The run of a merge sets the wait that lets them.
// D-316

use std::collections::{BTreeMap, BTreeSet};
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

/// What the operator asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    /// One split, while node 3 is rebuilt.
    Split,
    /// A split before the first loss, a merge while node 3 is rebuilt, a split once its replicas vote again, and a merge
    /// once those of the second node do.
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

/// Asks every node for what is wanted, each time as a new request, until it is wanted no more. What comes of it is in
/// the trace.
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
                        client: u64::MAX / 3,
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
    /// The replicas that have a state, by the node and the range.
    held: BTreeSet<(u64, u64)>,
    /// Those whose store says that it was built after a loss, and those that were told that they vote again.
    marked: BTreeSet<(u64, u64)>,
    told: BTreeSet<(u64, u64)>,
    /// The right halves that splits on this node have made since its loss.
    halves: BTreeSet<(u64, u64)>,
    /// The right range of each split, in the order of their first apply, and of each merge.
    splits: Vec<u64>,
    merges: BTreeSet<u64>,
    /// How many splits a rebuilt node applied that found the right half there, and how many merges one applied.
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
                    self.held.insert((on, *range));
                    self.marked.insert((on, *range));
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
                    self.held.insert((on, *range));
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

    /// Whether every range has had a leader and has a replica on `node` that votes. One on a node that never lost its
    /// store does.
    fn votes(&self, node: u64) -> bool {
        self.ranges().iter().all(|range| {
            let (at, led) = ((node, *range), self.leaders.contains_key(range));
            let told = !self.marked.contains(&at) || self.told.contains(&at);
            led && (!self.lost.contains(&node) || self.held.contains(&at) && told)
        })
    }

    /// The right half of the last split, until a merge takes it in.
    fn right(&self) -> Option<u64> {
        let right = self.splits.last().copied();
        right.filter(|right| !self.merges.contains(right))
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
    let rules = Variant::Correct;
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
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            founder(env, config, FOUNDING, rules).await;
        });
    }

    let (mut seen, mut late) = (Seen::default(), None);
    let mut until =
        |sim: &mut Sim, seen: &mut Seen, what: &'static str, done: &dyn Fn(&Seen) -> bool| {
            // The first steps are short, so that what is asked for at once comes at once.
            let short = (0..1_000).map(|_| Duration::from_millis(1));
            let long = (0..MOST).map(|_| timeout);
            let in_time = late.is_some()
                || short.chain(long).any(|step| {
                    sim.run_for(step);
                    seen.read(sim, &nodes);
                    done(seen)
                });
            if !in_time {
                late = Some(what);
            }
        };
    let user = FIRST_USER_RANGE;
    let all = |seen: &Seen| (1..=NODES).all(|node| seen.votes(node));
    let asks = |seen: &Seen, command: Command| {
        let generation = seen.generations.get(&user).copied().unwrap_or_default();
        *tally(&wanted) = Some((user, generation, command));
    };
    let split = || Command::Split {
        key: Bytes::from_static(CUT.as_bytes()),
        right: 0,
    };
    let is_split = |seen: &Seen| seen.right().is_some();
    let is_merged = |seen: &Seen| !seen.splits.is_empty() && seen.right().is_none();
    until(&mut sim, &mut seen, "the start", &|seen| {
        seen.leaders.contains_key(&user) && all(seen)
    });
    sim.run_for(timeout * 5);
    if course == Course::Merge {
        asks(&seen, split());
        until(&mut sim, &mut seen, "the first split", &is_split);
        *tally(&wanted) = None;
        until(&mut sim, &mut seen, "the first right half", &all);
    }

    // The first node loses its engine, and the operator asks.
    let first = pick(FIRST - 1);
    let when = [When::Down, When::Filled, When::Told][pick(drawn.below(3))];
    let (command, done): (Command, &dyn Fn(&Seen) -> bool) = match course {
        Course::Split => (split(), &is_split),
        Course::Merge => {
            let right = seen.right().unwrap_or_default();
            (Command::RequestMerge { right }, &is_merged)
        }
    };
    if when == When::Down {
        asks(&seen, command.clone());
    }
    loses_its_engine(&mut sim, nodes[first], &configs[first], timeout, rules);
    until(&mut sim, &mut seen, "the first loss", &|seen| {
        seen.lost.contains(&FIRST)
    });
    match when {
        When::Down => {}
        When::Filled => until(&mut sim, &mut seen, "the first range", &|seen| {
            seen.held.contains(&(FIRST, user))
        }),
        When::Told => until(&mut sim, &mut seen, "the first word", &|seen| {
            seen.votes(FIRST)
        }),
    }
    sim.run_for(Duration::from_millis(drawn.below(20)));
    asks(&seen, command);
    // By chance the rebuilt node goes down again on the way, and comes back with what it has.
    let again = |sim: &mut Sim, pause: u64| {
        sim.run_for(timeout * u32::try_from(pause).expect("small") / 100);
        sim.crash(nodes[first]);
        sim.run_for(timeout);
        sim.restart(nodes[first]);
        let (env, config) = (sim.env(nodes[first]), configs[first].clone());
        env.clone()
            .spawn("node", founder(env, config, FOUNDING, rules));
    };
    if drawn.below(2) == 0 {
        again(&mut sim, drawn.below(200));
    }
    until(&mut sim, &mut seen, "what the operator asked", done);
    *tally(&wanted) = None;
    until(&mut sim, &mut seen, "the first node's votes", &all);
    if course == Course::Merge {
        asks(&seen, split());
        until(&mut sim, &mut seen, "the second split", &is_split);
        *tally(&wanted) = None;
        until(&mut sim, &mut seen, "the second right half", &all);
    }

    // Then the second one, once every replica of the first one votes.
    let second = drawn.below(2) + 1;
    let at = pick(second - 1);
    loses_its_engine(&mut sim, nodes[at], &configs[at], timeout, rules);
    until(&mut sim, &mut seen, "the second loss", &|seen| {
        seen.lost.contains(&second)
    });
    if drawn.below(2) == 0 {
        again(&mut sim, drawn.below(200));
    }
    until(&mut sim, &mut seen, "the second node's votes", &all);
    if course == Course::Merge {
        let right = seen.right().unwrap_or_default();
        asks(&seen, Command::RequestMerge { right });
        until(&mut sim, &mut seen, "the second merge", &is_merged);
        *tally(&wanted) = None;
        until(&mut sim, &mut seen, "the votes after it", &all);
    }

    // The one that lost nothing goes for good.
    let away = FIRST - second;
    let alone = sim.trace_len();
    sim.crash(nodes[pick(away - 1)]);
    sim.run_for(timeout * 40);
    until(&mut sim, &mut seen, "a leader for each range", &|seen| {
        let led = |range: &u64| seen.leaders[range].1 != away;
        seen.ranges().iter().all(led)
    });
    tally(&shared).stop = true;
    until(&mut sim, &mut seen, "the clients", &|_| {
        tally(&shared).ended == CLIENTS
    });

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
        led: records[alone..].iter().filter(leads).count(),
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

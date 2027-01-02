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
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::system::{FIRST_USER_RANGE, META_RANGE, ROOT_RANGE};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use bytes::Bytes;
use moirae_sched::Pcg32;

use super::{CLIENTS, MOST, Shared, client, holds, loses_its_engine};
use crate::identity::{FOUNDING, found_by, founder};
use crate::own::{KEYS, NODES, addr, client_addr, file, pick, usual};
use crate::tally;

pub mod made_after;
pub mod settled;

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

/// When the operator begins to ask, as node 3 is rebuilt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    /// As it goes down.
    Down,
    /// As its replica of the user range has its state again.
    Filled,
    /// Once every replica on it votes.
    Told,
}

/// When the operator of the run of `seed` begins. Three seeds in a row have the same, since the settings
/// that the seed draws go by every third one.
fn when(seed: u64) -> When {
    match seed / 3 % 3 {
        0 => When::Down,
        1 => When::Filled,
        _ => When::Told,
    }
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

/// The split that the operator asks for. The node that makes it draws the number of the right half.
fn split() -> Command {
    Command::Split {
        key: Bytes::from_static(CUT.as_bytes()),
        right: 0,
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
    /// The right halves that splits on this node have made since its loss, each with whether the parent's
    /// store had been told by then.
    halves: BTreeMap<(u64, u64), bool>,
    /// The right range of each split, in the order of their first apply, and of each merge.
    splits: Vec<u64>,
    merges: BTreeSet<u64>,
    /// How many splits a rebuilt node applied that found the right half there.
    found: usize,
    /// How many merges a rebuilt node applied while one of the two stores had not been told, and how many
    /// once both had.
    joined: [usize; 2],
    /// In how many ranges the first node says that it is not settled.
    // D-320
    unsettled: Option<u32>,
    /// Where the last split of a range lies in the log of a node that has applied it, by the node and the range.
    // D-320
    split_at: BTreeMap<(u64, u64), u64>,
    /// The nodes and ranges whose log has thrown that split away.
    // D-320
    thrown_away: BTreeSet<(u64, u64)>,
    /// Through which entry a node's log was thrown away last, by the node and the range.
    // D-326
    compacted: BTreeMap<(u64, u64), u64>,
    /// Where the last fence for the new store of a node lies in the log of its leader, by the range and the node.
    // D-326
    fences: BTreeMap<(u64, u64), u64>,
    /// How far each range is committed.
    // D-326
    committed: BTreeMap<u64, u64>,
    /// Where the log of a range has the last entry that the operator asked for.
    // D-326
    asked_at: BTreeMap<u64, u64>,
    /// The last entry that a node's log took, by the node and the range.
    // D-326
    ends: BTreeMap<(u64, u64), u64>,
    /// Where the log of a replica ended as its word came, and how far a replica has applied its log since its node
    /// started last, both by the node and the range.
    // D-326
    word_at: BTreeMap<(u64, u64), u64>,
    applied: BTreeMap<(u64, u64), u64>,
}

impl Seen {
    fn read(&mut self, sim: &Sim, nodes: &[NodeId]) {
        let fresh = sim.trace_from(self.records);
        self.records += fresh.len();
        for record in &fresh {
            if matches!(record.event, TraceEvent::NodeCrashed { node } if node == nodes[pick(FIRST - 1)])
            {
                self.unsettled = None;
            }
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
                    for of in [&mut self.ends, &mut self.word_at, &mut self.applied] {
                        of.retain(|(node, _), _| *node != on);
                    }
                }
                TraceEvent::NodeCrashed { .. } => {
                    self.applied.retain(|(node, _), _| *node != on);
                }
                TraceEvent::RaftApply { range, index, .. } => {
                    self.applied.insert((on, *range), *index);
                }
                TraceEvent::RaftFenced {
                    range,
                    follower,
                    index,
                    ..
                } => {
                    self.fences.insert((*range, *follower), *index);
                }
                TraceEvent::RaftCommit { range, index, .. } => {
                    let furthest = self.committed.entry(*range).or_default();
                    *furthest = (*furthest).max(*index);
                }
                TraceEvent::RaftProposed {
                    range,
                    client: OPERATOR,
                    index,
                    ..
                } => {
                    self.asked_at.insert(*range, *index);
                }
                TraceEvent::RaftAppend { range, index, .. } => {
                    self.ends.insert((on, *range), *index);
                }
                TraceEvent::RaftReseeded { range, .. } => {
                    self.marked.insert((on, *range));
                }
                // A start and an install say just before this whether the store is marked, and a split says it of
                // a right half with a mark. One without a mark has its first line as it hears its leader. That a
                // range was made is in the trace some milliseconds before, and says nothing of a mark.
                TraceEvent::RaftRecovered { range, applied, .. } => {
                    self.held.insert((on, *range));
                    self.applied.insert((on, *range), *applied);
                }
                TraceEvent::RaftTerm { range, .. } => {
                    self.held.insert((on, *range));
                }
                TraceEvent::RaftVotesAgain {
                    range, last_index, ..
                } => {
                    self.told.insert((on, *range));
                    self.word_at.insert((on, *range), *last_index);
                }
                TraceEvent::NodeUnsettled { ranges, .. } if on == FIRST => self.unsettled = *ranges,
                TraceEvent::RangeDescriptor {
                    range, generation, ..
                } => {
                    let latest = self.generations.entry(*range).or_default();
                    *latest = (*latest).max(*generation);
                }
                TraceEvent::RangeSplit {
                    range,
                    right,
                    index,
                    ..
                } => {
                    self.split_at.insert((on, *range), *index);
                    self.thrown_away.remove(&(on, *range));
                    if !self.splits.contains(right) {
                        self.splits.push(*right);
                    }
                    self.found += usize::from(self.held.contains(&(on, *right)));
                }
                TraceEvent::RaftCompacted { range, through, .. } => {
                    self.compacted.insert((on, *range), *through);
                    let split = self.split_at.get(&(on, *range));
                    if split.is_some_and(|split| split <= through) {
                        self.thrown_away.insert((on, *range));
                    }
                }
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Split,
                    parent: Some(parent),
                    ..
                } if self.lost.contains(&on) => {
                    let told = self.votes_in(on, *parent);
                    self.halves.insert((on, *range), told);
                }
                TraceEvent::RangeMerged { range, right, .. } => {
                    self.merges.insert(*right);
                    if self.lost.contains(&on) {
                        let told = self.votes_in(on, *range) && self.votes_in(on, *right);
                        self.joined[usize::from(told)] += 1;
                    }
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

    /// Whether the run has begun: the user range has had a leader. No node has lost its store by then.
    fn has_begun(&self) -> bool {
        self.leaders.contains_key(&FIRST_USER_RANGE)
    }

    /// The ranges that there are. Those that the cluster is founded with count before they have had a leader. On eight of
    /// 20,000 runs one of them got its first leader only when the rebuilt node had its word in all the others. As long as
    /// only ranges that had had a leader counted, such a run went on without that node's vote there (run 53234065773).
    fn ranges(&self) -> BTreeSet<u64> {
        let founded = [ROOT_RANGE.get(), META_RANGE.get(), FIRST_USER_RANGE];
        let all = founded.iter().chain(self.leaders.keys());
        let live = all.chain(&self.splits);
        let live = live.filter(|range| !self.merges.contains(range));
        live.copied().collect()
    }

    /// Whether the replica of `range` on `node` votes. One on a node that never lost its store does.
    fn votes_in(&self, node: u64, range: u64) -> bool {
        let at = (node, range);
        let told = !self.marked.contains(&at) || self.told.contains(&at);
        !self.lost.contains(&node) || self.held.contains(&at) && told
    }

    /// Whether every range has had a leader and has a replica on `node` that votes.
    fn votes(&self, node: u64) -> bool {
        self.ranges()
            .iter()
            .all(|range| self.leaders.contains_key(range) && self.votes_in(node, *range))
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

    /// Whether the log of `range` on `node` has what the operator asked for last.
    // D-326
    fn has_what_was_asked(&self, node: u64, range: u64) -> bool {
        let (end, asked) = (self.ends.get(&(node, range)), self.asked_at.get(&range));
        asked.is_some_and(|asked| end.is_some_and(|end| end >= asked))
    }

    /// Whether each replica of `node` has applied what its log held as its word came. Before that the node cannot tell
    /// whether a split from before its loss lies ahead there, and it is not settled (D-320).
    // D-326
    fn has_applied_its_words(&self, node: u64) -> bool {
        let at = |of: &BTreeMap<(u64, u64), u64>, range| of.get(&(node, range)).copied();
        let ranges = self.ranges().into_iter();
        let mut ranges = ranges.map(|range| (at(&self.applied, range), at(&self.word_at, range)));
        ranges.all(|(applied, word)| applied >= word)
    }

    fn is_merged(&self) -> bool {
        !self.splits.is_empty() && self.right().is_none()
    }
}

/// A step of a run that did not end in time.
type Late = &'static str;

/// A run while it goes on.
struct Stage {
    /// The rules by which the nodes go.
    rules: Variant,
    sim: Sim,
    seen: Seen,
    nodes: Vec<NodeId>,
    configs: Vec<ServerConfig>,
    timeout: Duration,
    /// What is wrong with the network, by the seed.
    net: NetFaults,
    drawn: Pcg32,
    when: When,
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
        self.until_within(what, MOST, done)
    }

    /// The same with `most` election timeouts behind the first second.
    fn until_within(
        &mut self,
        what: Late,
        most: u32,
        done: impl Fn(&Seen) -> bool,
    ) -> Result<(), Late> {
        // The first steps are short, so that what is asked for at once comes at once.
        let short = repeat_n(Duration::from_millis(1), 1_000);
        let long = repeat_n(self.timeout, pick(most.into()));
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
        loses_its_engine(&mut self.sim, node, config, self.timeout, self.rules);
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
            .spawn("node", founder(env, config, FOUNDING, self.rules));
    }

    /// Every step of a run by `course`.
    fn goes(&mut self, course: Course) -> Result<(), Late> {
        self.until("the start", Seen::has_begun)?;
        self.sim.run_for(self.timeout * 5);
        if course == Course::Merge {
            self.asks(split());
            self.until_done("the first split", Seen::is_split)?;
            self.until("the first right half", Seen::all_vote)?;
        }

        // The first node loses its engine, and the operator asks.
        let (command, done): (Command, fn(&Seen) -> bool) = match course {
            Course::Split => (split(), Seen::is_split),
            Course::Merge => {
                let right = self.seen.right().unwrap_or_default();
                (Command::RequestMerge { right }, Seen::is_merged)
            }
        };
        if self.when == When::Down {
            self.asks(command.clone());
        }
        self.loses_its_engine(FIRST, "the first loss")?;
        match self.when {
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

/// The right halves that splits made on rebuilt nodes, by what the parent's store had been told then.
#[derive(Clone, Copy, Debug, Default)]
pub struct Halves {
    /// It had no word yet.
    pub untold: usize,
    /// It had its word, and marked the half all the same: the split's entry is from before the word.
    pub before: usize,
    /// It had its word, and the half has no mark: the entry lies behind the word.
    pub behind: usize,
}

/// What came of a run.
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// What the operator asked for.
    pub course: Course,
    /// When he began to ask, as node 3 was rebuilt.
    pub when: When,
    /// The first step of the run that did not end in time.
    pub late: Option<&'static str>,
    /// How many right halves splits made on rebuilt nodes.
    pub halves: Halves,
    /// How many splits on a rebuilt node found their right half there.
    pub found: usize,
    /// How many merges a rebuilt node applied while the store of one of the two ranges had not been told that
    /// it votes again, and how many once both had.
    pub merges: [usize; 2],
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
    let mut stage = staged(seed, course, bug, RULES, CLIENTS, None);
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
    let mut halves = Halves::default();
    for (half, told) in &seen.halves {
        *match (told, marked.contains(half)) {
            (false, _) => &mut halves.untold,
            (true, true) => &mut halves.before,
            (true, false) => &mut halves.behind,
        } += 1;
    }
    Report {
        seed,
        course,
        when: when(seed),
        late,
        halves,
        found: seen.found,
        merges: seen.joined,
        led: alone.map_or(0, |from| records[from..].iter().filter(leads).count()),
        run,
        records,
    }
}

/// The nodes, the clients and the operator of the run of `seed`, as they begin. `entries` is how many a log keeps for a
/// silent follower, where the file of the seed does not say it.
fn staged(
    seed: u64,
    course: Course,
    bug: Option<NodeVariant>,
    rules: Variant,
    clients: usize,
    entries: Option<u64>,
) -> Stage {
    let (bug, ranges) = (NodeVariants::of(bug.as_slice()), RangeVariants::default());
    staged_with(seed, course, (bug, ranges), rules, clients, entries)
}

/// The same with what is wrong with the nodes and with their ranges.
// D-326
fn staged_with(
    seed: u64,
    course: Course,
    bugs: (NodeVariants, RangeVariants),
    rules: Variant,
    clients: usize,
    entries: Option<u64>,
) -> Stage {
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
    let net = config.net.clone();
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
        (own.node, own.range_variants) = bugs;
        if let Some(entries) = entries {
            own.raft.snapshot_threshold = entries;
        }
        own
    });
    let configs: Vec<ServerConfig> = configs.collect();
    let shared = Arc::new(Mutex::new(Shared::default()));
    for i in 0..clients {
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

    Stage {
        rules,
        sim,
        seen: Seen::default(),
        nodes,
        configs,
        timeout,
        net,
        drawn,
        when: when(seed),
        wanted,
        shared,
        alone: None,
    }
}

impl Report {
    /// The run in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        let came: Vec<String> = self
            .reached()
            .into_iter()
            .filter(|(_, times)| *times > 0)
            .map(|(what, times)| format!("{what} {times}"))
            .collect();
        format!(
            "seed {}, late: {:?}: {}",
            self.seed,
            self.late,
            came.join(", ")
        )
    }

    /// How often the run came to each thing.
    #[must_use]
    pub fn reached(&self) -> [(&'static str, usize); 9] {
        let asked = |when| usize::from(self.when == when);
        [
            ("asked as the node went down", asked(When::Down)),
            ("asked as it had the range again", asked(When::Filled)),
            ("asked once it voted", asked(When::Told)),
            ("right halves before the word", self.halves.untold),
            ("right halves of an older entry", self.halves.before),
            ("right halves behind the word", self.halves.behind),
            ("merges before a word", self.merges[0]),
            ("merges after both", self.merges[1]),
            ("rebuilt stores led", self.led),
        ]
    }

    /// What has to hold of a run.
    ///
    /// # Errors
    ///
    /// The first thing that does not.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        holds(&self.records).or_else(fail)?;
        if let Some(what) = self.late {
            return fail(format!("not in time: {what}"));
        }
        // A rebuilt node gets a user range by a snapshot, and never by its log (D-225). The range's keys keep
        // the right half out until the split applies.
        match self.found {
            0 => Ok(()),
            found => fail(format!("{found} splits found their right half there")),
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

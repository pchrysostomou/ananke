//! A node with a blank disk takes the place of a lost one, and then a second one does ([`course`]).
//!
//! Three members have the first user ranges, and an operator cuts one of them in two. A client writes and reads
//! all the time. Then, by the seed:
//!
//! 1. A machine is lost for good. A blank one at another address starts with the same file, and a person orders
//!    `replace` there, again and again until it says that it is a member. On half of the seeds the machine whose
//!    node leads starts anew as soon as the new store has its place, so there is an election beside a store that
//!    has nothing yet.
//! 2. Once the new store says that it is settled, a second machine is lost and replaced in the same way. On half of
//!    the seeds the first new store starts anew at that moment, and knows nothing of itself then.
//! 3. On half of the seeds the third machine is lost and replaced as well. Both who take that store in have one from
//!    after a loss themselves, so both count in how many ranges they are not settled.
//! 4. Once each new store is settled, any one of the three goes away for good.
//!
//! In [`crashes`] a machine loses its power while the first of the two is replaced, at one of the writes of
//! [`mod@ananke_shard::identity::replacing`]: the new node at S2, S5 or S6, or one of the two others at S4, between
//! its yes and its answer. The write is on the disk behind that or it is not. The machine starts anew, and by the seed
//! nobody types the order again, but where the new node has nothing on its disk. And where the first new store starts
//! anew it is cut off from the third node, so for a while it cannot know that it is settled.
//!
//! What is asked: no write that was answered is lost, also none from before a store was filled, each term has one
//! leader, each range goes on in the end, no list has one of the two lost stores, no order writes while the other new
//! store is not settled, no new store has its place before the two others have it on their disks, and no new store
//! votes in a range of the founding before it is told that it may.
// D-323

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};

use ananke_env::sim::SimEnv;
use ananke_env::{Clock, Either, Network, Socket, race};
use ananke_raft::apply::user_key;
use ananke_raft::client::Request;
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::identity::file::Read as FileSays;
use ananke_shard::identity::step::{Found, NodeSays};
use ananke_shard::identity::{Named, Replaces, Standing, Told};
use ananke_shard::range::RangeId;

use super::*;
use crate::identity::{FOUNDING, disk, founder};
use crate::raft::client_addr;
use crate::ranges::{RANGES, range_of_key};

pub mod crashed;
pub mod old;
pub mod two;

/// The keys that the client writes all the time. Each of the first ranges has two of them.
const KEYS: u64 = 2 * RANGES;

/// From this number on a key is written once, before the first order, and lies beside one of [`KEYS`]. A store that
/// was filled without its older writes has no value for it, and the others are soon written again.
const ONCE: u64 = 100;

/// How long the client waits for an answer before it asks elsewhere.
const ANSWER: Duration = Duration::from_millis(200);

/// How often a person types the order again.
const TYPED: Duration = Duration::from_secs(3);

/// How often a run came to each of its steps.
pub type Steps = BTreeMap<&'static str, usize>;

/// Every address that one of the three has in a run.
const PLACES: [u64; 6] = [1, 2, 3, 11, 12, 13];

fn key(number: u64) -> Bytes {
    Bytes::from(match number.checked_sub(ONCE) {
        Some(beside) => format!("k{beside}once"),
        None => format!("k{number}"),
    })
}

/// What the client has written and read.
#[derive(Default)]
struct Wrote {
    /// Of each key the last number that was written and answered, and when that write was first sent.
    done: BTreeMap<u64, (u64, Instant)>,
    /// Of each key when its last read was sent that has an answer.
    read: BTreeMap<u64, Instant>,
    writes: usize,
    reads: usize,
    /// How many of the reads were of a key that is written once.
    once: usize,
    /// The last no that the client got, and from where.
    refused: String,
    /// Each read that did not have it.
    lost: Vec<String>,
    /// Whether the first user range is to be cut in two, and how often that was done.
    cut: bool,
    cuts: usize,
}

struct Client {
    env: SimEnv,
    wrote: Arc<Mutex<Wrote>>,
    sock: Named<SimEnv>,
    seq: u64,
    /// For each key, which of [`PLACES`] is asked next.
    places: BTreeMap<u64, usize>,
    /// What it has heard of the ranges. An older descriptor, from a node that is behind, changes nothing in it.
    ranges: Cache,
}

impl Client {
    /// The answer to the last request, if it comes before `until`.
    async fn hears(&self, until: Instant) -> Option<Reply> {
        loop {
            let packet = pin!(self.sock.recv());
            let clock = pin!(self.env.clock().sleep_until(until));
            let Either::Left(Ok((_, bytes))) = race(&self.env, packet, clock).await else {
                return None;
            };
            let answer = RangedResponse::decode(bytes).ok()?;
            if answer.response.seq == self.seq {
                return Some(answer.response.reply);
            }
        }
    }

    /// Asks for `command` at the range of key `number` until it is answered.
    async fn asks(&mut self, number: u64, command: Command) -> Outcome {
        loop {
            if let Some(outcome) = self.tries(number, &command, usize::MAX).await {
                return outcome;
            }
        }
    }

    /// Asks for `command` at the range of key `number`, so many times at most.
    async fn tries(&mut self, number: u64, command: &Command, times: usize) -> Option<Outcome> {
        self.seq += 1;
        for _ in 0..times {
            let beside = key(number % ONCE);
            let first = (RangeId(range_of_key(&beside)), FIRST_GENERATION);
            let (range, generation) = self.place(number).unwrap_or(first);
            let request = RangedRequest {
                range,
                generation,
                request: Request {
                    client: 70,
                    seq: self.seq,
                    command: command.clone(),
                },
            };
            let place = self.places.get(&number).copied().unwrap_or_default();
            let to = server_addr(PLACES[place % PLACES.len()]);
            let _ = self.sock.send(to, request.encode()).await;
            match self.hears(self.env.clock().now() + ANSWER).await {
                // A node that waits says so to a client, and nothing was done there.
                Some(Reply::Outcome(Outcome::Refused(why))) => {
                    self.wrote.lock().expect("no client panics").refused =
                        format!("{why:?} by {to}");
                    self.places.insert(number, place + 1);
                }
                Some(Reply::Outcome(outcome)) => return Some(outcome),
                Some(Reply::RangeMismatch { descriptors }) if self.learns(&descriptors) => {}
                _ => {
                    self.places.insert(number, place + 1);
                }
            }
            self.env.clock().sleep(Duration::from_millis(5)).await;
        }
        None
    }

    /// The range of key `number` and its generation, if it has heard of it. A descriptor has its keys as the
    /// engine has them ([`user_key`]).
    fn place(&self, number: u64) -> Option<(RangeId, u64)> {
        let there = self.ranges.lookup(&user_key(&key(number)))?;
        Some((there.range, there.generation))
    }

    /// Whether `descriptors` say something new.
    fn learns(&mut self, descriptors: &[Bytes]) -> bool {
        let all = descriptors.iter().cloned().map(RangeDescriptor::decode);
        let all: Vec<_> = all.filter_map(Result::ok).collect();
        let new = all.iter().filter(|it| self.ranges.learn(it)).count();
        new > 0
    }

    /// Writes `value` under key `number`. Gives whether that was done.
    async fn writes(&mut self, number: u64, value: u64) -> bool {
        let sent = self.env.clock().now();
        let put = Command::Put {
            key: key(number),
            value: Bytes::from(value.to_string()),
        };
        let done = self.asks(number, put).await == Outcome::Done;
        if done {
            let mut wrote = self.wrote.lock().expect("no client panics");
            wrote.done.insert(number, (value, sent));
            wrote.writes += 1;
        }
        done
    }

    /// Reads key `number`. It has to have the last number that was written there and answered, or a later one.
    async fn reads(&mut self, number: u64) {
        let sent = self.env.clock().now();
        let get = Command::Get { key: key(number) };
        let read = self.asks(number, get).await;
        let mut wrote = self.wrote.lock().expect("no client panics");
        wrote.read.insert(number, sent);
        wrote.reads += 1;
        wrote.once += usize::from(number >= ONCE);
        let has: Option<u64> = match &read {
            Outcome::Value(Some(there)) => std::str::from_utf8(there)
                .ok()
                .and_then(|it| it.parse().ok()),
            _ => None,
        };
        let done = wrote.done.get(&number).map_or(0, |(done, _)| *done);
        if has.unwrap_or(0) < done {
            let name = String::from_utf8_lossy(&key(number)).into_owned();
            wrote.lost.push(if number >= ONCE {
                format!(
                    "{name} was written once, before the first order, and a read gives {read:?}"
                )
            } else {
                format!("{name} had {done} by an answer, and a read gives {read:?}")
            });
        }
    }

    /// Writes some keys once, and then a number under one of the others after the other. Each is read directly behind
    /// its write, and again before the next one. And in each turn one of those is read that were written once.
    async fn runs(mut self) {
        for number in ONCE..ONCE + KEYS {
            while !self.writes(number, 1).await {}
        }
        let wrote = self.wrote.clone();
        let mut number = 0;
        loop {
            number += 1;
            // The answer to a split can stay away, and its range has gone by then. So it is asked for once in each
            // turn, until the two keys are heard to have two ranges.
            let cut = wrote.lock().expect("no client panics").cut;
            if cut {
                let split = Command::Split {
                    key: key(1),
                    right: 0,
                };
                self.tries(0, &split, PLACES.len()).await;
                let of = |number| self.place(number).map(|(range, _)| range);
                let apart = of(1).is_some() && of(1) != of(0);
                let mut wrote = wrote.lock().expect("no client panics");
                (wrote.cut, wrote.cuts) = (!apart, wrote.cuts + usize::from(apart));
            }
            let to = number % KEYS;
            self.reads(to).await;
            self.writes(to, number).await;
            self.reads(to).await;
            self.reads(ONCE + to).await;
        }
    }
}

/// A person who types `replace` for `node` at its machine for as long as `types` says so, until the machine says that
/// it is a member.
pub(super) async fn person(
    env: SimEnv,
    from: SocketAddr,
    to: SocketAddr,
    node: u64,
    types: Arc<AtomicBool>,
) {
    let sock = env.net().bind(from).await.expect("a socket");
    let sock = Named::client(env.clone(), sock);
    let order = Replaces { node, gone: false }.encode();
    loop {
        if types.load(Ordering::Relaxed) {
            let _ = sock.say(to, Kind::Order, 0, &order).await;
        }
        let until = env.clock().now() + TYPED;
        while env.clock().now() < until {
            let packet = pin!(sock.next());
            let clock = pin!(env.clock().sleep_until(until));
            let Either::Left(Ok(taken)) = race(&env, packet, clock).await else {
                continue;
            };
            let told = taken.head.filter(|head| head.kind == Kind::Told);
            let told = told.and_then(|_| Told::decode(&taken.body));
            if matches!(told, Some(Told::Member(..))) {
                return;
            }
        }
    }
}

/// [`since`], for as long as a `replace` may take.
fn comes(sim: &mut Sim, mark: usize, is: impl Fn(&TraceRecord) -> bool) -> Option<Instant> {
    (0..6).find_map(|_| since(sim, mark, Duration::from_millis(50), &is))
}

pub(super) fn has_its_place(of: u64) -> impl Fn(&TraceRecord) -> bool {
    move |record| matches!(record.event, TraceEvent::NodeWritten { node, state: "member", .. } if node == of)
}

fn is_settled(of: u64) -> impl Fn(&TraceRecord) -> bool {
    move |record| matches!(record.event, TraceEvent::NodeUnsettled { node, ranges: Some(0), .. } if node == of)
}

/// The cluster, and where each of the three is by now.
struct Course {
    cluster: Cluster,
    rules: Variant,
    nodes: NodeVariants,
    places: BTreeMap<u64, (u64, NodeId)>,
    /// The stores of the machines that are lost.
    lost: Vec<u64>,
    /// The nodes that are replaced, in this order.
    replaced: Vec<u64>,
    /// The machine with the old store of the first, where that one is not lost at all ([`old`]).
    old: Option<NodeId>,
    /// Where the two machines are that want one place, if this is the course of them ([`two`]).
    two: Option<[u64; 2]>,
    /// Whether the person at the last new machine types the order again.
    types: Arc<AtomicBool>,
}

impl Course {
    /// What is wrong by the trace at any time.
    fn wrong(&self) -> Option<String> {
        let records = self.cluster.sim.trace();
        let old = || {
            let at = self.old?;
            old::against(&records, &self.lost, self.replaced[0], at)
        };
        let two = self
            .two
            .and_then(|at| two::against(&records, self.replaced[0], at));
        // A count that is given twice comes before all that it leads to.
        two.or_else(|| against(&records, &self.lost, &self.replaced))
            .or_else(old)
    }

    /// What is wrong by the trace, and where nothing is, `what`.
    fn fails(&self, what: String) -> Result<Steps, String> {
        let what = self.wrong().unwrap_or(what);
        Err(format!("seed {}: {what}", self.cluster.sim.seed()))
    }

    fn file(&self, id: u64) -> ServerConfig {
        let mut config = file(id, |of| self.places[&of].0);
        config.node = self.nodes;
        config
    }

    /// The machine of `id` loses its power and starts anew with its disk.
    fn starts_anew(&mut self, id: u64) {
        let (at, config) = (self.places[&id].1, self.file(id));
        self.cluster.sim.crash(at);
        self.cluster.sim.restart(at);
        starts(&self.cluster.sim, at, config, self.rules);
    }

    /// The machine of `id` is lost for good, `wait` later a blank one starts for it, and a person orders
    /// `replace`. Gives where the trace stood then.
    fn is_replaced(&mut self, id: u64, wait: Duration) -> usize {
        self.cluster.sim.crash(self.places[&id].1);
        self.cluster.sim.run_for(wait);
        self.is_ordered(id)
    }

    /// The store of `id` counts as lost. A blank machine starts for it, and a person orders `replace`. Gives where the
    /// trace stood then.
    fn is_ordered(&mut self, id: u64) -> usize {
        self.is_ordered_at(id, 10 + id)
    }

    /// [`Course::is_ordered`] on a machine at the address `place`.
    fn is_ordered_at(&mut self, id: u64, place: u64) -> usize {
        let records = self.cluster.sim.trace();
        let store = records.iter().rev().find_map(|record| match record.event {
            TraceEvent::NodeWritten { node, store, .. } if node == id => Some(store),
            _ => None,
        });
        self.lost.extend(store);
        let new = self.cluster.sim.add_node();
        self.places.insert(id, (place, new));
        let (env, config) = (self.cluster.sim.env(new), self.file(id));
        let mark = self.cluster.sim.trace_len();
        env.clone()
            .spawn("node", founder(env, config, FOUNDING, self.rules));
        let operator = self.cluster.operator();
        let (from, to) = (client_addr(place), server_addr(place));
        self.types = Arc::new(AtomicBool::new(true));
        let person = person(operator.clone(), from, to, id, self.types.clone());
        operator.spawn("person", person);
        mark
    }

    /// The machine of `id` loses its power and comes back `wait` later. Gives what its start finds on the disk.
    fn finds(&mut self, id: u64, wait: Duration) -> Option<Found> {
        let (at, config, rules) = (self.places[&id].1, self.file(id), self.rules);
        let sim = &mut self.cluster.sim;
        sim.crash(at);
        sim.set_disk_delay(at, Duration::ZERO, Duration::ZERO);
        sim.run_for(wait);
        sim.restart(at);
        let (env, found) = (sim.env(at), Arc::new(Mutex::new(None)));
        let finds = found.clone();
        env.clone().spawn("look", async move {
            let there = disk(env, &config, rules).look().await;
            *finds.lock().expect("nobody panics") = Some(there);
        });
        sim.run_for(STEP);
        found.lock().expect("nobody panics").take()
    }
}

/// Where a machine loses its power in [`crashes`], by the steps of [`mod@ananke_shard::identity::replacing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// S2: the new node writes that it asks for the place.
    Orders,
    /// S4: this one of the two others writes the new store into its list.
    Takes(u64),
    /// S5: the engine of the new node gets the mark of a loss.
    Marks,
    /// S6: the new node writes that it has its place.
    Joins,
}

impl Place {
    fn of(seed: u64, first: u64) -> Self {
        match seed % 5 {
            0 => Self::Orders,
            1 => Self::Takes(1 + first % 3),
            2 => Self::Takes(1 + (first + 1) % 3),
            3 => Self::Marks,
            _ => Self::Joins,
        }
    }

    /// The node that loses its power, where `first` is the one that is replaced.
    fn at(self, first: u64) -> u64 {
        match self {
            Self::Takes(id) => id,
            _ => first,
        }
    }

    /// Whether a record is the end of this write, where node `first` had the store `lost`. S5 has no record of its
    /// own, and its end is that of S6.
    fn ends(self, first: u64, lost: u64) -> impl Fn(&TraceRecord) -> bool {
        move |record| {
            let TraceEvent::NodeWritten {
                node,
                state,
                known,
                stores,
                ..
            } = &record.event
            else {
                return false;
            };
            let has = || {
                known
                    .iter()
                    .zip(stores)
                    .any(|(id, store)| *id == first && *store != lost)
            };
            match self {
                Self::Orders => (*node, *state) == (first, "replace"),
                Self::Takes(id) => *node == id && has(),
                Self::Marks | Self::Joins => (*node, *state) == (first, "member"),
            }
        }
    }

    /// How long before that record the power goes, by the seed. `NODE` is written in eight operations of the disk, the
    /// last two are its new name and the sync of that, and S5 lies before all eight ([`SLOW`]).
    fn before(self, seed: u64) -> Duration {
        let drawn = Duration::from_micros(seed * 7919 % 9_000);
        match self {
            Self::Marks => Duration::from_millis(25) + drawn * 4,
            _ => drawn,
        }
    }

    /// Whether the write is in what the next start finds.
    fn is_in(self, found: &Found, first: u64, lost: u64) -> bool {
        let Found::There { node, engine } = found else {
            return false;
        };
        let NodeSays::Read(FileSays::Whole(file)) = node else {
            return false;
        };
        match self {
            Self::Orders => true,
            Self::Takes(_) => file
                .peers
                .get(&first)
                .is_some_and(|peer| peer.store != lost),
            Self::Marks => engine.first.as_ref().is_some_and(|it| it.marker.is_some()),
            Self::Joins => file.standing == Standing::Member,
        }
    }

    fn step(self) -> &'static str {
        match self {
            Self::Orders => "the power goes at S2",
            Self::Takes(_) => "the power goes at S4",
            Self::Marks => "the power goes at S5",
            Self::Joins => "the power goes at S6",
        }
    }

    fn says(self, there: bool) -> &'static str {
        match (self, there) {
            (Self::Orders, true) => "the power goes at S2, and the write is there",
            (Self::Orders, false) => "the power goes at S2, and the write is not there",
            (Self::Takes(_), true) => "the power goes at S4, and the write is there",
            (Self::Takes(_), false) => "the power goes at S4, and the write is not there",
            (Self::Marks, true) => "the power goes at S5, and the mark is there",
            (Self::Marks, false) => "the power goes at S5, and the mark is not there",
            (Self::Joins, true) => "the power goes at S6, and the write is there",
            (Self::Joins, false) => "the power goes at S6, and the write is not there",
        }
    }
}

/// How long an operation of the disk takes at the node that is to lose its power, so that this can come between two.
const SLOW: (Duration, Duration) = (Duration::from_millis(2), Duration::from_millis(6));

/// What is wrong in `records`, at any time: with a new store that has its place, with the votes of new stores, or
/// with an order beside one of them. The nodes are `replaced` in this order.
fn against(records: &[TraceRecord], lost: &[u64], replaced: &[u64]) -> Option<String> {
    let mut lists: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let (mut told, mut settled) = (BTreeSet::new(), BTreeSet::new());
    for record in records {
        match &record.event {
            TraceEvent::NodeWritten {
                node,
                store,
                stores,
                state,
                ..
            } => {
                lists.insert(*node, stores.clone());
                let new = replaced.contains(node) && *state == "member" && !lost.contains(store);
                let lacks =
                    |(id, stores): &(&u64, &Vec<u64>)| *id != node && !stores.contains(store);
                if let Some((id, _)) = lists.iter().find(lacks).filter(|_| new) {
                    return Some(format!(
                        "the new store of node {node} has its place, and node {id} does not have it on its disk"
                    ));
                }
                let mut before = replaced.iter().take_while(|id| *id != node);
                if let Some(one) = before.find(|id| !settled.contains(*id))
                    && *state == "replace"
                {
                    return Some(format!(
                        "node {node} writes its order beside node {one}, which is not settled"
                    ));
                }
            }
            // Behind a start nobody knows it until the node says it again.
            TraceEvent::NodeIs { node, .. } => {
                settled.remove(node);
            }
            TraceEvent::NodeUnsettled { node, ranges, .. } => {
                if *ranges == Some(0) {
                    settled.insert(*node);
                } else {
                    settled.remove(node);
                }
            }
            TraceEvent::RaftVotesAgain { server, range, .. } => {
                told.insert((*server, *range));
            }
            TraceEvent::MessageSent { from, payload, .. } => {
                let mut new = replaced.iter().copied();
                let Some(node) = new.find(|id| *from == server_addr(10 + id)) else {
                    continue;
                };
                for (range, message) in raft::messages_of(payload) {
                    let yes = matches!(message, Message::RequestVoteResponse { granted: true, .. });
                    if yes && range < FIRST_RANGE + RANGES && !told.contains(&(node, range)) {
                        return Some(format!(
                            "the new store of node {node} votes in range {range} before it is told so"
                        ));
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// Which node has one of the `lost` stores on its list in the end. Before the last new store has its place that is as
/// it has to be.
fn lists_a_lost_one(records: &[TraceRecord], lost: &[u64]) -> Option<String> {
    let lists = records.iter().filter_map(|record| match &record.event {
        TraceEvent::NodeWritten {
            node,
            store,
            stores,
            ..
        } if !lost.contains(store) => Some((*node, stores)),
        _ => None,
    });
    let last: BTreeMap<u64, &Vec<u64>> = lists.collect();
    let mut old = last
        .iter()
        .filter(|(_, stores)| stores.iter().any(|store| lost.contains(store)));
    let node = old.next().map(|(node, _)| *node)?;
    Some(format!("node {node} has a lost store on its list"))
}

/// Which two machines have led one range in one term. Two of them can have one number, and
/// [`election_safety`] goes by the numbers.
fn two_lead(records: &[TraceRecord]) -> Option<String> {
    let mut leads: BTreeMap<(u64, u64), Option<NodeId>> = BTreeMap::new();
    records.iter().find_map(|record| {
        let TraceEvent::RaftLeader {
            server,
            range,
            term,
            ..
        } = record.event
        else {
            return None;
        };
        let leads = *leads.entry((range, term)).or_insert(record.node);
        (leads != record.node).then(|| {
            format!(
                "two machines led range {range} in term {term}, and the later one is node {server}"
            )
        })
    })
}

/// The course of the module's head.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn course(seed: u64, rules: Variant) -> Result<Steps, String> {
    runs(seed, rules, NodeVariants::correct(), false)
}

/// [`course`], with nodes that are wrong in these ways.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn course_of(seed: u64, nodes: NodeVariants) -> Result<Steps, String> {
    runs(seed, Variant::Correct, nodes, false)
}

/// [`course`], with a crash at one of the writes while the first of the two is replaced.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn crashes(seed: u64, rules: Variant) -> Result<Steps, String> {
    runs(seed, rules, NodeVariants::correct(), true)
}

/// The two nodes that `seed` replaces.
fn both(seed: u64) -> (u64, u64) {
    let first = 1 + seed % 3;
    (first, 1 + (first + seed / 3 % 2) % 3)
}

/// How long a lost machine is away before the new one starts.
fn away(seed: u64) -> Duration {
    Duration::from_millis(50 + seed % 11 * 200)
}

/// Has the client cut the first user range in two, where `seed` has it at this stage of the course.
fn cuts(seed: u64, wrote: &Mutex<Wrote>, at: u64) {
    wrote.lock().expect("no client panics").cut |= at == seed / 2 % 3;
}

/// A cluster with its client, in which these nodes are to be `replaced`.
fn founded(seed: u64, rules: Variant, replaced: Vec<u64>) -> (Course, Arc<Mutex<Wrote>>) {
    founded_of(seed, rules, NodeVariants::correct(), replaced)
}

/// [`founded`], with nodes that are wrong in these ways.
fn founded_of(
    seed: u64,
    rules: Variant,
    nodes: NodeVariants,
    replaced: Vec<u64>,
) -> (Course, Arc<Mutex<Wrote>>) {
    let cluster = cluster_of(seed, rules, nodes);
    let places = [1, 2, 3].map(|id| (id, (id, cluster.node(id).0)));
    let mut it = Course {
        cluster,
        rules,
        nodes,
        places: places.into(),
        lost: Vec::new(),
        replaced,
        old: None,
        two: None,
        types: Arc::default(),
    };
    let wrote = Arc::new(Mutex::new(Wrote::default()));
    let (env, writes) = (it.cluster.operator(), wrote.clone());
    env.clone().spawn("client", async move {
        let sock = env.net().bind(client_addr(1)).await.expect("a socket");
        let client = Client {
            sock: Named::client(env.clone(), sock),
            env,
            wrote: writes,
            seq: 0,
            places: BTreeMap::new(),
            ranges: Cache::new(),
        };
        client.runs().await;
    });
    it.cluster.sim.run_for(FOUNDED);
    cuts(seed, &wrote, 0);
    it.cluster.sim.run_for(FOUNDED);
    let all = {
        let wrote = wrote.lock().expect("no client panics");
        (ONCE..ONCE + KEYS).all(|key| wrote.done.contains_key(&key))
    };
    assert!(
        all,
        "seed {seed}: a key is not written before the first order"
    );
    (it, wrote)
}

/// A cluster with its client, and the first of the two nodes is being replaced. The machine that loses its power at
/// `place` has a slow disk. Gives where the trace stood as the new one started.
fn begins(
    seed: u64,
    rules: Variant,
    nodes: NodeVariants,
    place: Option<Place>,
) -> (Course, Arc<Mutex<Wrote>>, usize) {
    let both = both(seed);
    let mut replaced = vec![both.0, both.1];
    if place.is_none() && (seed / 4).is_multiple_of(2) {
        replaced.push(6 - both.0 - both.1);
    }
    let (mut it, wrote) = founded_of(seed, rules, nodes, replaced);
    let mark = it.is_replaced(both.0, away(seed));
    if let Some(place) = place {
        let slow = it.places[&place.at(both.0)].1;
        it.cluster.sim.set_disk_delay(slow, SLOW.0, SLOW.1);
    }
    it.cluster.sim.run_for(Duration::from_secs(4));
    cuts(seed, &wrote, 1);
    (it, wrote, mark)
}

fn runs(seed: u64, rules: Variant, nodes: NodeVariants, crashes: bool) -> Result<Steps, String> {
    let ((first, second), wait, last) = (both(seed), away(seed), 1 + seed / 12 % 3);
    let place = crashes.then(|| Place::of(seed, first));
    let (mut it, mut wrote, mut mark) = begins(seed, rules, nodes, place);
    let mut steps = Steps::new();
    if let Some(place) = place {
        let lost = it.lost[0];
        let ends = comes(&mut it.cluster.sim, mark, place.ends(first, lost));
        let Some(ends) = ends else {
            return it.fails(format!("{place:?} is never written"));
        };
        // The same seed goes the same way once more, up to shortly before that.
        (it, wrote, _) = begins(seed, rules, nodes, Some(place));
        let left = ends.duration_since(it.cluster.sim.now());
        it.cluster
            .sim
            .run_for(left.saturating_sub(place.before(seed)));
        let id = place.at(first);
        let found = it.finds(id, wait);
        let there = found.is_some_and(|found| place.is_in(&found, first, lost));
        *steps.entry(place.step()).or_default() += 1;
        *steps.entry(place.says(there)).or_default() += 1;
        let blank = place == Place::Orders && !there;
        let typed = blank || (seed / 5).is_multiple_of(2);
        it.types.store(typed, Ordering::Relaxed);
        *steps.entry("nobody types it again").or_default() += usize::from(!typed);
        mark = it.cluster.sim.trace_len();
        let (at, config) = (it.places[&id].1, it.file(id));
        if id == first {
            let env = it.cluster.sim.env(at);
            env.clone()
                .spawn("node", founder(env, config, FOUNDING, rules));
        } else {
            starts(&it.cluster.sim, at, config, rules);
        }
    }
    if comes(&mut it.cluster.sim, mark, has_its_place(first)).is_none() {
        return it.fails(format!("the new store of node {first} gets no place"));
    }
    *steps.entry("the first has its place").or_default() += 1;
    cuts(seed, &wrote, 2);
    let leads = raft::leader_of_range(&it.cluster.sim, FIRST_RANGE);
    if seed.is_multiple_of(2) && leads != first {
        it.starts_anew(leads);
        *steps.entry("a leader starts anew beside it").or_default() += 1;
    }
    let placed = it.cluster.sim.trace_len();
    if comes(&mut it.cluster.sim, placed, is_settled(first)).is_none() {
        return it.fails(format!("the new store of node {first} is not settled"));
    }
    *steps.entry("the first is settled").or_default() += 1;

    let anew = (seed / 2).is_multiple_of(2);
    if anew {
        if crashes {
            let of = |id: u64| it.places[&id].1;
            let (new, third) = (of(first), of(6 - first - second));
            it.cluster.sim.partition(&[new], &[third]);
        }
        it.starts_anew(first);
        *steps.entry("the first starts anew").or_default() += 1;
    }
    let mark = it.is_replaced(second, wait);
    if anew && crashes {
        // Longer than the ten seconds in which nobody may hear the lost store.
        it.cluster.sim.run_for(Duration::from_secs(15));
        let waits = !it.cluster.sim.trace_from(mark).iter().any(
            |record| matches!(record.event, TraceEvent::NodeWritten { node, .. } if node == second),
        );
        *steps
            .entry("the second order waits while the first store is cut off")
            .or_default() += usize::from(waits);
        it.cluster.sim.heal();
    }
    if comes(&mut it.cluster.sim, mark, has_its_place(second)).is_none() {
        return it.fails(format!("the new store of node {second} gets no place"));
    }
    *steps.entry("the second has its place").or_default() += 1;
    let waited = it.cluster.sim.trace_from(mark).iter().any(|record| {
        matches!(record.event, TraceEvent::NodeReplaceWaits { node, why: "unsettled", of, .. }
            if (node, of) == (second, first))
    });
    *steps
        .entry("the second order waits for the first store")
        .or_default() += usize::from(waited);
    let placed = it.cluster.sim.trace_len();
    if comes(&mut it.cluster.sim, placed, is_settled(second)).is_none() {
        return it.fails(format!("the new store of node {second} is not settled"));
    }
    *steps.entry("the second is settled").or_default() += 1;
    if let Some(third) = it.replaced.get(2).copied() {
        // Each of the two that take this one in has a store from after a loss.
        let mark = it.is_replaced(third, wait);
        if comes(&mut it.cluster.sim, mark, has_its_place(third)).is_none() {
            return it.fails(format!("the new store of node {third} gets no place"));
        }
        if comes(&mut it.cluster.sim, mark, is_settled(third)).is_none() {
            return it.fails(format!("the new store of node {third} is not settled"));
        }
        *steps
            .entry("two new stores take a third one in")
            .or_default() += 1;
    }
    ends(it, &wrote, last, steps)
}

/// Node `last` goes away for good, each range goes on, and then every check of a course is asked once more.
fn ends(
    mut it: Course,
    wrote: &Mutex<Wrote>,
    last: u64,
    mut steps: Steps,
) -> Result<Steps, String> {
    it.cluster.sim.crash(it.places[&last].1);
    let gone = it.cluster.sim.now();
    let new = || {
        let wrote = wrote.lock().expect("no client panics");
        let stands = (0..KEYS).find(|key| wrote.done.get(key).is_none_or(|(_, sent)| *sent < gone));
        let unread =
            (ONCE..ONCE + KEYS).find(|key| wrote.read.get(key).is_none_or(|sent| *sent < gone));
        let what = match (stands, unread) {
            (Some(number), _) => format!("nothing is written to k{number}"),
            (_, Some(number)) => format!("nobody can read k{}once", number - ONCE),
            _ => return None,
        };
        let (writes, reads, no) = (wrote.writes, wrote.reads, &wrote.refused);
        Some(format!(
            "{what} once node {last} is away, after {writes} writes and {reads} reads, the last no: {no}"
        ))
    };
    for _ in 0..60 {
        it.cluster.sim.run_for(Duration::from_millis(500));
        if new().is_none() {
            break;
        }
    }
    if let Some(stands) = new() {
        return it.fails(stands);
    }
    *steps
        .entry("each range goes on without a third")
        .or_default() += 1;

    let records = it.cluster.sim.trace();
    let wrong = it
        .wrong()
        .or_else(|| lists_a_lost_one(&records, &it.lost))
        .or_else(|| two_lead(&records));
    if let Some(what) = wrong {
        return it.fails(what);
    }
    if let Err(two) = election_safety(crate::traced(&records)) {
        return it.fails(two);
    }
    let wrote = wrote.lock().expect("no client panics");
    if let Some(lost) = wrote.lost.first() {
        return it.fails(lost.clone());
    }
    steps.insert("a range is cut in two", wrote.cuts);
    steps.insert("writes", wrote.writes);
    steps.insert("reads", wrote.reads);
    steps.insert("reads of what was written once", wrote.once);
    Ok(steps)
}

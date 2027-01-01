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
//! 3. Once that one is settled too, any one of the three goes away for good.
//!
//! What is asked: no write that was answered is lost, each term has one leader, each range goes on in the end, no
//! list has one of the two lost stores, no order writes while the other new store is not settled, and no new store
//! votes in a range of the founding before it is told that it may.
// D-323

use std::net::SocketAddr;
use std::pin::pin;

use ananke_env::sim::SimEnv;
use ananke_env::{Clock, Either, Network, Socket, race};
use ananke_raft::apply::user_key;
use ananke_raft::client::Request;
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::identity::{Named, Replaces, Told};
use ananke_shard::range::RangeId;

use super::*;
use crate::identity::{FOUNDING, founder};
use crate::raft::client_addr;
use crate::ranges::{RANGES, range_of_key};

/// The keys that the client writes. Each of the first ranges has two of them.
const KEYS: u64 = 2 * RANGES;

/// How long the client waits for an answer before it asks elsewhere.
const ANSWER: Duration = Duration::from_millis(200);

/// How often a person types the order again.
const TYPED: Duration = Duration::from_secs(3);

/// How often a run came to each of its steps.
pub type Steps = BTreeMap<&'static str, usize>;

/// Every address that one of the three has in a run.
const PLACES: [u64; 6] = [1, 2, 3, 11, 12, 13];

fn key(number: u64) -> Bytes {
    Bytes::from(format!("k{number}"))
}

/// What the client has written and read.
#[derive(Default)]
struct Wrote {
    /// Of each key the last number that was written and answered, and when that write was first sent.
    done: BTreeMap<u64, (u64, Instant)>,
    writes: usize,
    reads: usize,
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
            let first = (RangeId(range_of_key(&key(number))), FIRST_GENERATION);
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

    /// Writes a number under one key after the other and reads it back.
    async fn runs(mut self) {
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
            let (to, sent) = (number % KEYS, self.env.clock().now());
            let value = Bytes::from(number.to_string());
            let put = Command::Put {
                key: key(to),
                value: value.clone(),
            };
            if self.asks(to, put).await == Outcome::Done {
                let mut wrote = wrote.lock().expect("no client panics");
                wrote.done.insert(to, (number, sent));
                wrote.writes += 1;
            }
            let read = self.asks(to, Command::Get { key: key(to) }).await;
            let mut wrote = wrote.lock().expect("no client panics");
            wrote.reads += 1;
            let has: Option<u64> = match &read {
                Outcome::Value(Some(there)) => std::str::from_utf8(there)
                    .ok()
                    .and_then(|it| it.parse().ok()),
                _ => None,
            };
            let done = wrote.done.get(&to).map_or(0, |(done, _)| *done);
            if has.unwrap_or(0) < done {
                let lost = format!("k{to} had {done} by an answer, and a read gives {read:?}");
                wrote.lost.push(lost);
            }
        }
    }
}

/// A person who types `replace` for `node` at its machine, until that says that it is a member.
async fn person(env: SimEnv, from: SocketAddr, to: SocketAddr, node: u64) {
    let sock = env.net().bind(from).await.expect("a socket");
    let sock = Named::client(env.clone(), sock);
    let order = Replaces { node, gone: false }.encode();
    loop {
        let _ = sock.say(to, Kind::Order, 0, &order).await;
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

fn has_its_place(of: u64) -> impl Fn(&TraceRecord) -> bool {
    move |record| matches!(record.event, TraceEvent::NodeWritten { node, state: "member", .. } if node == of)
}

fn is_settled(of: u64) -> impl Fn(&TraceRecord) -> bool {
    move |record| matches!(record.event, TraceEvent::NodeUnsettled { node, ranges: Some(0), .. } if node == of)
}

/// The cluster, and where each of the three is by now.
struct Course {
    cluster: Cluster,
    rules: Variant,
    places: BTreeMap<u64, (u64, NodeId)>,
    /// The stores of the machines that are lost.
    lost: Vec<u64>,
    /// The two nodes that are replaced.
    both: (u64, u64),
}

impl Course {
    /// What is wrong by the trace, and where nothing is, `what`.
    fn fails(&self, what: String) -> Result<Steps, String> {
        let (records, (first, second)) = (self.cluster.sim.trace(), self.both);
        let what = against(&records, &self.lost, first, second).unwrap_or(what);
        Err(format!("seed {}: {what}", self.cluster.sim.seed()))
    }

    fn file(&self, id: u64) -> ServerConfig {
        file(id, |of| self.places[&of].0)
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
        let records = self.cluster.sim.trace();
        let store = records.iter().rev().find_map(|record| match record.event {
            TraceEvent::NodeWritten { node, store, .. } if node == id => Some(store),
            _ => None,
        });
        self.lost.extend(store);
        self.cluster.sim.crash(self.places[&id].1);
        self.cluster.sim.run_for(wait);
        let new = self.cluster.sim.add_node();
        self.places.insert(id, (10 + id, new));
        let (env, config) = (self.cluster.sim.env(new), self.file(id));
        let mark = self.cluster.sim.trace_len();
        env.clone()
            .spawn("node", founder(env, config, FOUNDING, self.rules));
        let operator = self.cluster.operator();
        let from = client_addr(10 + id);
        operator
            .clone()
            .spawn("person", person(operator, from, server_addr(10 + id), id));
        mark
    }
}

/// What is wrong in `records` with the lists, with the votes of new stores, or with the order for `second`.
fn against(records: &[TraceRecord], lost: &[u64], first: u64, second: u64) -> Option<String> {
    let mut lists: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let (mut told, mut settled) = (BTreeSet::new(), false);
    for record in records {
        match &record.event {
            TraceEvent::NodeWritten {
                node,
                stores,
                state,
                ..
            } => {
                lists.insert(*node, stores.clone());
                if (*node, *state) == (second, "replace") && !settled {
                    return Some(format!(
                        "node {second} writes its order beside node {first}, which is not settled"
                    ));
                }
            }
            // Behind a start nobody knows it until the node says it again.
            TraceEvent::NodeIs { node, .. } if *node == first => settled = false,
            TraceEvent::NodeUnsettled { node, ranges, .. } if *node == first => {
                settled = *ranges == Some(0);
            }
            TraceEvent::RaftVotesAgain { server, range, .. } => {
                told.insert((*server, *range));
            }
            TraceEvent::MessageSent { from, payload, .. } => {
                let Some(node) = [first, second]
                    .into_iter()
                    .find(|id| *from == server_addr(10 + id))
                else {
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
    let old = lists
        .iter()
        .find(|(_, stores)| stores.iter().any(|store| lost.contains(store)));
    old.map(|(node, _)| format!("node {node} has a lost store on its list"))
}

/// The course of the module's head.
///
/// # Errors
///
/// What is wrong, or which step did not come.
pub fn course(seed: u64, rules: Variant) -> Result<Steps, String> {
    let (first, stage, last) = (1 + seed % 3, seed / 2 % 3, 1 + seed / 12 % 3);
    let second = 1 + (first + seed / 3 % 2) % 3;
    let wait = Duration::from_millis(50 + seed % 11 * 200);
    let cluster = cluster(seed, rules);
    let places = [1, 2, 3].map(|id| (id, (id, cluster.node(id).0)));
    let mut it = Course {
        cluster,
        rules,
        places: places.into(),
        lost: Vec::new(),
        both: (first, second),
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
    let cuts = |at: u64| wrote.lock().expect("no client panics").cut |= at == stage;
    let mut steps = Steps::new();
    it.cluster.sim.run_for(FOUNDED);
    cuts(0);
    it.cluster.sim.run_for(FOUNDED);

    let mark = it.is_replaced(first, wait);
    it.cluster.sim.run_for(Duration::from_secs(4));
    cuts(1);
    if comes(&mut it.cluster.sim, mark, has_its_place(first)).is_none() {
        return it.fails(format!("the new store of node {first} gets no place"));
    }
    *steps.entry("the first has its place").or_default() += 1;
    cuts(2);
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

    if (seed / 2).is_multiple_of(2) {
        it.starts_anew(first);
        *steps.entry("the first starts anew").or_default() += 1;
    }
    let mark = it.is_replaced(second, wait);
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

    it.cluster.sim.crash(it.places[&last].1);
    let gone = it.cluster.sim.now();
    let new = || {
        let wrote = wrote.lock().expect("no client panics");
        let stands = (0..KEYS).find(|key| wrote.done.get(key).is_none_or(|(_, sent)| *sent < gone));
        stands.map(|key| {
            let (writes, reads, no) = (wrote.writes, wrote.reads, &wrote.refused);
            format!(
                "nothing is written to k{key} once node {last} is away, after {writes} writes and {reads} reads, the last no: {no}"
            )
        })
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
    if let Some(what) = against(&records, &it.lost, first, second) {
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
    Ok(steps)
}

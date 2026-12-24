//! Never committed: the real cores and the real `Ticker` in continuous time. Every server has a
//! clock of its own that starts with its process and drifts, a loop that can be late at any
//! point, and a disk that takes time.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::ticker::Ticker;
use ananke_raft::types::{Configuration, Entry, Index, ServerId, Term};
use bytes::Bytes;

const US: u64 = 1_000;
const MS: u64 = 1_000 * US;
const TICK: u64 = 10 * MS;

struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

#[derive(Clone, Copy)]
struct Shape {
    node: bool,
    variants: Variants,
    margin: u64,
    slow: bool,
    waits: Waits,
}

/// Which appends wait.
#[derive(Clone, Copy, PartialEq)]
enum Waits {
    Every,
    Heartbeats,
    OfNoEarlierTerm,
}

#[derive(Clone, Default)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
}

struct Server {
    core: Raft,
    ticker: Ticker,
    rate: i64,
    began: u64,
    process: u64,
    up: bool,
    inbox: VecDeque<(u64, Message)>,
    /// Out of the inbox, and the clock is not read yet.
    hand: Option<Vec<(u64, Message)>>,
    taken: Option<Vec<(u64, Message)>>,
    /// The process does not run before.
    runs: u64,
    persisting: Option<u64>,
    write: Option<Persist>,
    deferred: Vec<Output>,
    held: VecDeque<Input>,
}

impl Server {
    fn clock(&self, at: u64) -> u64 {
        let ran = i128::from(at - self.began);
        u64::try_from(ran + ran * i128::from(self.rate) / 1_000_000).unwrap() + 1
    }
    fn when(&self, local: u64) -> u64 {
        let need = i128::from(local.saturating_sub(1));
        let guess = need * 1_000_000 / i128::from(1_000_000 + self.rate);
        let mut at = self.began + u64::try_from(guess).unwrap();
        while self.clock(at) < local {
            at += 1;
        }
        while at > self.began && self.clock(at - 1) >= local {
            at -= 1;
        }
        at
    }
    fn next_turn(&self, node: bool, now: u64) -> u64 {
        let at = if !node && self.persisting.is_some() {
            self.persisting.unwrap()
        } else if self.hand.is_some()
            || self.taken.is_some()
            || self.ticker.goes_first()
            || !self.inbox.is_empty()
        {
            now
        } else {
            let due = self.when(self.ticker.due().as_nanos());
            self.persisting.map_or(due, |at| at.min(due))
        };
        at.max(self.runs).max(now)
    }
}

#[derive(Clone, Copy)]
struct Promise {
    term: Term,
    sent: u64,
}

#[derive(Default, Clone, Debug)]
struct Tally {
    promises: u64,
    probes: u64,
    waited: u64,
    first: u64,
    most_first: u64,
    offices: u64,
    elections: u64,
    restarts: u64,
    transfers: u64,
    earlier: u64,
    by_lease: u64,
    by_round: u64,
    commits: u64,
    settled: u64,
    near: [u64; 5],
    least: Option<i128>,
}

impl Tally {
    fn add(&mut self, other: &Tally) {
        self.promises += other.promises;
        self.probes += other.probes;
        self.waited += other.waited;
        self.first += other.first;
        self.most_first = self.most_first.max(other.most_first);
        self.offices += other.offices;
        self.elections += other.elections;
        self.restarts += other.restarts;
        self.transfers += other.transfers;
        self.earlier += other.earlier;
        self.by_lease += other.by_lease;
        self.by_round += other.by_round;
        self.commits += other.commits;
        self.settled += other.settled;
        for (mine, theirs) in self.near.iter_mut().zip(other.near) {
            *mine += theirs;
        }
        self.least = match (self.least, other.least) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
}

struct World {
    shape: Shape,
    config: RaftConfig,
    voters: Vec<u64>,
    servers: BTreeMap<u64, Server>,
    stores: BTreeMap<u64, Store>,
    wire: BTreeMap<(u64, u64), (u64, u64, Message)>,
    seq: u64,
    cut: BTreeSet<(u64, u64)>,
    now: u64,
    dice: Dice,
    committed: Index,
    promises: BTreeMap<(u64, u64), Promise>,
    handed: BTreeSet<(u64, Term)>,
    led: BTreeMap<(u64, Term), u64>,
    elected: Term,
    starts: u64,
    asked: Vec<Index>,
    tally: Tally,
    broken: Option<String>,
    stale: Option<String>,
    odd: Option<String>,
    stuck: Option<String>,
    quiet: bool,
}

fn waits(which: Waits, term: Term, message: &Message) -> bool {
    match message {
        Message::AppendEntries { entries, .. } => match which {
            Waits::Every => true,
            Waits::Heartbeats => entries.is_empty(),
            Waits::OfNoEarlierTerm => message.term() >= term,
        },
        _ => false,
    }
}

impl World {
    fn new(seed: u64, shape: Shape) -> Self {
        let mut dice = Dice(seed);
        let count = [3, 3, 3, 5, 2][dice.below(5) as usize];
        // Half of them need not wait for the guard: no clock here is worse than its bound.
        let mut variants = shape.variants;
        if dice.one_in(2) {
            variants = variants.with(Variant::LeaseTrustsTheClock);
        }
        let config = RaftConfig {
            lease_margin_nanos: shape.margin,
            variants,
            ..RaftConfig::default()
        };
        let mut world = Self {
            shape,
            config,
            voters: (1..=count).collect(),
            servers: BTreeMap::new(),
            stores: BTreeMap::new(),
            wire: BTreeMap::new(),
            seq: 0,
            cut: BTreeSet::new(),
            now: 100_000 * MS,
            dice,
            committed: 0,
            promises: BTreeMap::new(),
            handed: BTreeSet::new(),
            led: BTreeMap::new(),
            elected: 0,
            starts: 0,
            asked: Vec::new(),
            tally: Tally::default(),
            broken: None,
            stale: None,
            odd: None,
            stuck: None,
            quiet: false,
        };
        for id in world.voters.clone() {
            let rate = [-500, 500, 0][world.dice.below(3) as usize];
            let up = world.dice.below(60_000) * MS;
            world.start(id, rate, up);
        }
        world
    }

    fn start(&mut self, id: u64, rate: i64, up: u64) {
        let store = self.stores.entry(id).or_default().clone();
        self.starts += 1;
        let voters: Vec<ServerId> = self.voters.iter().copied().map(ServerId).collect();
        let seed = self.dice.next();
        let core = Raft::restore(
            ServerId(id),
            Configuration::of(&voters),
            self.config.clone(),
            seed,
            store.term,
            store.vote,
            store.log,
        );
        let mut server = Server {
            core,
            ticker: Ticker::new(Instant::ZERO, Duration::ZERO, self.config.variants),
            rate,
            began: self.now - up,
            process: self.starts,
            up: true,
            inbox: VecDeque::new(),
            hand: None,
            taken: None,
            runs: 0,
            persisting: None,
            write: None,
            deferred: Vec::new(),
            held: VecDeque::new(),
        };
        let now = Instant::from_nanos(server.clock(self.now));
        server.ticker = Ticker::new(now, Duration::from_nanos(TICK), self.config.variants);
        self.servers.insert(id, server);
    }

    fn stop(&mut self, id: u64) {
        let lands = self.dice.one_in(2);
        let server = self.servers.get_mut(&id).unwrap();
        server.up = false;
        server.inbox.clear();
        let write = server.write.take();
        if let (true, Some(write)) = (lands, write) {
            self.write(id, write);
        }
        self.tally.restarts += 1;
    }

    fn write(&mut self, id: u64, persist: Persist) {
        let store = self.stores.get_mut(&id).unwrap();
        (store.term, store.vote) = (persist.term, persist.vote);
        if let Some(from) = persist.truncate_from {
            store.log.retain(|entry| entry.index < from);
        }
        store.log.extend(persist.append);
    }

    fn disk(&mut self) -> u64 {
        if self.quiet {
            return self.dice.below(200 * US);
        }
        match self.dice.below(20) {
            0 => 50 * MS + self.dice.below(60 * MS),
            1..=5 => self.dice.below(3 * MS),
            _ => self.dice.below(200 * US),
        }
    }

    fn step(&mut self, id: u64, input: Input) {
        let mut inputs = VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            let server = self.servers.get_mut(&id).unwrap();
            if server.persisting.is_some() {
                server.held.push_back(input);
                continue;
            }
            let mut waits = false;
            for output in server.core.step(input) {
                if let Output::Persist(persist) = output {
                    let at = self.now + self.disk();
                    let server = self.servers.get_mut(&id).unwrap();
                    server.write = Some(persist);
                    server.persisting = Some(at);
                    waits = true;
                } else if waits {
                    self.servers.get_mut(&id).unwrap().deferred.push(output);
                } else {
                    self.execute(id, output, &mut inputs);
                }
            }
            self.look();
            self.probe(id);
        }
    }

    fn execute(&mut self, id: u64, output: Output, inputs: &mut VecDeque<Input>) {
        let clock = self.servers[&id].clock(self.now);
        match output {
            Output::Persist(_) => unreachable!("handled where it is asked for"),
            Output::Send { to, mut message } => {
                let earlier = message.answers_an_earlier_term();
                match &mut message {
                    Message::AppendEntries { sent, .. } => *sent = clock,
                    Message::AppendEntriesResponse {
                        term,
                        echo,
                        local,
                        incarnation,
                        ..
                    } => {
                        (*local, *incarnation) = (clock, 1);
                        if *echo != 0 && !earlier {
                            self.tally.promises += 1;
                            let new = Promise {
                                term: *term,
                                sent: *echo,
                            };
                            let old = self.promises.entry((id, to.0)).or_insert(new);
                            if old.term < new.term || old.sent < new.sent {
                                *old = new;
                            }
                        }
                    }
                    Message::TimeoutNow { term } => {
                        self.handed.insert((id, *term));
                    }
                    _ => {}
                }
                self.post(id, to.0, message);
            }
            Output::Apply { through } => {
                self.committed = self.committed.max(through);
                inputs.push_back(Input::Applied(through));
            }
            Output::ReadReady {
                id: read,
                index,
                lease,
            } => {
                if lease {
                    self.tally.by_lease += 1;
                } else {
                    self.tally.by_round += 1;
                }
                let asked = self.asked[read as usize];
                if index < asked {
                    self.stale.get_or_insert(format!(
                        "server {id} serves read {read} at {index} (lease {lease}), and {asked} was committed"
                    ));
                }
            }
            Output::Trace(TraceEvent::RaftLeader { server, term, .. }) => {
                self.tally.elections += 1;
                self.elected = self.elected.max(term);
                let process = self.servers[&id].process;
                let first = *self.led.entry((server, term)).or_insert(process);
                if first != process {
                    self.odd
                        .get_or_insert(format!("server {server} leads {term} twice"));
                }
            }
            Output::Trace(TraceEvent::RaftQuorumLost { .. }) => self.tally.offices += 1,
            Output::Snapshot(action) => {
                self.odd
                    .get_or_insert(format!("server {id} wants a snapshot: {action:?}"));
            }
            _ => {}
        }
    }

    fn post(&mut self, from: u64, to: u64, message: Message) {
        if self.cut.contains(&(from, to)) {
            return;
        }
        let delay = match self.dice.below(60) {
            _ if self.quiet => self.dice.below(MS),
            0 => self.dice.below(3_000 * MS),
            1..=12 => self.dice.below(3 * MS),
            13..=30 => self.dice.below(200 * US),
            _ => 0,
        };
        self.seq += 1;
        self.wire
            .insert((self.now + delay, self.seq), (from, to, message));
    }

    /// No lease holds against a commit that its leader lacks.
    fn look(&mut self) {
        let (now, committed) = (self.now, self.committed);
        let stale = self.servers.iter().find(|(_, server)| {
            server.up
                && server.core.commit() < committed
                && server.core.lease_holds(server.clock(now))
        });
        if let Some((id, server)) = stale {
            let (term, commit) = (server.core.term(), server.core.commit());
            self.stale.get_or_insert(format!(
                "the lease of server {id} in term {term} holds at {commit}, and {committed} is committed"
            ));
        }
    }

    /// Whether `id` would vote for another server now, although a lease can count on it.
    fn probe(&mut self, id: u64) {
        let server = &self.servers[&id];
        if server.persisting.is_some() || server.core.role() == Role::Leader {
            return;
        }
        let counted: Vec<(u64, Promise)> = self
            .promises
            .iter()
            .filter(|((of, leader), promise)| {
                let to = &self.servers[leader];
                *of == id
                    && to.up
                    && to.core.role() == Role::Leader
                    && to.core.term() == promise.term
                    && !self.handed.contains(&(*leader, promise.term))
                    && self.elected <= promise.term
            })
            .map(|((_, leader), promise)| (*leader, *promise))
            .collect();
        if counted.is_empty() {
            return;
        }
        let mut core = server.core.clone();
        let other = *self.voters.iter().find(|&&other| other != id).unwrap();
        let message = Message::RequestVote {
            term: core.term() + 1,
            last_index: 1 << 40,
            last_term: 1 << 40,
            transfer: false,
        };
        let outputs = core.step(Input::Message {
            from: ServerId(other),
            message,
            now: server.clock(self.now),
        });
        let votes = outputs.iter().any(|output| {
            matches!(
                output,
                Output::Send {
                    message: Message::RequestVoteResponse { granted: true, .. },
                    ..
                }
            )
        });
        if !votes {
            return;
        }
        for (leader, promise) in counted {
            let reads = i128::from(self.servers[&leader].clock(self.now));
            let ends = i128::from(promise.sent + self.config.lease_span_nanos());
            let left = reads - ends;
            self.tally.probes += 1;
            for (at, near) in [20 * US, 50 * US, 200 * US, MS, 5 * MS].iter().enumerate() {
                self.tally.near[at] += u64::from(left < i128::from(*near));
            }
            self.tally.least = Some(self.tally.least.map_or(left, |least| least.min(left)));
            if left < 0 {
                self.broken.get_or_insert(format!(
                    "server {id} would vote {} us before the lease of server {leader} ends",
                    -left / 1000
                ));
            }
        }
    }

    fn resolve(&mut self, id: u64) {
        let server = self.servers.get_mut(&id).unwrap();
        server.persisting = None;
        let write = server.write.take();
        let deferred = std::mem::take(&mut server.deferred);
        if let Some(write) = write {
            self.write(id, write);
        }
        let mut inputs = VecDeque::new();
        for output in deferred {
            self.execute(id, output, &mut inputs);
        }
        for input in inputs {
            self.step(id, input);
        }
        while self.servers[&id].persisting.is_none() {
            let Some(input) = self.servers.get_mut(&id).unwrap().held.pop_front() else {
                break;
            };
            self.step(id, input);
        }
    }

    /// What the turn cost, and now and then the process stands still after it.
    fn spend(&mut self, id: u64, tick: bool) {
        if self.quiet {
            return;
        }
        let mut cost = if self.shape.slow && (tick || self.dice.one_in(3)) {
            self.dice.below(14 * MS)
        } else if self.dice.one_in(4) {
            self.dice.below(100 * US)
        } else {
            0
        };
        if self.dice.one_in(300) {
            cost += self.dice.below(130 * MS);
        }
        let server = self.servers.get_mut(&id).unwrap();
        server.runs = server.runs.max(self.now + cost);
    }

    fn turn(&mut self, id: u64) {
        let (now, node) = (self.now, self.shape.node);
        let server = self.servers.get_mut(&id).unwrap();
        if !node && server.persisting.is_some() {
            self.resolve(id);
            self.spend(id, false);
            return;
        }
        if let Some(hand) = server.hand.take() {
            let (which, term) = (self.shape.waits, server.core.term());
            if hand.iter().any(|(_, message)| waits(which, term, message)) {
                server
                    .ticker
                    .took_append(Instant::from_nanos(server.clock(now)));
                self.tally.waited += u64::from(server.ticker.goes_first());
            }
            server.taken = Some(hand);
            if self.dice.one_in(100) {
                self.spend(id, false);
            }
            return;
        }
        if server.ticker.goes_first() {
            server.ticker.step();
            self.tally.first += 1;
            self.step(id, Input::Tick);
            self.spend(id, true);
            return;
        }
        if let Some(taken) = server.taken.take() {
            for (from, message) in taken {
                let clock = self.servers[&id].clock(now);
                let of = message.term();
                let core = &self.servers[&id].core;
                self.tally.earlier += u64::from(
                    core.role() == Role::Leader
                        && core.term() == of
                        && message.answers_an_earlier_term(),
                );
                self.step(
                    id,
                    Input::Message {
                        from: ServerId(from),
                        message,
                        now: clock,
                    },
                );
            }
            self.spend(id, false);
            return;
        }
        let mut ready = Vec::new();
        if server.clock(now) >= server.ticker.due().as_nanos() {
            ready.push(0);
        }
        if !server.inbox.is_empty() {
            ready.push(1);
        }
        if server.persisting.is_some_and(|at| at <= now) {
            ready.push(2);
        }
        let Some(&which) = ready.get(self.dice.below(ready.len() as u64) as usize) else {
            return;
        };
        let server = self.servers.get_mut(&id).unwrap();
        match which {
            0 => {
                server.ticker.step();
                self.step(id, Input::Tick);
                self.spend(id, true);
            }
            1 => {
                let many = if node { server.inbox.len() } else { 1 };
                server.hand = Some(server.inbox.drain(..many).collect());
                if self.dice.one_in(100) {
                    self.spend(id, false);
                }
            }
            _ => {
                self.resolve(id);
                self.spend(id, false);
            }
        }
    }

    fn run_until(&mut self, end: u64) {
        loop {
            let arrival = self.wire.keys().next().map(|(at, _)| (*at).max(self.now));
            let node = self.shape.node;
            let turn = self
                .servers
                .iter()
                .filter(|(_, server)| server.up)
                .map(|(&id, server)| (server.next_turn(node, self.now), id))
                .min();
            let next = arrival
                .unwrap_or(u64::MAX)
                .min(turn.map_or(u64::MAX, |(at, _)| at));
            if next > end {
                self.now = end;
                return;
            }
            self.now = next;
            let both = arrival == Some(next) && turn.is_some_and(|(at, _)| at == next);
            if arrival == Some(next) && (!both || self.dice.one_in(2)) {
                let (_, (from, to, message)) = self.wire.pop_first().unwrap();
                let lost = self.cut.contains(&(from, to)) && self.dice.one_in(2);
                let server = self.servers.get_mut(&to).unwrap();
                if server.up && !lost {
                    server.inbox.push_back((from, message));
                }
            } else {
                // Which of the servers whose turn it is goes first is nobody's choice.
                let ids: Vec<u64> = self
                    .servers
                    .iter()
                    .filter(|(_, server)| server.up && server.next_turn(node, next) == next)
                    .map(|(&id, _)| id)
                    .collect();
                let id = ids[self.dice.below(ids.len() as u64) as usize];
                self.turn(id);
            }
        }
    }

    fn run_for(&mut self, long: u64) {
        self.run_until(self.now + long);
    }

    fn leaders(&self) -> Vec<u64> {
        self.servers
            .iter()
            .filter(|(_, server)| server.up && server.core.role() == Role::Leader)
            .map(|(&id, _)| id)
            .collect()
    }

    /// The process of `id` stands still from now on.
    fn stand_still(&mut self, id: u64, long: u64) {
        let until = self.now + long;
        let server = self.servers.get_mut(&id).unwrap();
        server.runs = server.runs.max(until);
    }

    fn cut_off(&mut self, id: u64) {
        for other in self.voters.clone() {
            self.cut.insert((id, other));
            self.cut.insert((other, id));
        }
    }

    fn free(&self, id: u64) -> bool {
        self.servers[&id].up && self.servers[&id].persisting.is_none()
    }

    fn act(&mut self) {
        let any = self.voters[self.dice.below(self.voters.len() as u64) as usize];
        let leaders = self.leaders();
        let leader = leaders
            .get(self.dice.below(leaders.len() as u64) as usize)
            .copied();
        match (self.dice.below(26), leader) {
            (0..=2, _) => {
                let long = self.dice.below(200 * MS);
                self.stand_still(any, long);
            }
            (3..=9, Some(leader)) if any != leader => {
                // A follower is late while the leader's heartbeats wait for it, and once it has
                // answered them it hears no more.
                let long = 15 * MS + self.dice.below(120 * MS);
                self.stand_still(any, long);
                let more = self.dice.below(25 * MS);
                self.run_for(long + more);
                self.cut.insert((leader, any));
                if self.dice.one_in(2) {
                    self.cut_off(leader);
                }
                let long = 80 * MS + self.dice.below(60 * MS);
                self.run_for(long);
                self.read();
                let long = self.dice.below(100 * MS);
                self.run_for(long);
                self.cut.clear();
            }
            (10, Some(leader)) => self.cut_off(leader),
            (11, _) => {
                let other = self.voters[self.dice.below(self.voters.len() as u64) as usize];
                self.cut.insert((any, other));
                self.cut.insert((other, any));
            }
            (12..=14, _) => self.cut.clear(),
            (15, _) | (16, _) => {
                let id = if self.dice.one_in(2) {
                    leader.unwrap_or(any)
                } else {
                    any
                };
                self.stop(id);
                let away = self.dice.below(40 * MS);
                self.run_for(away);
                let rate = self.servers[&id].rate;
                self.start(id, rate, 0);
            }
            (17, Some(leader)) if self.free(leader) => {
                self.tally.transfers += 1;
                self.step(leader, Input::Transfer(ServerId(any)));
            }
            (18..=20, _) => {
                for leader in leaders {
                    if self.free(leader) {
                        self.step(leader, Input::Propose(Bytes::from_static(b"w")));
                    }
                }
            }
            _ => self.read(),
        }
    }

    /// Nothing goes wrong any more: the group elects a leader, commits, and keeps the leader.
    fn settle(&mut self) {
        self.quiet = true;
        self.cut.clear();
        for id in self.voters.clone() {
            self.servers.get_mut(&id).unwrap().runs = 0;
        }
        // The last message of before is on its way for three seconds.
        self.run_for(4_200 * MS);
        self.tally.settled += 1;
        let (leaders, before) = (self.leaders(), self.committed);
        let [leader] = leaders[..] else {
            self.stuck
                .get_or_insert(format!("servers {leaders:?} lead after four seconds"));
            return;
        };
        let (term, lost) = (self.servers[&leader].core.term(), self.tally.offices);
        self.step(leader, Input::Propose(Bytes::from_static(b"last")));
        self.run_for(1_500 * MS);
        let commits: Vec<Index> = self
            .voters
            .iter()
            .map(|id| self.servers[id].core.commit())
            .collect();
        let last = *self.stores[&leader]
            .log
            .last()
            .map(|entry| &entry.index)
            .unwrap();
        if self.committed <= before || commits.iter().any(|&commit| commit != last) {
            self.stuck
                .get_or_insert(format!("commits {commits:?} of a log that ends at {last}"));
        }
        if self.leaders() != [leader]
            || self.servers[&leader].core.term() != term
            || self.tally.offices != lost
        {
            self.stuck.get_or_insert(format!(
                "server {leader} does not stay the leader of term {term}"
            ));
        }
    }

    fn read(&mut self) {
        for leader in self.leaders() {
            if self.free(leader) {
                self.asked.push(self.committed);
                let id = self.asked.len() as u64 - 1;
                let now = self.servers[&leader].clock(self.now);
                self.step(leader, Input::Read { id, now });
            }
        }
    }
}

fn schedule(seed: u64, shape: Shape) -> World {
    let mut world = World::new(seed, shape);
    let end = world.now + 1_500 * MS + world.dice.below(3_000 * MS);
    while world.now < end {
        let pause = world.dice.below(60 * MS);
        world.run_for(pause);
        world.act();
    }
    world.tally.commits = world.committed;
    if seed % 4 == 0 && !shape.slow {
        world.settle();
    }
    world
}

fn many(name: &str, shape: Shape, from: u64, count: u64) {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
    let next = std::sync::atomic::AtomicU64::new(0);
    let all = std::sync::Mutex::new((Tally::default(), [0u64; 4], Vec::<String>::new()));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let (mut tally, mut wrong) = (Tally::default(), [0u64; 4]);
                let mut says = Vec::new();
                loop {
                    let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if at >= count {
                        break;
                    }
                    let world = schedule(from + at, shape);
                    tally.add(&world.tally);
                    for (which, found) in [&world.broken, &world.stale, &world.odd, &world.stuck]
                        .into_iter()
                        .enumerate()
                    {
                        if let Some(found) = found {
                            wrong[which] += 1;
                            if wrong[which] < 3 {
                                says.push(format!("seed {}: {found}", from + at));
                            }
                        }
                    }
                }
                let mut all = all.lock().unwrap();
                all.0.add(&tally);
                for (mine, theirs) in all.1.iter_mut().zip(wrong) {
                    *mine += theirs;
                }
                all.2.extend(says);
            });
        }
    });
    let (tally, [broken, stale, odd, stuck], says) = all.into_inner().unwrap();
    println!(
        "SEARCH {name}: {count} schedules, broken {broken}, stale {stale}, odd {odd}, stuck {stuck}, {tally:?}"
    );
    for line in says.iter().take(12) {
        println!("SEARCH {name} says {line}");
    }
}

fn count() -> u64 {
    std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse::<u64>().ok())
        .unwrap_or(20)
        * 100
}

const RIGHT: Shape = Shape {
    node: false,
    variants: Variants::correct(),
    margin: 10 * MS,
    slow: false,
    waits: Waits::Every,
};

#[test]
fn right_one() {
    many("right-one", RIGHT, 0, count());
}

#[test]
fn right_node() {
    many(
        "right-node",
        Shape {
            node: true,
            ..RIGHT
        },
        0,
        count(),
    );
}

#[test]
fn right_slow() {
    many(
        "right-slow-one",
        Shape {
            slow: true,
            ..RIGHT
        },
        0,
        count() / 4,
    );
    many(
        "right-slow-node",
        Shape {
            slow: true,
            node: true,
            ..RIGHT
        },
        0,
        count() / 4,
    );
}

#[test]
fn others() {
    let few = count() / 10;
    for (name, variant) in [
        ("late", Variant::LateTicksAfterMessages),
        ("answer", Variant::AnswerToAnEarlierTermCounts),
        ("start", Variant::PromiseForgottenAtStart),
        ("hand-over", Variant::LeaseOutlivesHandOver),
        ("no-lease-change", Variant::LeaseTrustsTheClock),
    ] {
        for node in [false, true] {
            let variants = Variants::from(variant);
            many(
                &format!("{name}-{node}"),
                Shape {
                    variants,
                    node,
                    ..RIGHT
                },
                0,
                few,
            );
        }
    }
    for margin in [9_990, 9_900, 9_500, 8_000] {
        for node in [false, true] {
            let shape = Shape {
                margin: margin * US,
                node,
                ..RIGHT
            };
            many(&format!("margin-{margin}-{node}"), shape, 0, few);
        }
    }
}

#[test]
fn more() {
    let late = Variants::from(Variant::LateTicksAfterMessages);
    for node in [false, true] {
        let slow = Shape {
            slow: true,
            node,
            ..RIGHT
        };
        many(&format!("slow-right-{node}"), slow, 0, count() / 4);
        let slow = Shape {
            variants: late,
            ..slow
        };
        many(&format!("slow-late-{node}"), slow, 0, count() / 4);
        let which = Shape {
            waits: Waits::Heartbeats,
            node,
            ..RIGHT
        };
        many(&format!("heartbeats-{node}"), which, 0, count() / 4);
        let which = Shape {
            waits: Waits::OfNoEarlierTerm,
            node,
            ..RIGHT
        };
        many(&format!("of-no-earlier-term-{node}"), which, 0, count());
    }
}

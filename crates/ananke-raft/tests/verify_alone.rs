#![allow(dead_code, unused_imports, clippy::all)]
//! What a leader's lease rests on (RAFT.md §1, D-215): a follower that has heard its leader
//! ignores vote requests for one shortest election timeout. Each test is a schedule in which
//! something can lift that promise while the lease still counts on it.
//!
//! The cores are the real ones, and the test delivers every message, so a schedule is what the
//! test says. The network may hold a message for any time or lose it. A process may be slow,
//! so its ticks may come late, but it never gets more ticks than the clock has counted. At the
//! end random schedules look for what no directed one thought of.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
};
use ananke_raft::invariants;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_raft::types::{Configuration, Entry, Index, ServerId, Term};
use bytes::Bytes;

/// How many ticks a follower keeps its promise: the shortest election timeout.
const PROMISE: u64 = 10;
/// One tick, in nanoseconds.
const TICK: u64 = 10_000_000;
/// A bound on every wait, in ticks. The longest one is for the guard, which trusts a
/// follower's clock after two windows of 400 ms.
const PATIENCE: u64 = 200;

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().copied().map(ServerId).collect()
}

/// Whether this is a pre-vote or the answer to one.
fn pre_vote(message: &Message) -> bool {
    matches!(
        message,
        Message::PreVote { .. } | Message::PreVoteResponse { .. }
    )
}

/// What a server's disk holds.
#[derive(Clone, Debug, Default)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
}

/// A read that was served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Served {
    by: u64,
    read: u64,
    index: Index,
    lease: bool,
}

/// One group of real cores.
struct Group {
    config: RaftConfig,
    voters: Vec<u64>,
    cores: BTreeMap<u64, Raft>,
    stores: BTreeMap<u64, Store>,
    /// What was sent and is neither delivered nor lost: from, to and the message.
    wire: Vec<(u64, u64, Message)>,
    /// The clock that every server reads, in nanoseconds.
    clock: u64,
    /// The last index that any server has known to be committed.
    committed: Index,
    served: Vec<Served>,
    events: Vec<TraceEvent>,
    /// The first moment at which a leader's lease held although another server knew of a
    /// commit that the leader lacked. A read asked at that moment is stale.
    stale: Option<String>,
    /// Each server's last promise: to which leader, in which term, and for how long the lease
    /// counts on it.
    promises: BTreeMap<u64, (u64, Term, u64)>,
    /// The leaders that handed over, each with its term.
    handed_over: BTreeSet<(u64, Term)>,
    /// The last term in which a leader was elected.
    elected: Term,
    /// The first vote that a server gave another one, or itself, while a lease could count on
    /// its promise.
    broken: Option<String>,
    /// How many processes have started, so that each one draws timeouts of its own.
    starts: u64,
    /// What the snapshot tasks were asked for.
    snaps: Vec<(u64, SnapshotAction)>,
}

impl Group {
    fn new(voters: &[u64], variants: impl Into<Variants>) -> Self {
        let config = RaftConfig {
            election_ticks: (PROMISE, 2 * PROMISE),
            tick_nanos: TICK,
            variants: variants.into(),
            ..RaftConfig::default()
        };
        Self::with(config, voters, &[])
    }

    /// A group of these voters, beside servers with nothing on their disks that a change of
    /// the voters may bring in.
    fn with(config: RaftConfig, voters: &[u64], spares: &[u64]) -> Self {
        let mut group = Self {
            config,
            voters: voters.to_vec(),
            cores: BTreeMap::new(),
            stores: BTreeMap::new(),
            wire: Vec::new(),
            clock: 1_000_000_000,
            committed: 0,
            served: Vec::new(),
            events: Vec::new(),
            stale: None,
            promises: BTreeMap::new(),
            handed_over: BTreeSet::new(),
            elected: 0,
            broken: None,
            starts: 0,
            snaps: Vec::new(),
        };
        for &id in voters.iter().chain(spares) {
            group.stores.insert(id, Store::default());
            group.start(id);
        }
        group
    }

    /// A process starts on what its disk holds.
    fn start(&mut self, id: u64) {
        let store = self.stores[&id].clone();
        self.starts += 1;
        let first = if self.voters.contains(&id) {
            Configuration::of(&ids(&self.voters))
        } else {
            Configuration::default()
        };
        let core = Raft::restore(
            ServerId(id),
            first,
            self.config.clone(),
            id * 7919 + self.starts,
            store.term,
            store.vote,
            store.log,
        );
        self.cores.insert(id, core);
    }

    fn core(&self, id: u64) -> &Raft {
        &self.cores[&id]
    }

    fn leads(&self, id: u64) -> bool {
        self.core(id).role() == Role::Leader
    }

    /// Whether `id` has asked for a pre-vote, and the question is still under way.
    fn asks(&self, id: u64) -> bool {
        self.wire
            .iter()
            .any(|(from, _, message)| *from == id && matches!(message, Message::PreVote { .. }))
    }

    fn step(&mut self, id: u64, input: Input) {
        let clock = self.clock;
        let mut inputs = VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            for output in self.cores.get_mut(&id).expect("a server").step(input) {
                match output {
                    Output::Persist(persist) => self.persist(id, persist),
                    Output::Send { to, mut message } => {
                        match &mut message {
                            Message::AppendEntries { sent, .. } => *sent = clock,
                            Message::AppendEntriesResponse {
                                term,
                                echo,
                                incarnation,
                                local,
                                ..
                            } => {
                                (*incarnation, *local) = (1, clock);
                                if self.core(id).leader() == Some(to) {
                                    let until = *echo + self.config.lease_span_nanos();
                                    self.promises.insert(id, (to.0, *term, until));
                                }
                            }
                            Message::TimeoutNow { term } => {
                                self.handed_over.insert((id, *term));
                            }
                            _ => {}
                        }
                        self.wire.push((id, to.0, message));
                    }
                    Output::Apply { through } => {
                        self.committed = self.committed.max(through);
                        inputs.push_back(Input::Applied(through));
                    }
                    Output::ReadReady {
                        id: read,
                        index,
                        lease,
                    } => self.served.push(Served {
                        by: id,
                        read,
                        index,
                        lease,
                    }),
                    Output::Trace(event) => {
                        self.look_for_a_broken_promise(&event);
                        self.events.push(event);
                    }
                    Output::Snapshot(action) => self.snaps.push((id, action)),
                    Output::ReadDropped { .. } | Output::Rejected { .. } => {}
                }
            }
        }
        self.look_for_a_stale_lease();
    }

    fn persist(&mut self, id: u64, persist: Persist) {
        let store = self.stores.get_mut(&id).expect("a store");
        (store.term, store.vote) = (persist.term, persist.vote);
        if let Some(from) = persist.truncate_from {
            store.log.retain(|entry| entry.index < from);
        }
        store.log.extend(persist.append);
    }

    fn look_for_a_stale_lease(&mut self) {
        let (clock, committed) = (self.clock, self.committed);
        let stale = self
            .cores
            .values()
            .find(|core| core.commit() < committed && core.lease_holds(clock));
        if let (None, Some(core)) = (&self.stale, stale) {
            self.stale = Some(format!(
                "the lease of server {} in term {} holds at commit {}, and {committed} is committed",
                core.id().0,
                core.term(),
                core.commit()
            ));
        }
    }

    /// A lease counts on a promise for as long as its leader has not handed over and nobody has
    /// been elected in a later term. That election needed a majority without any promise.
    fn look_for_a_broken_promise(&mut self, event: &TraceEvent) {
        let (server, term, candidate) = match event {
            TraceEvent::RaftLeader { term, .. } => {
                self.elected = self.elected.max(*term);
                return;
            }
            TraceEvent::RaftVote {
                server,
                term,
                candidate,
                granted: true,
                ..
            } => (*server, *term, *candidate),
            TraceEvent::RaftTerm {
                server,
                term,
                role: "candidate",
                ..
            } => (*server, *term, *server),
            _ => return,
        };
        let Some(&(leader, of, until)) = self.promises.get(&server) else {
            return;
        };
        let counts = self.elected <= of && !self.handed_over.contains(&(leader, of));
        if term > of && self.clock < until && counts {
            self.broken.get_or_insert(format!(
                "server {server} is for server {candidate} in term {term}, within its promise to \
                 server {leader}, the leader of term {of}"
            ));
        }
    }

    /// Delivers what `lets` lets through until none of it is left, and in the order in which
    /// it was sent.
    fn settle(&mut self, lets: impl Fn(u64, u64, &Message) -> bool) {
        for _ in 0..5_000 {
            let next = self
                .wire
                .iter()
                .position(|(from, to, message)| lets(*from, *to, message));
            let Some(at) = next else { return };
            let (from, to, message) = self.wire.remove(at);
            self.deliver(from, to, message);
        }
        panic!("these servers never stop answering each other");
    }

    /// Delivers everything between these servers.
    fn settle_among(&mut self, these: &[u64]) {
        self.settle(|from, to, _| these.contains(&from) && these.contains(&to));
    }

    fn deliver(&mut self, from: u64, to: u64, message: Message) {
        let now = self.clock;
        let from = ServerId(from);
        self.step(to, Input::Message { from, message, now });
    }

    /// Takes the messages that `which` names off the wire. The test loses them or delivers
    /// them later.
    fn take(&mut self, which: impl Fn(u64, u64, &Message) -> bool) -> Vec<(u64, u64, Message)> {
        let wire = std::mem::take(&mut self.wire);
        let (taken, left) = wire
            .into_iter()
            .partition(|(from, to, message)| which(*from, *to, message));
        self.wire = left;
        taken
    }

    fn lose_all(&mut self) {
        self.wire.clear();
    }

    /// Time passes. The servers of `together` tick and hear each other, and those of `alone`
    /// tick and hear nobody. Any other server is slow, and its ticks have yet to come.
    fn pass(&mut self, together: &[u64], alone: &[u64], ticks: u64) {
        for _ in 0..ticks {
            self.clock += TICK;
            for &id in together.iter().chain(alone) {
                self.step(id, Input::Tick);
            }
            self.settle_among(together);
        }
    }

    /// Time passes until the timer of `id` fires, which hears nobody, and it asks for
    /// pre-votes. The servers of `together` hear each other.
    fn until_it_asks(&mut self, id: u64, together: &[u64]) {
        for _ in 0..PATIENCE {
            if self.asks(id) {
                return;
            }
            self.pass(together, &[id], 1);
        }
        panic!("the timer of server {id} never fired");
    }

    /// Server `id` is elected by these servers, who have heard no leader for as long as they
    /// promised.
    fn elect(&mut self, id: u64, by: &[u64]) {
        let others: Vec<u64> = by.iter().copied().filter(|&other| other != id).collect();
        self.pass(&[], &others, PROMISE);
        // One whose own timer fired asks in vain.
        self.take(|from, _, _| others.contains(&from));
        for _ in 0..PATIENCE {
            self.pass(&[id], &[], 1);
            self.settle_among(by);
            if self.leads(id) {
                return;
            }
        }
        panic!("server {id} was not elected by {by:?}");
    }

    /// `leader` appends a command, and commits it with these servers.
    fn write(&mut self, leader: u64, with: &[u64]) {
        self.step(leader, Input::Propose(Bytes::from_static(b"w")));
        self.settle_among(with);
        let core = self.core(leader);
        assert_eq!(core.commit(), core.last_index(), "the write is answered");
    }

    /// `leader` stays in office until a lease of it holds.
    fn trust(&mut self, leader: u64, by: &[u64]) {
        for _ in 0..PATIENCE {
            if self.core(leader).lease_holds(self.clock) {
                return;
            }
            self.pass(by, &[], 1);
        }
        panic!("server {leader} never had a lease");
    }

    /// A client asks `at` for a read a millisecond from now. What is served in that step is
    /// served by the lease.
    fn read(&mut self, at: u64, read: u64) {
        self.clock += TICK / 10;
        let now = self.clock;
        self.step(at, Input::Read { id: read, now });
    }

    /// Whether the lease held somewhere against a commit, and what the trace says of the rest.
    fn verdict(&self) -> Result<(), String> {
        self.stale.clone().map_or(Ok(()), Err)?;
        invariants::all(&self.events)
    }
}

/// A group that server 1 has led in term 1 for so long that its lease holds. Every server has
/// its log, which is its no-op and a write.
fn led_by_one(voters: &[u64], variants: impl Into<Variants>) -> Group {
    let mut group = Group::new(voters, variants);
    group.elect(1, voters);
    group.write(1, voters);
    group.trust(1, voters);
    assert_eq!((group.core(1).term(), group.committed), (1, 2));
    group
}

/// Server 1 hands over to server 2 and hears nothing from then on. Server 2 is elected with
/// server 3's vote and commits a write, and a client asks server 1 for a read.
fn a_read_at_a_leader_that_handed_over(variants: impl Into<Variants>) -> Group {
    let mut group = led_by_one(&[1, 2, 3], variants);
    group.step(1, Input::Transfer(ServerId(2)));
    group.settle(|_, to, _| to != 1);
    assert!(
        group.leads(2),
        "server 3 votes for it, whatever it promised"
    );
    group.write(2, &[2, 3]);
    group.read(1, 7);
    assert!(group.leads(1), "nobody has told it");
    assert_eq!(group.committed, 4, "a no-op and a write of server 2");
    group
}

/// Server 1 hands over to server 2, whose vote request to server 3 stays under way. Server 3
/// goes on answering server 1, and reads are asked before and after the request arrives.
fn a_promise_made_after_a_hand_over(variants: impl Into<Variants>) -> Group {
    let mut group = led_by_one(&[1, 2, 3], variants);
    group.step(1, Input::Transfer(ServerId(2)));
    group.settle(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
    let late = group.take(|from, _, _| from == 2);
    assert_eq!(group.core(2).role(), Role::Candidate);
    // Longer than a promise that server 3 made before the hand-over.
    group.pass(&[1, 3], &[], PROMISE + 2);
    group.read(1, 7);
    group.settle_among(&[1, 3]);
    group.wire = late;
    group.settle(|_, to, _| to != 1);
    assert!(group.leads(2), "server 3 votes for it");
    group.write(2, &[2, 3]);
    group.read(1, 8);
    group
}

/// Five servers. Server 1 hands over to server 3, whose election is lost with its requests.
/// Server 1 loses its followers too. Before anyone leads again, they tell server 3 that
/// another election would succeed, and the vote requests of that one stay under way. Server 1
/// is elected again, by 2, 4 and 5, and its lease comes to rest on servers 2 and 4, since
/// server 5 stops hearing it. The late requests arrive at servers 5 and 2, and server 5 asks
/// for votes.
fn the_requests_of_a_later_election(variants: impl Into<Variants>) -> Group {
    let mut group = led_by_one(&[1, 2, 3, 4, 5], variants);
    group.step(1, Input::Transfer(ServerId(3)));
    group.settle(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
    assert_eq!(
        (group.core(3).role(), group.core(3).term()),
        (Role::Candidate, 2)
    );
    group.lose_all();

    group.pass(&[], &[1, 2, 4, 5], 2 * PROMISE);
    assert!(!group.leads(1), "it has heard from no majority");
    group.lose_all();
    for _ in 0..PATIENCE {
        if group.core(3).term() == 3 {
            break;
        }
        group.pass(&[], &[3], 1);
        group.settle(|_, _, message| pre_vote(message));
    }
    let late = group.take(|from, to, _| from == 3 && [2, 5].contains(&to));
    assert_eq!(late.len(), 2, "server 3 stands in term 3");
    group.lose_all();

    group.elect(1, &[1, 2, 4, 5]);
    assert_eq!(group.core(1).term(), 2);
    group.write(1, &[1, 2, 4, 5]);
    group.trust(1, &[1, 2, 4, 5]);

    group.pass(&[1, 2, 4], &[5], PROMISE);
    let deliver_to = |group: &mut Group, server: u64| {
        for (from, to, message) in &late {
            if *to == server {
                group.deliver(*from, *to, message.clone());
            }
        }
    };
    group.lose_all();
    deliver_to(&mut group, 5);
    assert_eq!(
        group.core(5).term(),
        3,
        "it has heard no leader for so long"
    );
    group.lose_all();
    group.until_it_asks(5, &[1, 2, 4]);
    deliver_to(&mut group, 2);
    group.settle_among(&[2, 3, 5]);
    if group.leads(5) {
        group.write(5, &[2, 3, 5]);
    }
    group.read(1, 7);
    group
}

/// Server 2 stops hearing server 1, and its timer fires. Its question is under way to server 3
/// when server 3's process ends and starts again on its store, within 30 ms of its last answer
/// to server 1. Server 1 hears nothing from then on, and a client asks it for a read.
fn a_vote_asked_of_a_server_that_restarted(variants: impl Into<Variants>) -> Group {
    let mut group = led_by_one(&[1, 2, 3], variants);
    group.lose_all();
    group.until_it_asks(2, &[1, 3]);
    group.clock += 3 * TICK;
    group.start(3);
    group.settle_among(&[2, 3]);
    if group.leads(2) {
        group.write(2, &[2, 3]);
    }
    group.read(1, 7);
    group
}

/// What `core` answers server 2, which asks it for a vote or a pre-vote in term 4: whether it
/// grants it, or nothing.
fn answer(core: &Raft, question: Message) -> Option<bool> {
    let mut core = core.clone();
    let from = ServerId(2);
    let outputs = core.step(Input::Message {
        from,
        message: question,
        now: 0,
    });
    outputs.iter().find_map(|output| match output {
        Output::Send {
            message:
                Message::RequestVoteResponse { granted, .. } | Message::PreVoteResponse { granted, .. },
            ..
        } => Some(*granted),
        _ => None,
    })
}

/// Whether `core` asks for pre-votes when the range layer hurries it.
fn stands(core: &Raft) -> bool {
    let outputs = core.clone().step(Input::Campaign);
    outputs.iter().any(|output| {
        matches!(
            output,
            Output::Send {
                message: Message::PreVote { .. },
                ..
            }
        )
    })
}

/// Server 3 stands in term 1 and is not elected: its request to server 2 stays under way, and
/// the other one is lost. Server 1 is elected in that term. Before server 3 hears of it, it
/// tells server 2 that an election in term 2 would succeed, and this stays under way too. When
/// the lease of server 1 holds, server 2 stops hearing it, asks again, and gets that old
/// answer, so it stands in term 2. Nobody hears of that, until server 3's old request arrives
/// there and is answered with the term. Server 2 asks for the next election.
fn an_answer_with_a_later_term(variants: impl Into<Variants>) -> Group {
    let mut group = Group::new(&[1, 2, 3], variants);
    group.until_it_asks(3, &[]);
    group.settle(|from, to, message| from != 1 && to != 1 && pre_vote(message));
    assert_eq!(group.core(3).term(), 1);
    let request = group.take(|from, to, _| (from, to) == (3, 2));
    group.elect(1, &[1, 2]);
    assert_eq!(group.core(1).term(), 1);
    group.lose_all();
    group.until_it_asks(2, &[]);
    group.settle(|from, to, _| (from, to) == (2, 3));
    let granted = group.take(|from, to, _| (from, to) == (3, 2));

    group.lose_all();
    group.pass(&[1, 2, 3], &[], 2);
    group.write(1, &[1, 2, 3]);
    group.trust(1, &[1, 2, 3]);
    group.lose_all();
    group.until_it_asks(2, &[1, 3]);
    group.wire.clone_from(&granted);
    group.settle_among(&[2, 3]);
    assert_eq!(
        (group.core(2).role(), group.core(2).term()),
        (Role::Candidate, 2)
    );

    group.wire.clone_from(&request);
    group.settle(|from, _, _| from == 3);
    let answer = group.take(|from, to, _| (from, to) == (2, 3));
    assert_eq!((request.len(), granted.len(), answer.len()), (1, 1, 1));
    group.until_it_asks(2, &[1, 3]);
    group.wire.splice(0..0, answer);
    group.settle_among(&[2, 3]);
    if group.leads(2) {
        group.write(2, &[2, 3]);
    }
    group.read(1, 7);
    group
}

/// A small generator, so that a schedule is a number and the same everywhere.
struct Dice(u64);

impl Dice {
    fn roll(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.roll() % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn one_of<T: Copy>(&mut self, these: &[T]) -> Option<T> {
        let n = these.len() as u64;
        let at = if n == 0 { return None } else { self.below(n) };
        Some(these[usize::try_from(at).expect("small")])
    }
}

/// Where random schedules run: the voters, and the servers that a change may bring in. Without
/// any there are no changes.
#[derive(Clone, Copy, Debug)]
struct World {
    voters: &'static [u64],
    spares: &'static [u64],
}

const THREE: World = World {
    voters: &[1, 2, 3],
    spares: &[],
};
const FIVE: World = World {
    voters: &[1, 2, 3, 4, 5],
    spares: &[],
};
const CHANGING: World = World {
    voters: &[1, 2, 3],
    spares: &[4, 5],
};

/// How many random schedules each world gets under the correct core.
const SCHEDULES: u64 = 400;
/// How many a variant gets. Each is found in a few per cent of them, so there are a thousand
/// (D-061).
const SCHEDULES_OF_A_VARIANT: u64 = 1_000;

/// What random schedules did, so that one that did nothing shows.
#[derive(Debug, Default)]
struct Tally {
    hand_overs: usize,
    restarts: usize,
    elections: usize,
    by_a_lease: usize,
    by_a_round: usize,
    /// Servers that took on the voters in which a change ended.
    changes: usize,
}

/// How a message from one server to another fares while time passes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Open,
    /// It stays under way.
    Holds,
    Loses,
}

/// What a while is like. A server that is not named ticks, and a link that is not named is
/// open.
#[derive(Clone, Debug, Default)]
struct Weather {
    /// These servers do nothing, and the ticks that they miss never come.
    slow: Vec<u64>,
    links: BTreeMap<(u64, u64), Link>,
    /// It ends when a server asks for pre-votes, before the question arrives.
    until_asked: bool,
}

impl Weather {
    fn at_random(all: &[u64], leader: Option<u64>, dice: &mut Dice) -> Self {
        let slow = all.iter().copied().filter(|_| dice.one_in(10)).collect();
        let mut links = BTreeMap::new();
        for from in all {
            for to in all {
                let how = match dice.below(12) {
                    0 | 1 => Link::Holds,
                    2 => Link::Loses,
                    _ => continue,
                };
                links.insert((*from, *to), how);
            }
        }
        // More often than not one server hears nobody, and the leader before any other.
        let deaf = match dice.below(6) {
            0 | 1 => leader,
            2 | 3 => dice.one_of(all),
            _ => None,
        };
        let mute = dice.one_in(2);
        for &other in all {
            if let Some(deaf) = deaf {
                links.insert((other, deaf), Link::Holds);
                if mute {
                    links.insert((deaf, other), Link::Holds);
                }
            }
        }
        let until_asked = dice.one_in(2);
        Self {
            slow,
            links,
            until_asked,
        }
    }

    fn link(&self, from: u64, to: u64) -> Link {
        let link = self.links.get(&(from, to));
        link.copied().unwrap_or(Link::Open)
    }
}

impl Group {
    /// How many questions for a pre-vote are under way.
    fn questions(&self) -> usize {
        let asks =
            |(_, _, message): &&(u64, u64, Message)| matches!(message, Message::PreVote { .. });
        self.wire.iter().filter(asks).count()
    }

    /// Time passes. What is under way on an open link arrives for the most part, in an order
    /// that the dice choose, and some of it twice. Of the rest some is lost, and some stays
    /// under way for any later moment.
    fn pass_at_random(&mut self, weather: &Weather, ticks: u64, dice: &mut Dice) {
        let all: Vec<u64> = self.cores.keys().copied().collect();
        for _ in 0..ticks {
            self.clock += TICK;
            let before = self.questions();
            for id in &all {
                if !weather.slow.contains(id) {
                    self.step(*id, Input::Tick);
                }
            }
            let asked = self.questions() > before;
            self.wire
                .retain(|(from, to, _)| weather.link(*from, *to) != Link::Loses);
            if asked && weather.until_asked {
                break;
            }
            for _ in 0..60 {
                let ready: Vec<usize> = (0..self.wire.len())
                    .filter(|&at| {
                        let (from, to, _) = &self.wire[at];
                        weather.link(*from, *to) == Link::Open && !weather.slow.contains(to)
                    })
                    .collect();
                if ready.is_empty() || dice.one_in(60) {
                    break;
                }
                let any = dice.one_of(&ready).expect("one is ready");
                let at = if dice.one_in(4) { any } else { ready[0] };
                self.arrives(at, dice);
            }
        }
        self.wire.retain(|(_, _, message)| {
            let appends = matches!(
                message,
                Message::AppendEntries { .. } | Message::AppendEntriesResponse { .. }
            );
            !dice.one_in(if appends { 2 } else { 12 })
        });
        let over = self.wire.len().saturating_sub(60);
        self.wire.drain(..over);
    }

    /// The message at this place on the wire arrives, and once in a while a second copy of it
    /// stays under way.
    fn arrives(&mut self, at: usize, dice: &mut Dice) {
        let (from, to, message) = self.wire.remove(at);
        if dice.one_in(40) {
            self.wire.push((from, to, message.clone()));
        }
        self.deliver(from, to, message);
    }
}

/// What went wrong in a schedule.
#[derive(Debug, Default)]
struct Wrong {
    /// A lease that held against a commit, a read that missed one, or a violation of what every
    /// trace must satisfy.
    harm: Option<String>,
    /// A vote within a promise, which is what does the harm.
    broken: Option<String>,
}

/// Server 1 leads three. It hands over to server 2, and the message is lost, or it does not hand
/// over at all. An operator then takes servers 2 and 3 out, so server 1 is the whole group.
fn alone(variants: Variants, hands_over: bool) -> Group {
    let mut group = led_by_one(&[1, 2, 3], variants);
    if hands_over {
        group.step(1, Input::Transfer(ServerId(2)));
        let lost = group.take(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
        assert_eq!(lost.len(), 1);
    }
    group.step(1, Input::Change(ids(&[1])));
    group.settle_among(&[1, 2, 3]);
    group.pass(&[1, 2, 3], &[], 5);
    let core = group.core(1);
    assert!(group.leads(1));
    assert_eq!(core.membership(), &Configuration::of(&ids(&[1])));
    assert_eq!(core.commit(), core.last_index());
    group
}

#[test]
fn verify_alone_after_a_hand_over() {
    let mut served = Vec::new();
    for (what, variants, hands_over) in [
        ("no hand-over", Variants::default(), false),
        (
            "a hand-over that came to nothing",
            Variants::default(),
            true,
        ),
    ] {
        let mut group = alone(variants, hands_over);
        let term = group.core(1).term();
        group.read(1, 0);
        let mut waited = 0u64;
        while group.served.is_empty() && waited < 60_000 {
            group.pass(&[1, 2, 3], &[], 1);
            waited += 1;
        }
        let first = group.served.first().copied();
        for read in 1..=10 {
            group.read(1, read);
            group.pass(&[1, 2, 3], &[], 100);
        }
        let quiet = group.served.len();
        let (leads, now) = (group.leads(1), group.core(1).term());
        group.step(1, Input::Propose(Bytes::from_static(b"w")));
        println!(
            "BASE alone, {what}: the first read is served after {waited} ticks: {first:?}; {quiet} of 11 \
             reads are served while nobody writes, and {} once somebody has; server 1 led in term \
             {term}, and leads {leads} in term {now}",
            group.served.len()
        );
        served.push(quiet);
    }
    assert_eq!(
        served,
        [11, 11, 11],
        "a leader that is alone needs nobody for a read"
    );
}

/// Server 3 is away while server 1 commits so much with server 2 that its log is compacted past
/// what server 3 has. Server 1 hands over to server 2, whose vote requests are lost, and server 2
/// goes away for good. Server 3 is back, and is fed a snapshot. That takes a while. Meanwhile it
/// answers each heartbeat of server 1 with a rejection, for its log ends far below.
fn fed_a_snapshot(variants: Variants, hands_over: bool) -> Group {
    let config = RaftConfig {
        election_ticks: (PROMISE, 2 * PROMISE),
        tick_nanos: TICK,
        variants,
        snapshot_threshold: 8,
        ..RaftConfig::default()
    };
    let mut group = Group::with(config, &[1, 2, 3], &[]);
    group.elect(1, &[1, 2, 3]);
    group.write(1, &[1, 2, 3]);
    group.lose_all();
    let mut asked = false;
    for _ in 0..40 {
        group.step(1, Input::Propose(Bytes::from_static(b"w")));
        group.pass(&[1, 2], &[], 1);
        group.wire.retain(|(from, to, _)| *from != 3 && *to != 3);
        for (id, action) in std::mem::take(&mut group.snaps) {
            asked |= matches!(action, SnapshotAction::Install { to, .. } if (id, to.0) == (1, 3));
            if let (1, SnapshotAction::Take) = (id, &action) {
                let index = group.core(1).commit();
                let term = group.core(1).term_at(index).expect("in the log");
                group.step(1, Input::SnapshotTaken { index, term });
            }
        }
    }
    // The stream to server 3 is under way from here on, and does not end in this test.
    assert!(asked);
    assert!(group.leads(1));
    if hands_over {
        group.step(1, Input::Transfer(ServerId(2)));
        group.settle(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
        assert_eq!(group.core(2).role(), Role::Candidate);
    }
    group.lose_all();
    // Server 2 is gone from here on.
    group
}

#[test]
fn verify_reads_while_the_other_follower_is_fed_a_snapshot() {
    let mut served = Vec::new();
    for (what, variants, hands_over) in [
        ("no hand-over", Variants::default(), false),
        (
            "a hand-over that came to nothing",
            Variants::default(),
            true,
        ),
    ] {
        let mut group = fed_a_snapshot(variants, hands_over);
        // The guard comes to trust server 3.
        group.pass(&[1, 3], &[], 150);
        let before = (
            group.leads(1),
            group.core(1).first_index(),
            group.core(3).last_index(),
        );
        for read in 0..50 {
            group.read(1, read);
            group.pass(&[1, 3], &[], 10);
        }
        println!(
            "BASE fed a snapshot, {what}: it leads, its log begins at, and server 3 has {before:?}; {} of 50 reads are served in five seconds, {} of \
             them by the lease; server 1 still leads: {}",
            group.served.len(),
            group.served.iter().filter(|read| read.lease).count(),
            group.leads(1)
        );
        served.push(group.served.len());
    }
    assert_eq!(served, [50, 50], "a majority confirms each of these reads");
}

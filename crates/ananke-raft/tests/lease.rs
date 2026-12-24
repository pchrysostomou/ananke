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
use ananke_raft::core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::invariants;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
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
                    Output::Snapshot(action) => panic!("no log here is that long: {action:?}"),
                    Output::ReadDropped { .. } | Output::Rejected { .. } => {}
                }
            }
        }
        self.look_for_a_stale_lease();
    }

    fn persist(&mut self, id: u64, persist: Persist) {
        assert!(persist.compact_to.is_none(), "no log here is compacted");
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

/// The lease ends with `TimeoutNow` (#361): the server that the leader asked can be in office,
/// and have answered a write, before a promise to the old leader has run out.
// D-215
#[test]
fn a_leader_that_handed_over_serves_no_read_by_its_lease() {
    let mut group = a_read_at_a_leader_that_handed_over(Variant::Correct);
    assert!(group.served.is_empty(), "the read takes a round");
    // The round finds the new leader, and the read is dropped.
    group.settle_among(&[1, 2, 3]);
    assert!(!group.leads(1));
    assert!(group.served.is_empty(), "{:?}", group.served);
    assert_eq!(group.verdict(), Ok(()));

    let group = a_read_at_a_leader_that_handed_over(Variant::LeaseOutlivesHandOver);
    let stale = Served {
        by: 1,
        read: 7,
        index: 2,
        lease: true,
    };
    assert_eq!(group.served, [stale], "it does not see the write at 4");
    let why = group
        .verdict()
        .expect_err("the lease held against a commit");
    let first = "holds at commit 2, and 3 is committed";
    assert!(why.contains(first), "the no-op of server 2: {why}");
}

/// The lease ends when `TimeoutNow` leaves and not when the operator asks, since nobody can
/// vote for the next leader before. A follower that lacks entries gets them first.
// D-215
#[test]
fn a_lease_holds_until_timeout_now_leaves() {
    let mut group = led_by_one(&[1, 2, 3], Variant::Correct);
    group.write(1, &[1, 2]);
    group.step(1, Input::Transfer(ServerId(3)));
    group.read(1, 7);
    let by_the_lease = Served {
        by: 1,
        read: 7,
        index: 3,
        lease: true,
    };
    assert_eq!(group.served, [by_the_lease], "server 3 lacks the write");
    group.settle(|_, to, message| to == 3 && !matches!(message, Message::TimeoutNow { .. }));
    group.settle(|from, _, _| from == 3);
    let asked = |(_, to, message): &(u64, u64, Message)| {
        *to == 3 && matches!(message, Message::TimeoutNow { .. })
    };
    assert!(group.wire.iter().any(asked), "server 3 has caught up");
    assert_eq!(group.core(1).lease_end(), 0);
}

/// Server 1 hands over to server 2. `TimeoutNow` stays under way, or it `arrives` and server
/// 2's vote request to server 3 does. Every follower goes on answering server 1, and reads are
/// asked before and after what is late gets there.
fn a_promise_made_after_a_hand_over(variants: impl Into<Variants>, arrives: bool) -> Group {
    let mut group = led_by_one(&[1, 2, 3], variants);
    group.step(1, Input::Transfer(ServerId(2)));
    if arrives {
        group.settle(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
    }
    let late = group.take(|_, _, _| true);
    assert_eq!(group.core(2).role() == Role::Candidate, arrives);
    // Two seconds. No promise from before the hand-over lasts that long, and a guard that began
    // anew would trust every clock again.
    let hear: &[u64] = if arrives { &[1, 3] } else { &[1, 2, 3] };
    group.pass(hear, &[], PATIENCE);
    group.read(1, 7);
    group.settle_among(hear);
    group.wire = late;
    group.settle(|_, to, _| to != 1);
    assert!(group.leads(2), "server 3 votes for it");
    group.write(2, &[2, 3]);
    group.read(1, 8);
    group
}

/// No later promise brings the lease back in the term of a hand-over (#361). `TimeoutNow` and
/// the marked vote request can be under way for as long as the network holds them, and the
/// request passes the later promise as it passes the earlier one. Until it arrives, a round
/// serves the reads.
// D-215
#[test]
fn a_promise_made_after_a_hand_over_brings_no_lease_back() {
    let round = Served {
        by: 1,
        read: 7,
        index: 2,
        lease: false,
    };
    let by_the_lease = |read| Served {
        read,
        lease: true,
        ..round
    };
    for arrives in [true, false] {
        let group = a_promise_made_after_a_hand_over(Variant::Correct, arrives);
        assert_eq!(group.served, [round]);
        assert_eq!(group.verdict(), Ok(()));

        let group = a_promise_made_after_a_hand_over(Variant::LeaseOutlivesHandOver, arrives);
        assert_eq!(group.served, [by_the_lease(7), by_the_lease(8)]);
        assert!(group.verdict().is_err(), "read 8 is stale");
    }
}

/// A leader that is the only voter needs no promise, so it has a lease after a hand-over too.
/// Here `TimeoutNow` is lost, and then the voters change to server 1 alone. A round would never
/// end there, since nobody is left to answer it. The lease is gone for as long as anyone else
/// votes: until the change is committed, and again when the others are back in the same term.
// D-215
#[test]
fn a_leader_that_is_the_only_voter_keeps_its_lease() {
    let all = [1, 2, 3];
    let served = |read, index, lease| Served {
        by: 1,
        read,
        index,
        lease,
    };
    let mut group = led_by_one(&all, Variant::Correct);
    group.step(1, Input::Transfer(ServerId(2)));
    assert_eq!(group.take(|_, _, _| true).len(), 1, "TimeoutNow");
    group.step(1, Input::Change(ids(&[1])));
    assert_eq!(group.core(1).membership().members(), ids(&all));
    assert_eq!(group.core(1).lease_end(), 0, "the old voters count too");

    group.settle_among(&all);
    assert_eq!(group.core(1).membership(), &Configuration::of(&ids(&[1])));
    group.pass(&[], &[1], PATIENCE);
    group.read(1, 7);
    assert_eq!(group.served, [served(7, 4, true)], "nobody has to answer");

    group.step(1, Input::Change(ids(&all)));
    for _ in 0..PATIENCE {
        let core = group.core(1);
        let alone = core.membership().members() == [core.id()];
        assert_eq!(core.lease_end(), if alone { u64::MAX } else { 0 });
        group.pass(&all, &[], 1);
    }
    let core = group.core(1);
    assert_eq!(core.membership(), &Configuration::of(&ids(&all)));
    assert_eq!((core.term(), core.lease_end()), (1, 0));
    group.read(1, 8);
    assert_eq!(group.served.len(), 1, "a round serves this one");
    group.settle_among(&all);
    assert_eq!(group.served[1..], [served(8, 7, false)]);
    assert_eq!(group.verdict(), Ok(()));
}

/// Server 1 hands over to server 2, and is asked at once to change the voters to itself alone.
/// `TimeoutNow` is late, or it `arrives` and server 2's vote requests are. What is late comes
/// beside the group.
fn a_change_after_a_hand_over(arrives: bool) -> (Group, Vec<(u64, u64, Message)>) {
    let mut group = led_by_one(&[1, 2, 3], Variant::Correct);
    group.step(1, Input::Transfer(ServerId(2)));
    if arrives {
        group.settle(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
    }
    let late = group.take(|_, _, _| true);
    group.step(1, Input::Change(ids(&[1])));
    (group, late)
}

/// The lease of the only voter is safe, since nobody else can win without its vote. Until the
/// change is committed server 2 can win, and server 1 has no lease. Afterwards a majority of
/// the old voters has the change. They refuse a server that lacks it, and a server that has it
/// needs the vote of server 1 as well, which leaves its office when it is asked.
// D-215
#[test]
fn nobody_is_elected_beside_the_only_voter() {
    let (mut group, late) = a_change_after_a_hand_over(true);
    let change = group.take(|_, _, _| true);
    group.wire = [late, change].concat();
    group.settle(|_, to, _| to != 1);
    assert!(
        group.leads(2),
        "server 3 votes for it before it has the change"
    );
    group.write(2, &[2, 3]);
    group.read(1, 7);
    assert!(group.leads(1), "nobody has told it");
    assert!(group.served.is_empty(), "{:?}", group.served);
    assert_eq!(group.verdict(), Ok(()));

    for arrives in [true, false] {
        let (mut group, late) = a_change_after_a_hand_over(arrives);
        // A server that has asked for votes is in a later term, and does not take the change.
        group.settle(|_, to, _| to == 3 || (to == 2 && !arrives));
        group.settle(|_, to, _| to == 1);
        assert_eq!(group.core(1).membership(), &Configuration::of(&ids(&[1])));
        let has = |id| group.core(id).last_index();
        assert_eq!(
            [has(1), has(2), has(3)],
            [4, if arrives { 2 } else { 3 }, 3]
        );
        group.wire = late;
        group.settle(|_, to, _| to != 1);
        assert_eq!(group.core(3).term(), 2, "server 3 was asked");
        assert_eq!(group.core(2).role(), Role::Candidate);
        group.read(1, 7);
        let by_the_lease = Served {
            by: 1,
            read: 7,
            index: 4,
            lease: true,
        };
        assert_eq!(group.served, [by_the_lease]);

        group.settle_among(&[1, 2, 3]);
        assert_eq!(group.core(1).term(), 2, "server 1 was asked");
        assert!(!group.leads(1) && !group.leads(2));
        assert_eq!(group.verdict(), Ok(()));
    }
}

/// Server 1 hands over to server 3, and `TimeoutNow` is late. Then server 4 takes the place of
/// server 3 among the voters. Server 3 has the joint entry, and the others do not have the last
/// one yet when it is asked at last: both of them vote for it.
fn the_asked_server_is_replaced(variants: impl Into<Variants>) -> Group {
    let config = RaftConfig {
        election_ticks: (PROMISE, 2 * PROMISE),
        tick_nanos: TICK,
        variants: variants.into(),
        ..RaftConfig::default()
    };
    let all = [1, 2, 3];
    let mut group = Group::with(config, &all, &[4]);
    group.elect(1, &all);
    group.write(1, &all);
    group.trust(1, &all);
    group.step(1, Input::Transfer(ServerId(3)));
    let late = group.take(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
    assert_eq!(late.len(), 1);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    let last = |message: &Message| {
        matches!(message, Message::AppendEntries { entries, .. }
            if entries.iter().any(|entry| matches!(&entry.payload,
                Payload::Config(config) if config.new_voters.is_none())))
    };
    group.settle(|_, _, message| !last(message));
    assert_eq!(
        group.core(1).membership(),
        &Configuration::of(&ids(&[1, 2, 4]))
    );
    assert!(group.core(3).membership().is_voter(ServerId(3)));
    group.wire = late;
    group.settle(|_, to, message| to != 1 && !matches!(message, Message::AppendEntries { .. }));
    assert!(group.leads(3), "servers 2 and 4 vote for it");
    assert!(group.leads(1), "nobody has told it");
    // Its write is committed, and so is the change, after which it steps down.
    group.write(3, &[2, 3, 4]);
    group.read(1, 7);
    group
}

/// A hand-over ends the lease for the term, and not only for as long as the server that was
/// asked is a voter.
#[test]
fn a_change_without_the_asked_server_brings_no_lease_back() {
    let group = the_asked_server_is_replaced(Variant::Correct);
    assert_eq!(group.core(1).lease_end(), 0);
    assert!(group.served.is_empty(), "{:?}", group.served);
    assert_eq!(group.verdict(), Ok(()));
    let group = the_asked_server_is_replaced(Variant::LeaseOutlivesHandOver);
    assert!(group.verdict().is_err(), "read 7 is stale");
}

/// The lease of the only voter rests on this: the voters in which a change ends come into force
/// once the joint entry is committed, and not at the commit of a write before it.
#[test]
fn the_last_voters_wait_for_the_joint_entry() {
    let mut group = led_by_one(&[1, 2, 3], Variant::Correct);
    group.step(1, Input::Propose(Bytes::from_static(b"w")));
    let write = group.take(|_, to, _| to == 3);
    group.step(1, Input::Change(ids(&[1])));
    group.wire = write;
    group.settle(|_, _, _| true);
    let core = group.core(1);
    assert_eq!((core.commit(), core.last_index()), (3, 4));
    assert_eq!(core.membership().new_voters, Some(ids(&[1])));
}

/// VERIFY ONLY: `TimeoutNow` comes to a server that is no voter any more, since the change to
/// server 1 alone has come to it before.
#[test]
fn verify_a_late_hand_over_to_a_server_that_is_no_voter() {
    for asked in [2, 3] {
        let mut group = led_by_one(&[1, 2, 3], Variant::Correct);
        group.step(1, Input::Transfer(ServerId(asked)));
        let late = group.take(|_, _, _| true);
        group.step(1, Input::Change(ids(&[1])));
        group.settle_among(&[1, 2, 3]);
        println!(
            "VERIFY server {asked} has voters {:?}, server 1 has {:?}",
            group.core(asked).membership(),
            group.core(1).membership()
        );
        group.wire = late;
        group.settle_among(&[1, 2, 3]);
        println!(
            "VERIFY after TimeoutNow server {asked} is {:?} in {}; server 1 leads: {}, in {}, lease end {}",
            group.core(asked).role(),
            group.core(asked).term(),
            group.leads(1),
            group.core(1).term(),
            group.core(1).lease_end()
        );
        group.read(1, 7);
        println!(
            "VERIFY served {:?}, verdict {:?}",
            group.served,
            group.verdict()
        );
        assert_eq!(
            group.core(asked).membership(),
            &Configuration::of(&ids(&[1]))
        );
        assert!(group.leads(1));
        assert_eq!(group.core(1).lease_end(), u64::MAX);
    }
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

/// The mark of a hand-over holds for the election that the leader asked for (#361). Here the
/// requests of the next election reach a follower that has promised a later leader not to
/// vote. Without the mark it ignores them, term and all. With the mark it refuses its vote,
/// since the candidate lacks entries, but it takes the later term and forgets its leader. So
/// it votes for a third server, which commits a write under the lease.
// D-215
#[test]
fn the_mark_of_a_hand_over_holds_for_one_election() {
    let group = the_requests_of_a_later_election(Variant::Correct);
    let core = group.core(2);
    assert_eq!((core.term(), core.leader()), (2, Some(ServerId(1))));
    assert!(!group.leads(5));
    let fresh = Served {
        by: 1,
        read: 7,
        index: group.committed,
        lease: true,
    };
    assert_eq!(group.served, [fresh]);
    assert_eq!(group.verdict(), Ok(()));

    let group = the_requests_of_a_later_election(Variant::HandOverMarkKept);
    assert!(group.leads(1) && group.leads(5));
    let [read] = group.served[..] else {
        panic!("one read was asked: {:?}", group.served);
    };
    assert!(read.lease && read.index < group.committed, "{read:?}");
    assert!(group.verdict().is_err());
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

/// A follower's promise outlives its process (#362): the leader's lease counts on it, and the
/// leader does not hear of the restart. A server that starts cannot know what it promised, so
/// it keeps the longest promise that it can have made, and votes when that has run out.
// D-215
#[test]
fn a_follower_that_restarts_keeps_its_promise() {
    let mut group = a_vote_asked_of_a_server_that_restarted(Variant::Correct);
    assert!(!group.leads(2), "server 3 refuses it");
    let read = Served {
        by: 1,
        read: 7,
        index: 2,
        lease: true,
    };
    assert_eq!((group.committed, &group.served[..]), (2, &[read][..]));
    let elected = (0..PATIENCE).find_map(|_| {
        group.pass(&[2, 3], &[], 1);
        [2, 3].into_iter().find(|&id| group.leads(id))
    });
    group.write(elected.expect("the promise runs out"), &[2, 3]);
    assert!(!group.core(1).lease_holds(group.clock));
    assert_eq!(group.verdict(), Ok(()), "the lease ran out before");

    let group = a_vote_asked_of_a_server_that_restarted(Variant::PromiseForgottenAtStart);
    assert_eq!((group.committed, &group.served[..]), (4, &[read][..]));
    let why = group.verdict().expect_err("the read is stale");
    assert!(why.contains("holds at commit 2, and 3 is"), "{why}");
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

/// The wait of a server that starts, tick by tick: who waits, for how long, and what passes.
// D-215
#[test]
fn a_server_that_starts_ignores_vote_requests_for_one_election_timeout() {
    let started = |term, variants: Variant, quarantined| {
        let config = RaftConfig {
            election_ticks: (PROMISE, 2 * PROMISE),
            variants: variants.into(),
            ..RaftConfig::default()
        };
        let voters = Configuration::of(&ids(&[1, 2, 3]));
        Raft::restore_compacted(
            ServerId(1),
            voters,
            config,
            7,
            term,
            None,
            0,
            0,
            None,
            Vec::new(),
            quarantined,
        )
    };
    let pre_vote = Message::PreVote {
        term: 4,
        last_index: 0,
        last_term: 0,
    };
    let vote = |transfer| Message::RequestVote {
        term: 4,
        last_index: 0,
        last_term: 0,
        transfer,
    };

    let mut core = started(3, Variant::Correct, false);
    for tick in 0..PROMISE {
        assert_eq!(answer(&core, pre_vote.clone()), Some(false), "tick {tick}");
        assert_eq!(answer(&core, vote(false)), None, "tick {tick}: ignored");
        assert_eq!(answer(&core, vote(true)), Some(true), "tick {tick}: asked");
        assert!(!stands(&core), "tick {tick}: it would vote for itself");
        core.step(Input::Tick);
    }
    let votes_at_once = |core: &Raft| {
        answer(core, pre_vote.clone()) == Some(true)
            && answer(core, vote(false)) == Some(true)
            && stands(core)
    };
    assert!(votes_at_once(&core), "its promise has run out");

    // In term 0 no leader has reached it, and its caller can know that it never ran.
    assert!(votes_at_once(&started(0, Variant::Correct, false)));
    let core = started(3, Variant::Correct, false);
    assert!(votes_at_once(&core.promised_nothing()));
    assert!(votes_at_once(&started(
        3,
        Variant::PromiseForgottenAtStart,
        false
    )));

    // A re-seeded server has promised nothing either. It answers, and never with a vote.
    let core = started(3, Variant::Correct, true);
    assert_eq!(answer(&core, pre_vote.clone()), Some(false));
    assert_eq!(answer(&core, vote(false)), Some(false));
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

/// An answer in a later term lifts no promise. It can come at any time after the request that
/// it answers, and as built it made a follower forget its leader and vote for another one.
// D-215
#[test]
fn an_answer_in_a_later_term_lifts_no_promise() {
    let group = an_answer_with_a_later_term(Variant::Correct);
    let core = group.core(3);
    assert_eq!((core.term(), core.leader()), (1, Some(ServerId(1))));
    assert!(!group.leads(2));
    let fresh = Served {
        by: 1,
        read: 7,
        index: group.committed,
        lease: true,
    };
    assert_eq!(group.served, [fresh]);
    assert_eq!(group.verdict(), Ok(()));

    let group = an_answer_with_a_later_term(Variant::PromiseForgottenAtAnswer);
    assert!(group.leads(1) && group.leads(2));
    let [read] = group.served[..] else {
        panic!("one read was asked: {:?}", group.served);
    };
    assert!(read.lease && read.index < group.committed, "{read:?}");
    assert!(group.verdict().is_err());
}

/// So it is with every kind of answer. The leader takes the later term from each of them, and
/// so does the follower when its promise has run out.
// D-215
#[test]
fn a_promise_keeps_every_kind_of_answer_out() {
    let term = 9;
    let answers = [
        Message::RequestVoteResponse {
            term,
            granted: false,
        },
        Message::AppendEntriesResponse {
            term,
            success: false,
            prev_index: 1,
            match_index: 0,
            hint: 1,
            echo: 1,
            local: 1,
            incarnation: 1,
            refused: false,
        },
        Message::InstallSnapshotResponse {
            term,
            last_index: 1,
            last_term: 1,
            file: Bytes::new(),
            offset: 0,
            status: SnapshotStatus::More,
            incarnation: 1,
        },
    ];
    for answer in answers {
        let mut group = led_by_one(&[1, 2, 3], Variant::Correct);
        group.deliver(3, 2, answer.clone());
        let core = group.core(2);
        assert_eq!(
            (core.term(), core.leader()),
            (1, Some(ServerId(1))),
            "{answer:?}"
        );
        group.deliver(3, 1, answer.clone());
        assert_eq!(
            (group.core(1).term(), group.leads(1)),
            (term, false),
            "{answer:?}"
        );
        group.pass(&[], &[2], PROMISE);
        group.deliver(3, 2, answer.clone());
        assert_eq!(group.core(2).term(), term, "{answer:?}");
    }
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
/// any there are no changes. A change leaves as many voters as there were, or if the world
/// `shrinks`, that many at most and maybe one.
#[derive(Clone, Copy, Debug)]
struct World {
    voters: &'static [u64],
    spares: &'static [u64],
    shrinks: bool,
}

const THREE: World = World {
    voters: &[1, 2, 3],
    spares: &[],
    shrinks: false,
};
const FIVE: World = World {
    voters: &[1, 2, 3, 4, 5],
    spares: &[],
    shrinks: false,
};
const CHANGING: World = World {
    voters: &[1, 2, 3],
    spares: &[4, 5],
    shrinks: false,
};
const SHRINKING: World = World {
    shrinks: true,
    ..CHANGING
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
    /// Reads that were asked of the only voter in a term in which it had handed over.
    alone: usize,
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

/// One schedule, which its number decides, and what is wrong with it. With `say` it tells what
/// it does.
fn random_schedule(
    world: World,
    variants: Variants,
    number: u64,
    say: bool,
    tally: &mut Tally,
) -> Wrong {
    let mut dice = Dice(number);
    let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
    let config = RaftConfig {
        election_ticks: (PROMISE, 2 * PROMISE),
        tick_nanos: TICK,
        variants,
        // Two short windows, so that a lease holds soon. No clock here drifts.
        guard_window_nanos: 4 * TICK,
        ..RaftConfig::default()
    };
    let mut group = Group::with(config, world.voters, world.spares);
    group.starts = dice.below(1 << 40);
    for &id in &all {
        group.start(id);
    }
    let calm = Weather::default();
    group.pass_at_random(&calm, 5 * PROMISE, &mut dice);
    // For each read, the last index that anyone knew to be committed when it was asked.
    let mut asked: Vec<Index> = Vec::new();
    for _ in 0..10 + dice.below(40) {
        let leaders: Vec<u64> = all.iter().copied().filter(|&id| group.leads(id)).collect();
        let leader = dice.one_of(&leaders);
        let any = dice.one_of(&all).expect("a server");
        let what = match (dice.below(20), leader) {
            (0..=8, _) => {
                let weather = Weather::at_random(&all, leader, &mut dice);
                let ticks = if dice.one_in(2) {
                    PROMISE - 2 + dice.below(2 * PROMISE)
                } else {
                    1 + dice.below(3)
                };
                group.pass_at_random(&weather, ticks, &mut dice);
                format!("up to {ticks} ticks: {weather:?}")
            }
            (9..=10, _) if !group.wire.is_empty() => {
                let places: Vec<usize> = (0..group.wire.len()).collect();
                let at = dice.one_of(&places).expect("one is under way");
                let late = group.wire[at].clone();
                group.arrives(at, &mut dice);
                format!("late, or just sent: {late:?}")
            }
            (11, Some(leader)) => {
                group.step(leader, Input::Propose(Bytes::from_static(b"w")));
                format!("server {leader} appends a write")
            }
            (12..=13, _) => {
                // As often as not one that has a question under way to it.
                let asked: Vec<u64> = group
                    .wire
                    .iter()
                    .filter(|(_, _, message)| pre_vote(message))
                    .map(|(_, to, _)| *to)
                    .collect();
                let asked = dice.one_of(&asked).filter(|_| dice.one_in(2));
                let id = asked.unwrap_or(any);
                group.start(id);
                tally.restarts += 1;
                format!("server {id} restarts")
            }
            (14..=15, Some(leader)) => {
                group.step(leader, Input::Transfer(ServerId(any)));
                format!("server {leader} is asked to hand over to {any}")
            }
            (16..=17, Some(leader)) if world.shrinks => {
                // As often as not it hands over just before, and half of that comes to nothing.
                // Mostly it stays, and as often as not it is alone then.
                let mut others = group.core(leader).membership().members();
                others.retain(|id| id.0 != leader);
                let successor = dice.one_of(&others).filter(|_| dice.one_in(2));
                if let Some(to) = successor {
                    group.step(leader, Input::Transfer(to));
                    if dice.one_in(2) {
                        group.take(|_, _, message| matches!(message, Message::TimeoutNow { .. }));
                    }
                }
                let stays = (!dice.one_in(4)).then_some(leader);
                let left = if dice.one_in(2) { 1 } else { 2 + dice.below(2) };
                let mut voters = all.clone();
                while voters.len() as u64 > left {
                    let gone = dice.one_of(&voters);
                    voters.retain(|&id| Some(id) != gone || Some(id) == stays);
                }
                group.step(leader, Input::Change(ids(&voters)));
                format!("server {leader} hands over to {successor:?}, for the voters {voters:?}")
            }
            (16, Some(leader)) if !world.spares.is_empty() => {
                let mut voters = all.clone();
                while voters.len() > world.voters.len() {
                    let gone = dice.one_of(&voters);
                    voters.retain(|&id| Some(id) != gone);
                }
                group.step(leader, Input::Change(ids(&voters)));
                format!("server {leader} is asked for the voters {voters:?}")
            }
            (16..=19, Some(leader)) => {
                asked.push(group.committed);
                let read = asked.len() as u64 - 1;
                let core = group.core(leader);
                let alone = core.membership().members() == [core.id()];
                let handed_over = group.handed_over.contains(&(leader, core.term()));
                tally.alone += usize::from(alone && handed_over);
                group.read(leader, read);
                format!("server {leader} is asked for read {read}")
            }
            _ => continue,
        };
        if say {
            println!("  {what}");
            for core in group.cores.values() {
                println!(
                    "    {}: {:?} in {} of {:?}, {} of {}, its lease holds: {}",
                    core.id().0,
                    core.role(),
                    core.term(),
                    core.leader(),
                    core.commit(),
                    core.last_index(),
                    core.lease_holds(group.clock)
                );
            }
        }
        if group.stale.is_some() {
            break;
        }
    }
    // What is still under way may do harm yet.
    group.pass_at_random(&calm, 3 * PROMISE, &mut dice);

    for event in &group.events {
        match event {
            TraceEvent::RaftTransfer { .. } => tally.hand_overs += 1,
            TraceEvent::RaftLeader { .. } => tally.elections += 1,
            TraceEvent::RaftConfig {
                index: 1..,
                joint: false,
                ..
            } => tally.changes += 1,
            _ => {}
        }
    }
    let mut harm = group.verdict().err();
    for read in &group.served {
        if read.lease {
            tally.by_a_lease += 1;
        } else {
            tally.by_a_round += 1;
        }
        let floor = asked[usize::try_from(read.read).expect("small")];
        if read.index < floor {
            harm.get_or_insert(format!("{floor} was committed when it was asked: {read:?}"));
        }
    }
    Wrong {
        harm,
        broken: group.broken,
    }
}

/// So many schedules of a world under one core: what they did, and what went wrong in which.
fn random_schedules(world: World, variant: Variant, count: u64) -> (Tally, Vec<(u64, Wrong)>) {
    let mut tally = Tally::default();
    let wrong = (0..count)
        .map(|number| {
            let wrong = random_schedule(world, variant.into(), number, false, &mut tally);
            (number, wrong)
        })
        .filter(|(_, wrong)| wrong.harm.is_some() || wrong.broken.is_some())
        .collect();
    (tally, wrong)
}

/// Random schedules on three voters, on five, on three that change, and on three that can
/// shrink to one. Links hold or lose what is sent, servers are slow or restart, leaders hand
/// over, and clients write and read. This must hold in every schedule: no server votes
/// within its promise, no lease holds against a commit that its leader lacks, and no read
/// misses one. The same schedules find the lease that outlived a hand-over and the promise that
/// a start forgot. What the other two variants do needs messages that are held for longer, in
/// an order that these find too seldom.
// D-215
#[test]
fn no_random_schedule_finds_a_broken_promise_or_a_stale_lease() {
    for world in [THREE, FIVE, CHANGING, SHRINKING] {
        let (tally, wrong) = random_schedules(world, Variant::Correct, SCHEDULES);
        println!("{world:?}: {tally:?}");
        if let Some((number, wrong)) = wrong.first() {
            println!("schedule {number}: {wrong:?}");
            let mut again = Tally::default();
            random_schedule(world, Variant::Correct.into(), *number, true, &mut again);
        }
        assert!(
            wrong.is_empty(),
            "{} of {SCHEDULES} schedules of {world:?}",
            wrong.len()
        );
        assert!(tally.hand_overs > 0 && tally.restarts > 0 && tally.elections > 0);
        assert!(tally.by_a_lease > 0 && tally.by_a_round > 0);
        assert_eq!(tally.changes > 0, !world.spares.is_empty());
        assert_eq!(tally.alone > 0, world.shrinks);
    }
    for variant in [
        Variant::LeaseOutlivesHandOver,
        Variant::PromiseForgottenAtStart,
    ] {
        let (_, wrong) = random_schedules(THREE, variant, SCHEDULES_OF_A_VARIANT);
        let harm = wrong.iter().filter(|(_, wrong)| wrong.harm.is_some());
        let broken = wrong.iter().filter(|(_, wrong)| wrong.broken.is_some());
        println!(
            "{variant:?} of {SCHEDULES_OF_A_VARIANT}: {} do harm, {} break a promise, the first \
             {:?}",
            harm.count(),
            broken.count(),
            wrong.first(),
        );
        assert!(!wrong.is_empty(), "{variant:?}");
    }
}

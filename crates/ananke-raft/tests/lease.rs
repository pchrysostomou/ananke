//! What a leader's lease rests on (RAFT.md §1, D-215): a follower that has heard its leader
//! ignores vote requests for one shortest election timeout. Each test is a schedule in which
//! something can lift that promise while the lease still counts on it.
//!
//! The cores are the real ones, and the test delivers every message, so a schedule is what the
//! test says. The network may hold a message for any time or lose it. A process may be slow,
//! so its ticks may come late, but it never gets more ticks than the clock has counted.

use std::collections::{BTreeMap, VecDeque};

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::invariants;
use ananke_raft::message::Message;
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
    /// How many processes have started, so that each one draws timeouts of its own.
    starts: u64,
}

impl Group {
    fn new(voters: &[u64], variants: impl Into<Variants>) -> Self {
        let mut group = Self {
            config: RaftConfig {
                election_ticks: (PROMISE, 2 * PROMISE),
                tick_nanos: TICK,
                variants: variants.into(),
                ..RaftConfig::default()
            },
            voters: voters.to_vec(),
            cores: BTreeMap::new(),
            stores: BTreeMap::new(),
            wire: Vec::new(),
            clock: 1_000_000_000,
            committed: 0,
            served: Vec::new(),
            events: Vec::new(),
            stale: None,
            starts: 0,
        };
        for &id in voters {
            group.stores.insert(id, Store::default());
            group.start(id);
        }
        group
    }

    /// A process starts on what its disk holds.
    fn start(&mut self, id: u64) {
        let store = self.stores[&id].clone();
        self.starts += 1;
        let core = Raft::restore(
            ServerId(id),
            Configuration::of(&ids(&self.voters)),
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
                                incarnation, local, ..
                            } => (*incarnation, *local) = (1, clock),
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
                    Output::Trace(event) => self.events.push(event),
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

/// No later promise brings the lease back in the term of a hand-over (#361). The marked vote
/// request can be under way for as long as the network holds it, and it passes the later
/// promise as it passes the earlier one. Until it arrives, a round serves the reads.
// D-215
#[test]
fn a_promise_made_after_a_hand_over_brings_no_lease_back() {
    let round = Served {
        by: 1,
        read: 7,
        index: 2,
        lease: false,
    };
    let group = a_promise_made_after_a_hand_over(Variant::Correct);
    assert_eq!(group.served, [round]);
    assert_eq!(group.verdict(), Ok(()));

    let group = a_promise_made_after_a_hand_over(Variant::LeaseOutlivesHandOver);
    let by_the_lease = |read| Served {
        read,
        lease: true,
        ..round
    };
    assert_eq!(group.served, [by_the_lease(7), by_the_lease(8)]);
    assert!(group.verdict().is_err(), "read 8 is stale");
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
    let pre_vote = |message: &Message| {
        matches!(
            message,
            Message::PreVote { .. } | Message::PreVoteResponse { .. }
        )
    };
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
    for _ in 0..PATIENCE {
        if group.asks(5) {
            break;
        }
        group.pass(&[1, 2, 4], &[5], 1);
    }
    assert!(group.asks(5), "its timer fires");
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
    for _ in 0..PATIENCE {
        if group.asks(2) {
            break;
        }
        group.pass(&[1, 3], &[2], 1);
    }
    assert!(group.asks(2), "it has heard no leader for so long");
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

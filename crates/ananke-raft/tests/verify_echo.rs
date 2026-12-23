//! Never committed: an answer to an append that a leader sent in an earlier term of its own.
//!
//! The cores are the real ones. All servers tick on time. A server's clock reads the time since
//! its process began, as `RealClock` does. Every message arrives in the tick in which it is
//! sent, but for a cut, a restart, and one message that the network holds.

use std::collections::BTreeMap;

use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, ServerId, Term};
use bytes::Bytes;

const TICK: u64 = 10_000_000;

#[derive(Clone, Default)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
}

#[derive(Clone, Copy, Debug)]
struct Served {
    read: u64,
    index: Index,
    lease: bool,
    /// What was committed anywhere when it was asked.
    floor: Index,
}

struct Group {
    all: Vec<u64>,
    config: RaftConfig,
    cores: BTreeMap<u64, Raft>,
    stores: BTreeMap<u64, Store>,
    /// When each process began. Its clock reads the time since then.
    began: BTreeMap<u64, u64>,
    now: u64,
    wire: Vec<(u64, u64, Message)>,
    committed: Index,
    asked: BTreeMap<u64, Index>,
    served: Vec<Served>,
    starts: u64,
}

type Lets<'a> = &'a dyn Fn(u64, u64) -> bool;

impl Group {
    fn new(servers: u64, variants: Variants, seed: u64) -> Self {
        let all: Vec<u64> = (1..=servers).collect();
        let mut group = Self {
            all: all.clone(),
            config: RaftConfig {
                variants,
                ..RaftConfig::default()
            },
            cores: BTreeMap::new(),
            stores: BTreeMap::new(),
            began: BTreeMap::new(),
            now: 1_000 * TICK,
            wire: Vec::new(),
            committed: 0,
            asked: BTreeMap::new(),
            served: Vec::new(),
            starts: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
        };
        for id in all {
            group.start(id);
        }
        group
    }

    fn start(&mut self, id: u64) {
        let store = self.stores.entry(id).or_default().clone();
        self.starts = self
            .starts
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(id);
        let voters: Vec<ServerId> = self.all.iter().copied().map(ServerId).collect();
        let core = Raft::restore(
            ServerId(id),
            Configuration::of(&voters),
            self.config.clone(),
            self.starts >> 7,
            store.term,
            store.vote,
            store.log,
        );
        self.cores.insert(id, core);
        self.began.insert(id, self.now);
    }

    fn clock(&self, id: u64) -> u64 {
        self.now - self.began[&id]
    }

    fn leader(&self) -> Option<u64> {
        let leads = self
            .cores
            .values()
            .filter(|core| core.role() == Role::Leader);
        leads.max_by_key(|core| core.term()).map(|core| core.id().0)
    }

    fn step(&mut self, id: u64, input: Input) {
        let mut inputs = std::collections::VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            for output in self.cores.get_mut(&id).expect("a server").step(input) {
                match output {
                    Output::Persist(persist) => {
                        let store = self.stores.get_mut(&id).expect("a store");
                        (store.term, store.vote) = (persist.term, persist.vote);
                        if let Some(from) = persist.truncate_from {
                            store.log.retain(|entry| entry.index < from);
                        }
                        store.log.extend(persist.append);
                    }
                    Output::Send { to, mut message } => {
                        let clock = self.clock(id);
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
                    } => {
                        let floor = self.asked[&read];
                        self.served.push(Served {
                            read,
                            index,
                            lease,
                            floor,
                        });
                    }
                    _ => {}
                }
            }
        }
    }

    /// Delivers what is under way between servers that hear each other, and loses the rest.
    fn settle(&mut self, lets: Lets<'_>) {
        for _ in 0..10_000 {
            if self.wire.is_empty() {
                return;
            }
            let (from, to, message) = self.wire.remove(0);
            if lets(from, to) {
                let now = self.clock(to);
                let from = ServerId(from);
                self.step(to, Input::Message { from, message, now });
            }
        }
        panic!("they never stop");
    }

    fn pass(&mut self, ticks: u64, lets: Lets<'_>) {
        for _ in 0..ticks {
            self.now += TICK;
            for id in self.all.clone() {
                self.step(id, Input::Tick);
            }
            self.settle(lets);
        }
    }

    /// Time passes until somebody leads in a term above this one.
    fn until_led(&mut self, above: Term, lets: Lets<'_>) -> Option<u64> {
        for _ in 0..200 {
            if let Some(leader) = self.leader().filter(|id| self.cores[id].term() > above) {
                return Some(leader);
            }
            self.pass(1, lets);
        }
        None
    }

    fn deliver(&mut self, (from, to, message): (u64, u64, Message)) {
        let now = self.clock(to);
        let from = ServerId(from);
        self.step(to, Input::Message { from, message, now });
    }

    fn write(&mut self, leader: u64, lets: Lets<'_>) {
        self.step(leader, Input::Propose(Bytes::from_static(b"w")));
        self.settle(lets);
    }

    fn read(&mut self, at: u64, read: u64) {
        self.asked.insert(read, self.committed);
        let now = self.clock(at);
        self.step(at, Input::Read { id: read, now });
    }
}

const ANYONE: Lets<'static> = &|_, _| true;

fn before() -> Variants {
    Variants::of(&[
        Variant::LeaseOutlivesHandOver,
        Variant::HandOverMarkKept,
        Variant::PromiseForgottenAtStart,
        Variant::PromiseForgottenAtAnswer,
    ])
}

/// A leader that has been up for a minute sends a heartbeat to a follower, and the network
/// holds it. The leader's process ends and starts again, and the group elects the same server
/// in the next term.
fn led_again(variants: Variants, seed: u64) -> Option<(Group, u64, u64, (u64, u64, Message))> {
    let mut group = Group::new(3, variants, seed);
    let old = group.until_led(0, ANYONE).expect("a first leader");
    group.pass(6_000, ANYONE);
    assert_eq!(group.leader(), Some(old), "nothing happens in a minute");
    let term = group.cores[&old].term();
    let follower = group
        .all
        .iter()
        .copied()
        .find(|id| *id != old)
        .expect("three");
    let mut late = None;
    while late.is_none() {
        group.now += TICK;
        for id in group.all.clone() {
            group.step(id, Input::Tick);
        }
        let at = group.wire.iter().position(|(from, to, message)| {
            (*from, *to) == (old, follower) && matches!(message, Message::AppendEntries { .. })
        });
        late = at.map(|at| group.wire.remove(at));
        group.settle(ANYONE);
    }
    group.start(old);
    let again = group.until_led(term, ANYONE)?;
    (again == old).then(|| (group, old, follower, late.expect("held")))
}

/// The held heartbeat arrives at last, or is lost. The leader is in office for three seconds
/// more, is cut off, and the others elect another one, which commits a write. A client asks the
/// old one for a read then, if it is still in office.
fn a_lease_from_an_earlier_process(variants: Variants, seed: u64, arrives: bool) -> Option<Served> {
    let (mut group, old, _, late) = led_again(variants, seed)?;
    if arrives {
        group.deliver(late);
        group.settle(ANYONE);
    }
    group.pass(300 + seed % 20, ANYONE);
    assert_eq!(group.leader(), Some(old));
    let term = group.cores[&old].term();
    let apart = move |from: u64, to: u64| from != old && to != old;
    let new = group.until_led(term, &apart)?;
    group.write(new, &apart);
    if group.cores[&old].role() != Role::Leader {
        return None;
    }
    let clock = group.clock(old);
    if seed < 60 && arrives {
        println!(
            "    schedule {seed}: server {old}'s clock reads {} ms, and its lease ends at {} ms",
            clock / 1_000_000,
            group.cores[&old].lease_end() / 1_000_000
        );
    }
    group.read(old, 1);
    group.served.last().copied()
}

/// What the follower answers from the held heartbeat on stays under way until the old leader has
/// been cut off, another one has committed a write, and a client has asked the old one for a
/// read: its answer to that heartbeat, and to the next one or two.
fn a_round_from_an_earlier_process(variants: Variants, seed: u64, arrives: bool) -> Option<Served> {
    let (mut group, old, follower, late) = led_again(variants, seed)?;
    group.pass(seed % 20, ANYONE);
    let late = if arrives { Some(late) } else { None };
    if let Some(late) = late {
        group.deliver(late);
    }
    let mut under_way = Vec::new();
    for _ in 0..3 {
        group.now += TICK;
        for id in group.all.clone() {
            group.step(id, Input::Tick);
        }
        for _ in 0..1_000 {
            let (slow, quick): (Vec<_>, Vec<_>) = std::mem::take(&mut group.wire)
                .into_iter()
                .partition(|(from, to, _)| (*from, *to) == (follower, old));
            under_way.extend(slow);
            if quick.is_empty() {
                break;
            }
            for message in quick {
                group.deliver(message);
            }
        }
    }
    let term = group.cores[&old].term();
    let apart = move |from: u64, to: u64| from != old && to != old;
    let new = group.until_led(term, &apart)?;
    group.write(new, &apart);
    if group.cores[&old].role() != Role::Leader {
        return None;
    }
    group.read(old, 1);
    group.wire.clear();
    for message in under_way {
        group.deliver(message);
    }
    group.served.last().copied()
}

fn stale(what: &str, of: fn(Variants, u64, bool) -> Option<Served>) {
    for (core, variants) in [
        ("the correct core", Variants::correct()),
        ("as before", before()),
    ] {
        for arrives in [true, false] {
            let served: Vec<Served> = (0..400)
                .filter_map(|seed| of(variants, seed, arrives))
                .collect();
            let missed = served.iter().filter(|read| read.index < read.floor);
            println!(
                "ECHO {what}, {core}, the message {}: {} of 400 schedules serve the read, {} of them miss a write; the first {:?}",
                if arrives { "arrives" } else { "is lost" },
                served.len(),
                missed.clone().count(),
                missed.clone().next()
            );
        }
    }
}

#[test]
fn verify_a_lease_from_an_earlier_process() {
    stale("a read by the lease", a_lease_from_an_earlier_process);
}

#[test]
fn verify_a_round_from_an_earlier_process() {
    stale("a read by a round", a_round_from_an_earlier_process);
}

/// A server is elected first of all, and the network holds its first append and then cuts it
/// off. It steps down, the cut heals, and it is elected again. The append arrives. How long
/// until anything is committed?
fn a_group_whose_first_append_comes_late(
    servers: u64,
    variants: Variants,
    seed: u64,
    arrives: bool,
) -> Option<Option<u64>> {
    let mut group = Group::new(servers, variants, seed);
    let nobody: Lets<'static> = &|_, _| false;
    // The last server is down for good where there are three, so both others are needed.
    let up = move |from: u64, to: u64| from <= 2 && to <= 2;
    let mut held = None;
    for _ in 0..200 {
        group.now += TICK;
        for id in [1, 2] {
            group.step(id, Input::Tick);
        }
        for _ in 0..1_000 {
            let Some(at) = group.wire.iter().position(|(from, to, message)| {
                up(*from, *to) && !matches!(message, Message::AppendEntries { .. })
            }) else {
                break;
            };
            let message = group.wire.remove(at);
            group.deliver(message);
        }
        held = group.wire.iter().position(|(_, to, message)| {
            *to <= 2 && matches!(message, Message::AppendEntries { prev_index: 0, .. })
        });
        if held.is_some() {
            break;
        }
    }
    let late = group.wire.remove(held?);
    let old = late.0;
    let term = group.cores[&old].term();
    group.wire.clear();
    let pass = |group: &mut Group, lets: Lets<'_>| {
        group.now += TICK;
        for id in [1, 2] {
            group.step(id, Input::Tick);
        }
        group.settle(lets);
    };
    while group.cores[&old].role() == Role::Leader {
        pass(&mut group, nobody);
    }
    let mut again = None;
    for _ in 0..200 {
        again = group.leader().filter(|id| group.cores[id].term() > term);
        if again.is_some() {
            break;
        }
        // Votes pass, and the appends of the new leader are a tick late.
        group.now += TICK;
        for id in [1, 2] {
            group.step(id, Input::Tick);
        }
        for _ in 0..1_000 {
            let Some(at) = group.wire.iter().position(|(from, to, message)| {
                up(*from, *to) && !matches!(message, Message::AppendEntries { .. })
            }) else {
                break;
            };
            let message = group.wire.remove(at);
            group.deliver(message);
        }
    }
    if again != Some(old) {
        return None;
    }
    if arrives {
        group.deliver(late);
    }
    for tick in 0..30_000 {
        if group.committed > 0 {
            return Some(Some(tick));
        }
        group.settle(&up);
        pass(&mut group, &up);
    }
    Some(None)
}

#[test]
fn verify_a_group_whose_first_append_comes_late() {
    for servers in [2, 3] {
        for (core, variants) in [
            ("the correct core", Variants::correct()),
            ("as before", before()),
        ] {
            for arrives in [true, false] {
                let runs: Vec<Option<u64>> = (0..400)
                    .filter_map(|seed| {
                        a_group_whose_first_append_comes_late(servers, variants, seed, arrives)
                    })
                    .collect();
                println!(
                    "ECHO a first append that comes late, {servers} servers, {core}, the message {}: {} of 400 schedules elect the same server again; on {} of them nothing is committed in five minutes",
                    if arrives { "arrives" } else { "is lost" },
                    runs.len(),
                    runs.iter().filter(|run| run.is_none()).count()
                );
            }
        }
    }
}

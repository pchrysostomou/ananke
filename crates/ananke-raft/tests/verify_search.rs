//! The verifier's search for D-215, never merged. It drives real cores in continuous time. Each
//! server has a clock of its own that drifts within the bound. Its writes take time, and what it
//! gets meanwhile waits in order. Messages are late, lost, doubled and held. Processes end and
//! start again, replicas are made anew by an install, right halves are born, leaders are asked
//! to hand over, and voters change.
//!
//! What it asks: no lease holds once a later leader has been elected, no client reads what misses
//! a commit from before its call, no term has two leaders, and no leader lacks a commit. When the
//! faults end, how long does the group take to commit again?

#![allow(missing_docs, clippy::all, clippy::pedantic)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

const MS: u64 = 1_000_000;
const TICK: u64 = 10 * MS;
/// Any process of the server: what a message is for.
const ANY: u64 = u64::MAX;
/// How long a lease lasts from the append that asked for it: nine ticks less the drift, less one.
const SPAN: u64 = 79_910_000;

#[derive(Clone, Debug)]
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
        self.roll() % n.max(1)
    }

    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    /// So many times in a thousand.
    fn chance(&mut self, per_mille: u64) -> bool {
        self.below(1_000) < per_mille
    }
}

#[derive(Clone, Copy, Debug)]
struct World {
    name: &'static str,
    voters: &'static [u64],
    all: &'static [u64],
    /// The replicas are made while the run goes on, as those of a right half are.
    born: bool,
    /// A log is compacted soon, so a server that lags is fed a snapshot.
    compacts: bool,
}

const WORLDS: [World; 9] = [
    World {
        name: "three",
        voters: &[1, 2, 3],
        all: &[1, 2, 3],
        born: false,
        compacts: false,
    },
    World {
        name: "three that compact",
        voters: &[1, 2, 3],
        all: &[1, 2, 3],
        born: false,
        compacts: true,
    },
    World {
        name: "five",
        voters: &[1, 2, 3, 4, 5],
        all: &[1, 2, 3, 4, 5],
        born: false,
        compacts: false,
    },
    World {
        name: "two",
        voters: &[1, 2],
        all: &[1, 2],
        born: false,
        compacts: false,
    },
    World {
        name: "four",
        voters: &[1, 2, 3, 4],
        all: &[1, 2, 3, 4],
        born: false,
        compacts: false,
    },
    World {
        name: "three whose voters change",
        voters: &[1, 2, 3],
        all: &[1, 2, 3, 4, 5],
        born: false,
        compacts: false,
    },
    World {
        name: "three whose voters change and that compact",
        voters: &[1, 2, 3],
        all: &[1, 2, 3, 4, 5],
        born: false,
        compacts: true,
    },
    World {
        name: "a right half",
        voters: &[1, 2, 3],
        all: &[1, 2, 3],
        born: true,
        compacts: false,
    },
    World {
        name: "one that grows",
        voters: &[1],
        all: &[1, 2, 3, 4, 5],
        born: false,
        compacts: false,
    },
];

/// Whom the harness itself lets forget its promise, where a caller of the core could.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Forgets {
    Nobody,
    /// The core that an install makes.
    AtInstall,
}

#[derive(Clone, Debug, Default)]
struct Disk {
    exists: bool,
    term: Term,
    vote: Option<ServerId>,
    record: Option<(Index, Term, Configuration)>,
    log: Vec<Entry>,
    applied: Index,
    incarnation: u64,
}

struct Server {
    disk: Disk,
    core: Option<Raft>,
    /// When its clock read `offset`.
    began: u64,
    offset: u64,
    ppm: i64,
    /// Which process this is. What was for an earlier one is void.
    process: u64,
    /// The step whose write is under way, with what it does once that is durable.
    writing: Option<(Persist, VecDeque<Output>)>,
    stalls: u32,
    held: VecDeque<What>,
}

impl Server {
    fn busy(&self) -> bool {
        self.writing.is_some() || self.stalls > 0
    }

    fn clock(&self, now: u64) -> u64 {
        let ran = now - self.began;
        let drift = i128::from(ran) * i128::from(self.ppm) / 1_000_000;
        u64::try_from(i128::from(self.offset) + i128::from(ran) + drift).expect("a clock")
    }

    fn tick(&self) -> u64 {
        let rate = u64::try_from(1_000_000 + self.ppm).expect("it runs");
        TICK * 1_000_000 / rate
    }
}

/// What a server takes, in the order in which it comes.
#[derive(Clone, Debug)]
enum What {
    Tick,
    Message {
        from: u64,
        message: Message,
    },
    Applied(Index),
    Taken,
    Read(u64),
    Propose,
    Transfer(u64),
    Change(Vec<u64>),
    Campaign,
    Installed {
        to: u64,
        index: Index,
        incarnation: u64,
    },
    InstallFailed {
        to: u64,
    },
}

#[derive(Clone, Debug)]
enum Event {
    For {
        id: u64,
        process: u64,
        what: What,
    },
    Tick {
        id: u64,
        process: u64,
    },
    Arrives {
        from: u64,
        to: u64,
        message: Message,
    },
    Written {
        id: u64,
        process: u64,
    },
    Goes {
        id: u64,
        process: u64,
    },
    Start {
        id: u64,
    },
    Born {
        id: u64,
        hurried: bool,
    },
    Switch {
        leader: u64,
        process: u64,
        to: u64,
        term: Term,
        record: (Index, Term, Configuration),
    },
    Heal {
        cut: u64,
    },
    CutOff {
        id: u64,
        lasts: u64,
    },
    Fault(Fault),
    Down {
        id: u64,
        down: u64,
    },
    Clients,
    Quiet,
}

#[derive(Clone, Copy, Debug)]
enum Who {
    Leader,
    /// The nth of those that do not lead.
    Follower(u64),
    Nth(u64),
}

#[derive(Clone, Debug)]
enum Fault {
    Crash {
        who: Who,
        down: u64,
    },
    Stall {
        who: Who,
        lasts: u64,
    },
    CutOff {
        who: Who,
        lasts: u64,
    },
    CutPair {
        a: Who,
        b: Who,
        lasts: u64,
        both: bool,
    },
    HandOver {
        to: u64,
        again: Option<(u64, u64)>,
        /// The leader is cut off so long after it was asked, and for so long.
        cut_leader: Option<(u64, u64)>,
        cut_target: Option<(u64, u64)>,
    },
    Change {
        set: Vec<u64>,
    },
}

#[derive(Clone, Debug, Default)]
struct Tally {
    elections: u64,
    hand_overs: u64,
    marked: u64,
    quick_starts: u64,
    slow_starts: u64,
    installs: u64,
    changes: u64,
    by_lease: u64,
    by_round: u64,
    leases_seen: u64,
    commits: u64,
    late_answers: u64,
    promises: u64,
    /// Nobody can be elected any more: those whose logs are ahead do not vote for the ones that
    /// may stand, and may not stand themselves (D-033). That was so before D-215 too.
    nobody_can_win: u64,
}

impl Tally {
    fn add(&mut self, other: &Tally) {
        self.elections += other.elections;
        self.hand_overs += other.hand_overs;
        self.marked += other.marked;
        self.quick_starts += other.quick_starts;
        self.slow_starts += other.slow_starts;
        self.installs += other.installs;
        self.changes += other.changes;
        self.by_lease += other.by_lease;
        self.by_round += other.by_round;
        self.leases_seen += other.leases_seen;
        self.commits += other.commits;
        self.late_answers += other.late_answers;
        self.promises += other.promises;
        self.nobody_can_win += other.nobody_can_win;
    }
}

/// What a server promised a leader when it took its append: until when, by the leader's clock.
#[derive(Clone, Copy, Debug)]
struct Promise {
    leader: u64,
    term: Term,
    until: u64,
}

struct Search {
    world: World,
    config: RaftConfig,
    forgets: Forgets,
    /// A server's clock starts with its process, as `RealClock` does. Otherwise it runs on, as
    /// the simulator's does.
    restarts_clocks: bool,
    /// A leader takes no notice of an answer to an append of an earlier term than its own.
    knows_its_own: bool,
    /// How often one came.
    late: u64,
    now: u64,
    order: u64,
    queue: BTreeMap<(u64, u64), Event>,
    servers: BTreeMap<u64, Server>,
    dice: Dice,
    /// Votes and what asks for them are held often, and for long.
    holds: bool,
    cuts: BTreeMap<u64, BTreeSet<(u64, u64)>>,
    next_cut: u64,
    quiet: Option<u64>,
    recovered: Option<u64>,
    /// How long the run goes on once every fault is over.
    patience: u64,
    /// Pre-votes refused once every fault is over: by a server that may not stand and still has
    /// the name of a leader, and by the others.
    refused: (u64, u64),
    /// Each entry's term and hash, with the term in which the first server knew it committed.
    committed: BTreeMap<Index, (Term, u64, Term)>,
    last_committed: Index,
    promises: BTreeMap<u64, Vec<Promise>>,
    handed_over: BTreeSet<(u64, Term)>,
    elected: Term,
    leaders: BTreeMap<Term, u64>,
    reads: BTreeMap<u64, Index>,
    next_read: u64,
    starts: u64,
    seed: u64,
    tally: Tally,
    wrong: BTreeMap<&'static str, String>,
}

fn ids(set: &[u64]) -> Vec<ServerId> {
    set.iter().copied().map(ServerId).collect()
}

impl Search {
    fn new(world: World, seed: u64, variants: Variants, forgets: Forgets) -> Self {
        let mut dice = Dice(seed.wrapping_mul(0x5851_f42d_4c95_7f2d) ^ 0x1405_7b7e_f767_814f);
        let config = RaftConfig {
            variants,
            // The guard trusts soon, so a lease holds soon after an election, and what comes
            // late comes under a lease.
            guard_window_nanos: 40 * MS,
            snapshot_threshold: if world.compacts { 12 } else { 1 << 40 },
            ..RaftConfig::default()
        };
        let mut servers = BTreeMap::new();
        for &id in world.all {
            let offset = dice.between(1, 1_000_000 * MS);
            let ppm = i64::try_from(dice.below(901)).expect("small") - 450;
            let disk = Disk {
                exists: !world.born,
                incarnation: 1,
                ..Disk::default()
            };
            servers.insert(
                id,
                Server {
                    disk,
                    core: None,
                    began: 0,
                    offset,
                    ppm,
                    process: 1,
                    writing: None,
                    stalls: 0,
                    held: VecDeque::new(),
                },
            );
        }
        let floor = if world.born { 10 } else { 0 };
        let holds = seed % 3 == 0;
        Self {
            world,
            config,
            forgets,
            restarts_clocks: false,
            knows_its_own: false,
            late: 0,
            now: 0,
            order: 0,
            queue: BTreeMap::new(),
            servers,
            dice,
            holds,
            cuts: BTreeMap::new(),
            next_cut: 0,
            quiet: None,
            recovered: None,
            patience: 6_000 * MS,
            refused: (0, 0),
            committed: BTreeMap::new(),
            last_committed: floor,
            promises: BTreeMap::new(),
            handed_over: BTreeSet::new(),
            elected: 0,
            leaders: BTreeMap::new(),
            reads: BTreeMap::new(),
            next_read: 0,
            starts: 0,
            seed,
            tally: Tally::default(),
            wrong: BTreeMap::new(),
        }
    }

    fn at(&mut self, at: u64, event: Event) {
        self.order += 1;
        self.queue.insert((at.max(self.now), self.order), event);
    }

    fn say(&mut self, kind: &'static str, what: String) {
        let now = self.now;
        self.wrong
            .entry(kind)
            .or_insert_with(|| format!("at {} us: {what}", now / 1_000));
    }

    fn server(&mut self, id: u64) -> &mut Server {
        self.servers.get_mut(&id).expect("a server")
    }

    fn initial(&self, id: u64) -> Configuration {
        if self.world.voters.contains(&id) {
            Configuration::of(&ids(self.world.voters))
        } else {
            Configuration::default()
        }
    }

    /// A process starts on what its disk holds.
    fn start(&mut self, id: u64, never_ran: bool) {
        if self.servers[&id].core.is_some() || !self.servers[&id].disk.exists {
            return;
        }
        self.starts += 1;
        let seed = self.seed.wrapping_mul(1_000_003) ^ (id << 48) ^ self.starts.wrapping_mul(7919);
        let core = self.make(id, seed);
        let core = if never_ran {
            core.promised_nothing()
        } else {
            core
        };
        let now = self.now;
        let restarts_clocks = self.restarts_clocks;
        let server = self.server(id);
        if restarts_clocks && server.process > 1 {
            (server.began, server.offset) = (now, MS);
        }
        server.core = Some(core);
        let (applied, process, tick) = (server.disk.applied, server.process, server.tick());
        self.step(id, Input::Applied(applied));
        self.at(now + tick, Event::Tick { id, process });
    }

    fn make(&self, id: u64, seed: u64) -> Raft {
        let disk = &self.servers[&id].disk;
        let (index, term, config) = match &disk.record {
            Some((index, term, config)) => (*index, *term, Some(config.clone())),
            None => (0, 0, None),
        };
        let log: Vec<Entry> = disk
            .log
            .iter()
            .filter(|entry| entry.index > index)
            .cloned()
            .collect();
        Raft::restore_compacted(
            ServerId(id),
            self.initial(id),
            self.config.clone(),
            seed,
            disk.term,
            disk.vote,
            index,
            term,
            config,
            log,
            false,
        )
    }

    fn crash(&mut self, id: u64, down: u64) {
        if self.servers[&id].core.is_none() {
            return;
        }
        let durable = self.dice.chance(500);
        let server = self.server(id);
        let writing = server.writing.take();
        server.core = None;
        server.held.clear();
        server.stalls = 0;
        server.process += 1;
        if let (true, Some((persist, _))) = (durable, writing) {
            self.write(id, persist);
        }
        if down < 30 * MS {
            self.tally.quick_starts += 1;
        } else {
            self.tally.slow_starts += 1;
        }
        let at = self.now + down;
        self.at(at, Event::Start { id });
    }

    fn write(&mut self, id: u64, persist: Persist) {
        let disk = &mut self.server(id).disk;
        disk.term = persist.term;
        disk.vote = persist.vote;
        if let Some(from) = persist.truncate_from {
            disk.log.retain(|entry| entry.index < from);
        }
        disk.log.extend(persist.append);
        if let Some(through) = persist.compact_to {
            disk.log.retain(|entry| entry.index > through);
        }
    }

    fn step(&mut self, id: u64, input: Input) {
        let append = match &input {
            Input::Message {
                from,
                message: Message::AppendEntries { term, sent, .. },
                ..
            } => Some((*from, *term, *sent)),
            _ => None,
        };
        let core = self.server(id).core.as_mut().expect("it runs");
        let before = (core.role(), core.term());
        let outputs = core.step(input);
        let after = (core.role(), core.term());
        let heard = append.filter(|(from, term, _)| {
            after == (Role::Follower, *term) && core.leader() == Some(*from)
        });
        for output in &outputs {
            match output {
                Output::Send {
                    message: Message::TimeoutNow { term },
                    ..
                } => {
                    self.handed_over.insert((id, *term));
                }
                Output::Trace(TraceEvent::RaftVote {
                    term,
                    candidate,
                    granted: true,
                    pre: false,
                    ..
                }) => self.is_for(id, *candidate, *term),
                Output::Trace(TraceEvent::RaftTerm { term, role, .. }) if *role == "candidate" => {
                    self.is_for(id, id, *term);
                }
                Output::Trace(TraceEvent::RaftVote {
                    granted: false,
                    pre: true,
                    ..
                }) if self.quiet.is_some() => {
                    let core = self.servers[&id].core.as_ref().expect("it runs");
                    if core.leader().is_some() && !core.membership().is_voter(ServerId(id)) {
                        self.refused.0 += 1;
                    } else {
                        self.refused.1 += 1;
                    }
                }
                _ => {}
            }
        }
        if let Some((leader, term, sent)) = heard {
            self.tally.promises += 1;
            let made = self.promises.entry(id).or_default();
            if made.len() > 8 {
                made.remove(0);
            }
            made.push(Promise {
                leader: leader.0,
                term,
                until: sent + SPAN,
            });
        }
        if after.0 == Role::Leader && before != after {
            self.elect(id);
        }
        self.carry_out(id, outputs.into());
    }

    /// `id` stands or votes for `candidate` in `term`. No leader of an earlier term may still
    /// count on it, unless it has handed over.
    fn is_for(&mut self, id: u64, candidate: u64, term: Term) {
        let broken = self.promises.get(&id).and_then(|made| {
            made.iter().copied().find(|promise| {
                let leader = &self.servers[&promise.leader];
                promise.term < term
                    && !self.handed_over.contains(&(promise.leader, promise.term))
                    // One elected since then has ended the lease, or its own election was wrong.
                    && self.leaders.range(promise.term + 1..term).next().is_none()
                    && leader.clock(self.now) < promise.until
                    && leader.core.as_ref().is_some_and(|core| {
                        core.role() == Role::Leader && core.term() == promise.term
                    })
            })
        });
        if let Some(promise) = broken {
            let left = (promise.until - self.servers[&promise.leader].clock(self.now)) / 1_000;
            self.say(
                "a broken promise",
                format!(
                    "{id} is for {candidate} in term {term}, and {} of term {} counts on it for {left} us more",
                    promise.leader, promise.term
                ),
            );
        }
    }

    fn elect(&mut self, id: u64) {
        self.tally.elections += 1;
        let core = self.servers[&id].core.as_ref().expect("it runs");
        let term = core.term();
        let (floor, _) = core.snapshot();
        let lacks = self
            .committed
            .iter()
            .find(|&(&index, &(of, _, by))| {
                by < term && index > floor && core.term_at(index) != Some(of)
            })
            .map(|(&index, &(of, _, _))| (index, of));
        if let Some((index, of)) = lacks {
            self.say(
                "leader completeness",
                format!("{id} leads term {term} without entry {index} of term {of}"),
            );
        }
        if let Some(other) = self.leaders.insert(term, id)
            && other != id
        {
            self.say("two leaders", format!("{other} and {id} lead term {term}"));
        }
        self.elected = self.elected.max(term);
    }

    fn carry_out(&mut self, id: u64, mut outputs: VecDeque<Output>) {
        while let Some(output) = outputs.pop_front() {
            match output {
                Output::Persist(persist) => {
                    let takes = if self.quiet.is_some() {
                        self.dice.below(2) * self.dice.below(MS)
                    } else {
                        match self.dice.below(20) {
                            0..=11 => 0,
                            12..=16 => self.dice.between(1, 2 * MS),
                            17..=18 => self.dice.between(2 * MS, 15 * MS),
                            _ => self.dice.between(15 * MS, 90 * MS),
                        }
                    };
                    if takes == 0 {
                        self.write(id, persist);
                        continue;
                    }
                    let at = self.now + takes;
                    let server = self.server(id);
                    server.writing = Some((persist, outputs));
                    let process = server.process;
                    self.at(at, Event::Written { id, process });
                    return;
                }
                Output::Send { to, message } => self.send(id, to.0, message),
                Output::Apply { through } => {
                    self.commits(id, through);
                    let at = self.now + self.dice.below(2 * MS);
                    let process = self.servers[&id].process;
                    self.at(
                        at,
                        Event::For {
                            id,
                            process,
                            what: What::Applied(through),
                        },
                    );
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
                    let floor = self.reads.remove(&read).expect("it was asked");
                    if index < floor {
                        self.say(
                            if lease {
                                "stale read by a lease"
                            } else {
                                "stale read by a round"
                            },
                            format!("{id} serves read {read} at {index}, {floor} was committed"),
                        );
                    }
                }
                Output::ReadDropped { id: read } => {
                    self.reads.remove(&read);
                }
                Output::Rejected { .. } => {}
                Output::Trace(event) => match event {
                    TraceEvent::RaftTransfer { .. } => self.tally.hand_overs += 1,
                    TraceEvent::RaftChangeAccepted { .. } => self.tally.changes += 1,
                    _ => {}
                },
                Output::Snapshot(SnapshotAction::Install { to, index, term }) => {
                    self.stream(id, to.0, index, term);
                }
                Output::Snapshot(_) => {
                    let at = self.now + self.dice.below(8 * MS);
                    let process = self.servers[&id].process;
                    self.at(
                        at,
                        Event::For {
                            id,
                            process,
                            what: What::Taken,
                        },
                    );
                }
            }
        }
    }

    fn commits(&mut self, id: u64, through: Index) {
        let core = self.servers[&id].core.as_ref().expect("it runs");
        let by = core.term();
        let of = |entry: &Entry| (entry.term, entry.payload.hash());
        let mut fresh = Vec::new();
        let mut differs = None;
        if through <= self.last_committed {
            if let (Some(entry), Some(known)) = (core.entry(through), self.committed.get(&through))
                && of(entry) != (known.0, known.1)
            {
                differs = Some(through);
            }
        } else {
            for index in self.last_committed + 1..=through {
                if let Some(entry) = core.entry(index) {
                    fresh.push((index, of(entry), entry.payload.clone()));
                }
            }
        }
        if let Some(index) = differs {
            self.say("two entries", format!("{id} commits another entry {index}"));
        }
        for (index, what, payload) in fresh {
            self.committed.insert(index, (what.0, what.1, by));
            self.tally.commits += 1;
            if let (Some(quiet), Payload::Command(bytes)) = (self.quiet, payload)
                && let Ok(asked) = <[u8; 8]>::try_from(&bytes[..])
                && u64::from_le_bytes(asked) >= quiet
            {
                let took = self.now - quiet;
                self.recovered.get_or_insert(took);
            }
        }
        self.last_committed = self.last_committed.max(through);
    }

    fn blocked(&self, from: u64, to: u64) -> bool {
        self.cuts.values().any(|cut| cut.contains(&(from, to)))
    }

    fn delay(&mut self, message: &Message) -> u64 {
        if self.quiet.is_some() {
            return if self.dice.chance(700) {
                MS
            } else {
                self.dice.between(MS, 5 * MS)
            };
        }
        let about_votes = !matches!(
            message,
            Message::AppendEntries { .. } | Message::AppendEntriesResponse { .. }
        );
        let holds = self.holds;
        let dice = &mut self.dice;
        let at = if about_votes && dice.chance(if holds { 350 } else { 120 }) {
            dice.between(if holds { 940 } else { 960 }, 999)
        } else {
            dice.below(1_000)
        };
        if holds && about_votes && at >= 980 {
            return dice.between(100 * MS, 1_200 * MS);
        }
        match at {
            0..=699 => MS,
            700..=939 => dice.between(MS, 5 * MS),
            940..=969 => dice.between(5 * MS, 60 * MS),
            970..=989 => dice.between(60 * MS, 400 * MS),
            _ => dice.between(400 * MS, 1_800 * MS),
        }
    }

    fn send(&mut self, from: u64, to: u64, mut message: Message) {
        let now = self.now;
        let server = &self.servers[&from];
        let (clock, own) = (server.clock(now), server.disk.incarnation);
        match &mut message {
            Message::AppendEntries { sent, .. } => *sent = clock,
            Message::AppendEntriesResponse {
                local, incarnation, ..
            } => {
                *local = clock;
                *incarnation = own;
            }
            Message::RequestVote { transfer: true, .. } => self.tally.marked += 1,
            _ => {}
        }
        if !self.servers.contains_key(&to) {
            return;
        }
        let mut copies = 1;
        let mut more = 0;
        if self.blocked(from, to) {
            if !self.dice.chance(200) {
                return;
            }
            more = self.dice.between(20 * MS, 300 * MS);
        } else if self.quiet.is_none() {
            if self.dice.chance(10) {
                return;
            }
            if self.dice.chance(20) {
                copies = 2;
            }
        }
        for _ in 0..copies {
            let at = now + more + self.delay(&message);
            self.at(
                at,
                Event::Arrives {
                    from,
                    to,
                    message: message.clone(),
                },
            );
        }
    }

    /// The leader's snapshot goes to `to`, in some time. The heartbeats go on beside it.
    fn stream(&mut self, leader: u64, to: u64, index: Index, _term: Term) {
        let server = &self.servers[&leader];
        let process = server.process;
        let term = server.core.as_ref().expect("it runs").term();
        let record = server.disk.record.clone();
        let whole = record.filter(|record| record.0 == index);
        let lost = self.blocked(leader, to) || (self.quiet.is_none() && self.dice.chance(100));
        match whole {
            Some(record) if !lost => {
                let at = self.now + self.dice.between(3 * MS, 50 * MS);
                self.at(
                    at,
                    Event::Switch {
                        leader,
                        process,
                        to,
                        term,
                        record,
                    },
                );
            }
            _ => self.fails(leader, process, to),
        }
    }

    fn fails(&mut self, leader: u64, process: u64, to: u64) {
        let at = self.now + self.dice.between(30 * MS, 200 * MS);
        self.at(
            at,
            Event::For {
                id: leader,
                process,
                what: What::InstallFailed { to },
            },
        );
    }

    /// The follower switches to the snapshot, and its replica is made anew in the same process.
    fn switch(
        &mut self,
        leader: u64,
        process: u64,
        to: u64,
        term: Term,
        record: (Index, Term, Configuration),
    ) {
        if self.servers[&to].core.is_none() {
            self.fails(leader, process, to);
            return;
        }
        if self.servers[&to].busy() {
            let at = self.now + 3 * MS;
            self.at(
                at,
                Event::Switch {
                    leader,
                    process,
                    to,
                    term,
                    record,
                },
            );
            return;
        }
        let core = self.servers[&to].core.as_ref().expect("it runs");
        if core.term() != term {
            self.fails(leader, process, to);
            return;
        }
        let index = record.0;
        if core.applied() < index {
            let tail: Vec<Entry> = if core.term_at(index) == Some(record.1) {
                (index + 1..=core.last_index())
                    .filter_map(|index| core.entry(index).cloned())
                    .collect()
            } else {
                Vec::new()
            };
            let vote = core.vote();
            self.tally.installs += 1;
            self.starts += 1;
            let seed =
                self.seed.wrapping_mul(1_000_003) ^ (to << 48) ^ self.starts.wrapping_mul(104_729);
            let another = self.dice.chance(500);
            {
                let disk = &mut self.server(to).disk;
                disk.term = term;
                disk.vote = vote;
                disk.record = Some(record);
                disk.log = tail;
                disk.applied = index;
                if another {
                    disk.incarnation += 1;
                }
            }
            let made = self.make(to, seed);
            let made = if self.forgets == Forgets::AtInstall {
                made.promised_nothing()
            } else {
                made
            };
            self.server(to).core = Some(made);
            self.step(to, Input::Applied(index));
        }
        let incarnation = self.servers[&to].disk.incarnation;
        if self.blocked(to, leader) {
            self.fails(leader, process, to);
            return;
        }
        let at = self.now + self.dice.between(MS, 5 * MS);
        self.at(
            at,
            Event::For {
                id: leader,
                process,
                what: What::Installed {
                    to,
                    index,
                    incarnation,
                },
            },
        );
    }

    fn take(&mut self, id: u64, what: What) {
        let now = self.now;
        let clock = self.servers[&id].clock(now);
        match what {
            What::Tick => self.step(id, Input::Tick),
            What::Message { from, message } => {
                let core = self.servers[&id].core.as_ref().expect("it runs");
                let answer = matches!(
                    message,
                    Message::RequestVoteResponse { .. } | Message::AppendEntriesResponse { .. }
                );
                if answer && message.term() > core.term() && core.role() == Role::Follower {
                    self.tally.late_answers += 1;
                }
                // Only the answer to an append of an earlier term has no hint.
                let of_another_office = matches!(
                    message,
                    Message::AppendEntriesResponse {
                        success: false,
                        hint: 0,
                        ..
                    }
                ) && core.role() == Role::Leader
                    && message.term() == core.term();
                if of_another_office {
                    self.late += 1;
                    if self.knows_its_own {
                        return;
                    }
                }
                self.step(
                    id,
                    Input::Message {
                        from: ServerId(from),
                        message,
                        now: clock,
                    },
                );
            }
            What::Applied(through) => {
                let disk = &mut self.server(id).disk;
                disk.applied = disk.applied.max(through);
                self.step(id, Input::Applied(through));
            }
            What::Taken => {
                let core = self.servers[&id].core.as_ref().expect("it runs");
                let index = core.applied();
                match core.term_at(index) {
                    Some(term) if index > 0 => {
                        let config = core.applied_membership();
                        let disk = &mut self.server(id).disk;
                        if disk.record.as_ref().is_none_or(|record| record.0 < index) {
                            disk.record = Some((index, term, config));
                        }
                        self.step(id, Input::SnapshotTaken { index, term });
                    }
                    _ => self.step(
                        id,
                        Input::SnapshotFailed {
                            to: ServerId(id),
                            retake: true,
                        },
                    ),
                }
            }
            What::Read(read) => self.step(
                id,
                Input::Read {
                    id: read,
                    now: clock,
                },
            ),
            What::Propose => {
                let command = Bytes::copy_from_slice(&now.to_le_bytes());
                self.step(id, Input::Propose(command));
            }
            What::Transfer(to) => self.step(id, Input::Transfer(ServerId(to))),
            What::Change(set) => self.step(id, Input::Change(ids(&set))),
            What::Campaign => self.step(id, Input::Campaign),
            What::Installed {
                to,
                index,
                incarnation,
            } => self.step(
                id,
                Input::SnapshotInstalled {
                    to: ServerId(to),
                    index,
                    incarnation,
                },
            ),
            What::InstallFailed { to } => self.step(
                id,
                Input::SnapshotFailed {
                    to: ServerId(to),
                    retake: false,
                },
            ),
        }
    }

    fn offer(&mut self, id: u64, process: u64, what: What) {
        let server = self.server(id);
        if server.core.is_none() || (process != ANY && process != server.process) {
            return;
        }
        if server.busy() {
            server.held.push_back(what);
        } else {
            self.take(id, what);
        }
    }

    /// What waited goes on, in its order. A read may be among it, so the leases are looked at
    /// before each.
    fn go_on(&mut self, id: u64) {
        loop {
            self.look();
            let server = self.server(id);
            if server.core.is_none() || server.busy() {
                return;
            }
            let Some(what) = server.held.pop_front() else {
                return;
            };
            self.take(id, what);
        }
    }

    /// No lease may hold once another leader has been elected in a later term.
    fn look(&mut self) {
        let mut found = Vec::new();
        for (id, server) in &self.servers {
            let Some(core) = &server.core else { continue };
            if server.busy() || core.role() != Role::Leader {
                continue;
            }
            if core.lease_holds(server.clock(self.now)) {
                self.tally.leases_seen += 1;
                if core.term() < self.elected {
                    found.push((*id, core.term(), core.commit()));
                }
            }
        }
        for (id, term, commit) in found {
            let (elected, last) = (self.elected, self.last_committed);
            self.say(
                "a lease after a later election",
                format!("{id} of term {term} has a lease, and term {elected} has a leader"),
            );
            if commit < last {
                self.say(
                    "a stale lease",
                    format!("{id} of term {term} is at commit {commit}, and {last} is committed"),
                );
            }
        }
    }

    fn leader(&self) -> Option<u64> {
        self.servers
            .iter()
            .filter_map(|(id, server)| {
                let core = server.core.as_ref()?;
                (core.role() == Role::Leader).then_some((core.term(), *id))
            })
            .max()
            .map(|(_, id)| id)
    }

    /// A server that may stand and whose log is as good as those of a majority.
    fn who_can_win(&self) -> Option<u64> {
        let last = |core: &Raft| {
            let index = core.last_index();
            (core.term_at(index).unwrap_or(core.snapshot().1), index)
        };
        let up = || {
            self.servers
                .iter()
                .filter_map(|(id, server)| server.core.as_ref().map(|core| (*id, core)))
        };
        up().find(|(id, core)| {
            let voters: Vec<ServerId> = up()
                .filter(|(_, other)| last(other) <= last(core))
                .map(|(other, _)| ServerId(other))
                .collect();
            core.membership().is_voter(ServerId(*id)) && core.membership().has_majority(&voters)
        })
        .map(|(id, _)| id)
    }

    fn who(&self, who: Who) -> Option<u64> {
        let leader = self.leader();
        match who {
            Who::Leader => leader,
            Who::Nth(n) => Some(self.world.all[(n % self.world.all.len() as u64) as usize]),
            Who::Follower(n) => {
                let others: Vec<u64> = self
                    .world
                    .all
                    .iter()
                    .copied()
                    .filter(|id| Some(*id) != leader)
                    .collect();
                Some(others[(n % others.len() as u64) as usize])
            }
        }
    }

    fn cut(&mut self, pairs: BTreeSet<(u64, u64)>, lasts: u64) {
        if self.quiet.is_some() {
            return;
        }
        let cut = self.next_cut;
        self.next_cut += 1;
        self.cuts.insert(cut, pairs);
        let at = self.now + lasts;
        self.at(at, Event::Heal { cut });
    }

    fn cut_off(&mut self, id: u64, lasts: u64) {
        let mut pairs = BTreeSet::new();
        for &other in self.world.all {
            if other != id {
                pairs.insert((id, other));
                pairs.insert((other, id));
            }
        }
        self.cut(pairs, lasts);
    }

    fn fault(&mut self, fault: Fault) {
        if self.quiet.is_some() {
            return;
        }
        let now = self.now;
        match fault {
            Fault::Crash { who, down } => {
                if let Some(id) = self.who(who) {
                    self.crash(id, down);
                }
            }
            Fault::Stall { who, lasts } => {
                if let Some(id) = self.who(who)
                    && self.servers[&id].core.is_some()
                {
                    let server = self.server(id);
                    server.stalls += 1;
                    let process = server.process;
                    self.at(now + lasts, Event::Goes { id, process });
                }
            }
            Fault::CutOff { who, lasts } => {
                if let Some(id) = self.who(who) {
                    self.cut_off(id, lasts);
                }
            }
            Fault::CutPair { a, b, lasts, both } => {
                if let (Some(a), Some(b)) = (self.who(a), self.who(b)) {
                    let mut pairs = BTreeSet::from([(a, b)]);
                    if both {
                        pairs.insert((b, a));
                    }
                    self.cut(pairs, lasts);
                }
            }
            Fault::HandOver {
                to,
                again,
                cut_leader,
                cut_target,
            } => {
                let Some(leader) = self.leader() else { return };
                let Some(to) = self.who(Who::Follower(to)) else {
                    return;
                };
                let process = self.servers[&leader].process;
                self.at(
                    now,
                    Event::For {
                        id: leader,
                        process,
                        what: What::Transfer(to),
                    },
                );
                if let Some((after, other)) = again
                    && let Some(other) = self.who(Who::Follower(other))
                {
                    self.at(
                        now + after,
                        Event::For {
                            id: leader,
                            process,
                            what: What::Transfer(other),
                        },
                    );
                }
                if let Some((after, lasts)) = cut_leader {
                    self.at(now + after, Event::CutOff { id: leader, lasts });
                }
                if let Some((after, lasts)) = cut_target {
                    self.at(now + after, Event::CutOff { id: to, lasts });
                }
            }
            Fault::Change { set } => {
                if let Some(leader) = self.leader() {
                    let process = self.servers[&leader].process;
                    self.at(
                        now,
                        Event::For {
                            id: leader,
                            process,
                            what: What::Change(set),
                        },
                    );
                }
            }
        }
    }

    fn handle(&mut self, event: Event) {
        let now = self.now;
        match event {
            Event::For { id, process, what } => self.offer(id, process, what),
            Event::Tick { id, process } => {
                if self.servers[&id].core.is_none() || self.servers[&id].process != process {
                    return;
                }
                let tick = self.servers[&id].tick();
                self.at(now + tick, Event::Tick { id, process });
                self.offer(id, process, What::Tick);
            }
            Event::Arrives { from, to, message } => {
                if self.blocked(from, to) && self.dice.chance(500) {
                    return;
                }
                self.offer(to, ANY, What::Message { from, message });
            }
            Event::Written { id, process } => {
                if self.servers[&id].process != process {
                    return;
                }
                if let Some((persist, outputs)) = self.server(id).writing.take() {
                    self.write(id, persist);
                    self.carry_out(id, outputs);
                }
                self.go_on(id);
            }
            Event::Goes { id, process } => {
                if self.servers[&id].process != process {
                    return;
                }
                let server = self.server(id);
                server.stalls = server.stalls.saturating_sub(1);
                self.go_on(id);
            }
            Event::Start { id } => self.start(id, false),
            Event::Born { id, hurried } => {
                let config = Configuration::of(&ids(self.world.voters));
                let server = self.server(id);
                server.disk = Disk {
                    exists: true,
                    term: 1,
                    vote: None,
                    record: Some((10, 1, config)),
                    log: Vec::new(),
                    applied: 10,
                    incarnation: 1,
                };
                self.start(id, true);
                if hurried {
                    let process = self.servers[&id].process;
                    self.at(
                        now,
                        Event::For {
                            id,
                            process,
                            what: What::Campaign,
                        },
                    );
                }
            }
            Event::Switch {
                leader,
                process,
                to,
                term,
                record,
            } => self.switch(leader, process, to, term, record),
            Event::Heal { cut } => {
                self.cuts.remove(&cut);
            }
            Event::CutOff { id, lasts } => self.cut_off(id, lasts),
            Event::Fault(fault) => self.fault(fault),
            Event::Down { id, down } => self.crash(id, down),
            Event::Clients => {
                let leading: Vec<(u64, u64)> = self
                    .servers
                    .iter()
                    .filter(|(_, server)| {
                        server
                            .core
                            .as_ref()
                            .is_some_and(|core| core.role() == Role::Leader)
                    })
                    .map(|(id, server)| (*id, server.process))
                    .collect();
                for (id, process) in leading {
                    self.next_read += 1;
                    let read = self.next_read;
                    self.reads.insert(read, self.last_committed);
                    self.offer(id, process, What::Read(read));
                    if self.dice.chance(500) {
                        self.offer(id, process, What::Propose);
                    }
                }
                let after = self.dice.between(3 * MS, 9 * MS);
                self.at(now + after, Event::Clients);
            }
            Event::Quiet => {
                self.quiet = Some(now);
                self.cuts.clear();
                for &id in self.world.all {
                    self.server(id).stalls = 0;
                    if self.servers[&id].core.is_none() {
                        self.start(id, false);
                    } else {
                        self.go_on(id);
                    }
                }
            }
        }
    }

    /// The faults, drawn before the run so that two kinds of cores meet the same ones.
    fn plan(&mut self, from: u64, to: u64) {
        let mut dice = Dice(self.seed ^ 0x0dd0_15ea_5e00_0215);
        let mut at = from;
        let quick = |dice: &mut Dice| {
            if dice.chance(650) {
                dice.between(MS / 10, 20 * MS)
            } else {
                dice.between(20 * MS, 350 * MS)
            }
        };
        loop {
            at += dice.between(2 * MS, 220 * MS);
            if at >= to {
                break;
            }
            let lasts = dice.between(30 * MS, 260 * MS);
            let who = match dice.below(3) {
                0 => Who::Leader,
                1 => Who::Follower(dice.below(8)),
                _ => Who::Nth(dice.below(8)),
            };
            let kind = dice.below(if self.world.all.len() > self.world.voters.len() {
                14
            } else {
                12
            });
            match kind {
                0 | 1 => {
                    let down = quick(&mut dice);
                    self.at(at, Event::Fault(Fault::Crash { who, down }));
                }
                2 => {
                    let lasts = dice.between(MS, 130 * MS);
                    self.at(at, Event::Fault(Fault::Stall { who, lasts }));
                }
                3 => self.at(at, Event::Fault(Fault::CutOff { who, lasts })),
                4 => {
                    let (a, b) = (Who::Nth(dice.below(8)), Who::Nth(dice.below(8)));
                    let both = dice.chance(500);
                    self.at(at, Event::Fault(Fault::CutPair { a, b, lasts, both }));
                }
                5..=7 => {
                    let again = dice
                        .chance(150)
                        .then(|| (dice.between(0, 40 * MS), dice.below(8)));
                    let cut_leader = dice
                        .chance(450)
                        .then(|| (dice.between(MS / 2, 14 * MS), lasts));
                    let cut_target = (cut_leader.is_none() && dice.chance(500))
                        .then(|| (dice.between(MS / 2, 14 * MS), lasts));
                    let to = dice.below(8);
                    self.at(
                        at,
                        Event::Fault(Fault::HandOver {
                            to,
                            again,
                            cut_leader,
                            cut_target,
                        }),
                    );
                }
                8..=10 => {
                    // One follower hears the leader no more, another one starts again, and then
                    // nobody hears the leader.
                    let (one, other) = (dice.below(8), dice.below(8));
                    self.at(
                        at,
                        Event::Fault(Fault::CutPair {
                            a: Who::Leader,
                            b: Who::Follower(one),
                            lasts: lasts + 60 * MS,
                            both: true,
                        }),
                    );
                    let then = at + dice.between(60 * MS, 230 * MS);
                    let down = dice.between(MS / 10, 12 * MS);
                    self.at(
                        then,
                        Event::Fault(Fault::Crash {
                            who: Who::Follower(other),
                            down,
                        }),
                    );
                    self.at(
                        then + dice.below(8 * MS),
                        Event::Fault(Fault::CutOff {
                            who: Who::Leader,
                            lasts,
                        }),
                    );
                    at = then;
                }
                11 => {
                    // The server that is asked is cut off as it stands, and the leader ends.
                    let to = dice.below(8);
                    let cut = dice.between(MS / 2, 9 * MS);
                    self.at(
                        at,
                        Event::Fault(Fault::HandOver {
                            to,
                            again: None,
                            cut_leader: None,
                            cut_target: Some((cut, lasts)),
                        }),
                    );
                    at += dice.between(MS, 200 * MS);
                    let down = quick(&mut dice);
                    self.at(
                        at,
                        Event::Fault(Fault::Crash {
                            who: Who::Leader,
                            down,
                        }),
                    );
                }
                _ => {
                    let size = dice.between(1, 4);
                    let mut set = BTreeSet::new();
                    for _ in 0..size + 1 {
                        set.insert(self.world.all[dice.below(5) as usize]);
                    }
                    self.at(
                        at,
                        Event::Fault(Fault::Change {
                            set: set.into_iter().collect(),
                        }),
                    );
                }
            }
        }
    }

    fn run(mut self) -> Outcome {
        let mut begins = Dice(self.seed ^ 0xbeef);
        let warm = if self.world.born { 0 } else { 350 * MS };
        if self.world.born {
            let hurried = 1 + begins.below(3);
            for &id in self.world.all {
                let at = begins.between(0, 250 * MS);
                self.at(
                    at,
                    Event::Born {
                        id,
                        hurried: id == hurried,
                    },
                );
            }
        } else {
            for &id in self.world.all {
                self.at(0, Event::Start { id });
            }
        }
        let quiet = warm + begins.between(900 * MS, 2_200 * MS);
        self.plan(warm, quiet);
        self.at(quiet, Event::Quiet);
        self.at(MS, Event::Clients);
        let end = quiet + self.patience;
        while let Some(((at, _), event)) = self.queue.pop_first() {
            if at > end {
                break;
            }
            self.now = at;
            self.handle(event);
            self.look();
            if self
                .recovered
                .is_some_and(|took| self.now > quiet + took + 30 * MS)
            {
                break;
            }
        }
        if self.recovered.is_none() {
            let roles: Vec<String> = self
                .servers
                .iter()
                .map(|(id, server)| match &server.core {
                    Some(core) => format!(
                        "{id}: {:?} term {} last {} commit {} of {:?}",
                        core.role(),
                        core.term(),
                        core.last_index(),
                        core.commit(),
                        core.membership()
                    ),
                    None => format!("{id}: down"),
                })
                .collect();
            if self.leader().is_some() {
                self.say("it stands still under a leader", roles.join("; "));
            } else if let Some(able) = self.who_can_win() {
                self.say(
                    "it stands still",
                    format!("{able} can win: {}", roles.join("; ")),
                );
            } else {
                self.tally.nobody_can_win += 1;
            }
        }
        Outcome {
            seed: self.seed,
            wrong: self.wrong,
            recovered: self.recovered,
            refused: self.refused,
            late: self.late,
            tally: self.tally,
        }
    }
}

struct Outcome {
    seed: u64,
    wrong: BTreeMap<&'static str, String>,
    recovered: Option<u64>,
    refused: (u64, u64),
    late: u64,
    tally: Tally,
}

/// So many schedules for each seed of the tier.
fn count(each: u64) -> u64 {
    let seeds = std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|text| text.parse::<u64>().ok())
        .unwrap_or(20);
    seeds * each
}

/// What a sweep saw.
#[derive(Default)]
struct Summary {
    schedules: u64,
    wrong: u64,
    /// Schedules on which a leader got an answer to an append of an earlier term of its own.
    late: u64,
    tally: Tally,
    /// Of each kind of wrong: on how many schedules, and the first with what it says.
    kinds: BTreeMap<&'static str, (u64, u64, String)>,
    /// How many schedules took so many milliseconds to commit again.
    took: BTreeMap<u64, u64>,
}

impl Summary {
    fn take(&mut self, outcome: Outcome) {
        self.schedules += 1;
        self.late += u64::from(outcome.late > 0);
        self.wrong += u64::from(!outcome.wrong.is_empty());
        self.tally.add(&outcome.tally);
        if let Some(took) = outcome.recovered {
            *self.took.entry(took / MS).or_default() += 1;
        }
        for (kind, why) in outcome.wrong {
            self.saw(kind, 1, outcome.seed, why);
        }
    }

    fn saw(&mut self, kind: &'static str, times: u64, seed: u64, why: String) {
        let entry = self
            .kinds
            .entry(kind)
            .or_insert_with(|| (0, u64::MAX, String::new()));
        entry.0 += times;
        if seed < entry.1 {
            entry.1 = seed;
            entry.2 = why;
        }
    }

    fn join(&mut self, other: Summary) {
        self.schedules += other.schedules;
        self.late += other.late;
        self.wrong += other.wrong;
        self.tally.add(&other.tally);
        for (took, times) in other.took {
            *self.took.entry(took).or_default() += times;
        }
        for (kind, (times, seed, why)) in other.kinds {
            self.saw(kind, times, seed, why);
        }
    }

    /// The time within which so many in a thousand commit again.
    fn within(&self, per_mille: u64) -> u64 {
        let all: u64 = self.took.values().sum();
        let mut seen = 0;
        for (took, times) in &self.took {
            seen += times;
            if seen * 1_000 >= all * per_mille {
                return *took;
            }
        }
        0
    }

    fn tell(&self, what: &str, world: World) {
        println!(
            "{what}, {}: {} schedules, {:?}",
            world.name, self.schedules, self.tally
        );
        println!(
            "{what}, {}: commits again after {} ms at the median, {} for nine in ten, {} for 99, {} for 999 in 1,000, {} at most; over a second on {}",
            world.name,
            self.within(500),
            self.within(900),
            self.within(990),
            self.within(999),
            self.within(1_000),
            self.took
                .range(1_000..)
                .map(|(_, times)| times)
                .sum::<u64>()
        );
        for (kind, (times, seed, why)) in &self.kinds {
            println!(
                "{what}, {}: WRONG {kind}: {times}, first on {seed}: {why}",
                world.name
            );
        }
    }
}

fn hands<T: Send>(one: impl Fn(u64, u64) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()) as u64;
    std::thread::scope(|scope| {
        let one = &one;
        let hands: Vec<_> = (0..threads)
            .map(|hand| scope.spawn(move || one(hand, threads)))
            .collect();
        hands
            .into_iter()
            .map(|hand| hand.join().expect("a hand"))
            .collect()
    })
}

fn sweep(world: World, variants: Variants, forgets: Forgets, count: u64) -> Summary {
    sweep_with(world, variants, forgets, count, |_| ())
}

fn sweep_with(
    world: World,
    variants: Variants,
    forgets: Forgets,
    count: u64,
    set: impl Fn(&mut Search) + Sync,
) -> Summary {
    let mut all = Summary::default();
    for part in hands(|hand, threads| {
        let mut part = Summary::default();
        for seed in (0..count).filter(|seed| seed % threads == hand) {
            let mut search = Search::new(world, seed, variants, forgets);
            set(&mut search);
            part.take(search.run());
        }
        part
    }) {
        all.join(part);
    }
    all
}

fn before() -> Variants {
    Variants::of(&[
        Variant::LeaseOutlivesHandOver,
        Variant::HandOverMarkKept,
        Variant::PromiseForgottenAtStart,
        Variant::PromiseForgottenAtAnswer,
    ])
}

/// The correct core on these worlds, and the core as before beside it, for how long each takes
/// to commit again.
fn both(worlds: &[usize]) {
    let mut wrong = 0;
    for &at in worlds {
        let world = WORLDS[at];
        let correct = sweep(world, Variants::correct(), Forgets::Nobody, count(1_500));
        correct.tell("correct", world);
        wrong += correct.wrong;
        let old = sweep(world, before(), Forgets::Nobody, count(300));
        old.tell("as before", world);
    }
    assert_eq!(wrong, 0, "schedules on which the correct core is wrong");
}

#[test]
fn verify_three() {
    both(&[0]);
}

#[test]
fn verify_three_that_compact() {
    both(&[1]);
}

#[test]
fn verify_five() {
    both(&[2]);
}

#[test]
fn verify_two_and_four() {
    both(&[3, 4]);
}

#[test]
fn verify_changes() {
    both(&[5]);
}

#[test]
fn verify_one_that_grows() {
    both(&[8]);
}

#[test]
fn verify_changes_that_compact() {
    both(&[6]);
}

#[test]
fn verify_a_right_half() {
    both(&[7]);
}

/// What the search is worth: each rule taken out alone, and an install whose core forgets.
fn without(variant: Variant, each: u64) {
    let mut wrong = 0;
    for world in WORLDS {
        let saw = sweep(world, variant.into(), Forgets::Nobody, count(each));
        saw.tell(&format!("{variant:?}"), world);
        wrong += saw.wrong;
    }
    assert!(wrong > 0, "the search is blind to {variant:?}");
}

#[test]
fn verify_power_hand_over() {
    without(Variant::LeaseOutlivesHandOver, 100);
}

#[test]
fn verify_power_start() {
    without(Variant::PromiseForgottenAtStart, 100);
}

#[test]
fn verify_power_mark() {
    without(Variant::HandOverMarkKept, 500);
}

#[test]
fn verify_power_answer() {
    without(Variant::PromiseForgottenAtAnswer, 500);
}

#[test]
fn verify_power_install() {
    let mut wrong = 0;
    for at in [1, 6] {
        let saw = sweep(
            WORLDS[at],
            Variants::correct(),
            Forgets::AtInstall,
            count(300),
        );
        saw.tell("an install forgets", WORLDS[at]);
        wrong += saw.wrong;
    }
    assert!(wrong > 0, "the search is blind to an install that forgets");
}

/// Three servers. One is gone for good, and one never stays up for longer than `up`. How many
/// entries are committed in five seconds?
fn looped(seed: u64, variants: Variants, up: u64) -> u64 {
    let mut search = Search::new(WORLDS[0], seed, variants, Forgets::Nobody);
    // Quick messages and quick writes, and no other fault.
    search.quiet = Some(u64::MAX);
    for id in 1..=3 {
        search.at(0, Event::Start { id });
    }
    search.at(MS, Event::Clients);
    let (warm, end) = (600 * MS, 5_600 * MS);
    let mut from = None;
    while let Some(((at, _), event)) = search.queue.pop_first() {
        if at > end {
            break;
        }
        if at >= warm && from.is_none() {
            let Some(leader) = search.leader() else {
                return u64::MAX;
            };
            let other = if leader == 1 { 2 } else { 1 };
            search.now = warm;
            search.at(
                warm,
                Event::Down {
                    id: leader,
                    down: 60_000 * MS,
                },
            );
            let mut then = warm + up;
            while then < end {
                search.at(
                    then,
                    Event::Down {
                        id: other,
                        down: MS,
                    },
                );
                then += up + MS;
            }
            from = Some(search.tally.commits);
        }
        search.now = at;
        search.handle(event);
    }
    from.map_or(u64::MAX, |from| search.tally.commits - from)
}

#[test]
fn verify_a_server_that_does_not_stay_up() {
    for up in [30, 60, 90, 105, 120, 150, 200, 300, 1_000] {
        for (what, variants) in [("before", before()), ("after", Variants::correct())] {
            let mut commits: Vec<u64> = hands(|hand, threads| {
                (0..400)
                    .filter(|seed| seed % threads == hand)
                    .map(|seed| looped(seed, variants, up * MS))
                    .filter(|commits| *commits != u64::MAX)
                    .collect::<Vec<u64>>()
            })
            .concat();
            commits.sort_unstable();
            println!(
                "a server that is up for {up} ms at a time, {what}: of {} schedules {} commit nothing in five seconds; {} entries at the median",
                commits.len(),
                commits.iter().filter(|commits| **commits == 0).count(),
                commits.get(commits.len() / 2).copied().unwrap_or(0)
            );
        }
    }
}

/// Every schedule on which nothing is committed for six seconds although somebody could win,
/// under both cores, and how long each takes when it is given five minutes.
fn still(at: usize) {
    let world = WORLDS[at];
    let mut all = BTreeSet::new();
    let cores = [("correct", Variants::correct()), ("as before", before())];
    for (what, variants) in cores {
        let found = hands(|hand, threads| {
            (0..count(1_500))
                .filter(|seed| seed % threads == hand)
                .filter(|&seed| {
                    let run = Search::new(world, seed, variants, Forgets::Nobody).run();
                    run.wrong
                        .keys()
                        .any(|kind| kind.starts_with("it stands still"))
                })
                .collect::<Vec<u64>>()
        });
        let found: BTreeSet<u64> = found.concat().into_iter().collect();
        println!(
            "STILL {what}, {}: {} of {}: {found:?}",
            world.name,
            found.len(),
            count(1_500)
        );
        all.extend(found);
    }
    for seed in all {
        for (what, variants) in cores {
            let mut search = Search::new(world, seed, variants, Forgets::Nobody);
            search.patience = 300_000 * MS;
            let run = search.run();
            println!(
                "STILL {}, schedule {seed}, {what}: commits again after {:?} ms; pre-votes refused by those that may not stand and keep a leader's name {}, by others {}",
                world.name,
                run.recovered.map(|took| took / MS),
                run.refused.0,
                run.refused.1
            );
        }
    }
}

#[test]
fn verify_still_grows() {
    still(8);
}

#[test]
fn verify_still_changes() {
    still(5);
}

#[test]
fn verify_still_changes_that_compact() {
    still(6);
}

#[test]
fn verify_still_two() {
    still(3);
}

/// The world of two, and what is left of its standstills when a leader takes no notice of an
/// answer to an append of an earlier term.
#[test]
fn verify_two_whose_leader_knows_its_own() {
    let world = WORLDS[3];
    for (what, variants) in [("correct", Variants::correct()), ("as before", before())] {
        let known = sweep_with(world, variants, Forgets::Nobody, count(1_500), |search| {
            search.knows_its_own = true;
        });
        println!(
            "CLOCK {what}, {}: a late answer on {}",
            world.name, known.late
        );
        known.tell(&format!("CLOCK {what}, late answers ignored"), world);
    }
}

/// A server's clock starts with its process.
fn clocks(worlds: &[usize]) {
    for &at in worlds {
        let world = WORLDS[at];
        for (what, variants) in [("correct", Variants::correct()), ("as before", before())] {
            for knows in [false, true] {
                let seen = sweep_with(world, variants, Forgets::Nobody, count(400), |search| {
                    search.restarts_clocks = true;
                    search.knows_its_own = knows;
                });
                println!(
                    "CLOCK {what}, {}, ignored {knows}: a late answer on {} of {}",
                    world.name, seen.late, seen.schedules
                );
                seen.tell(
                    &format!("CLOCK {what}, late answers ignored {knows}"),
                    world,
                );
            }
        }
    }
}

#[test]
fn verify_clocks_of_three() {
    clocks(&[0]);
}

#[test]
fn verify_clocks_of_three_that_compact() {
    clocks(&[1]);
}

#[test]
fn verify_clocks_of_five() {
    clocks(&[2]);
}

#[test]
fn verify_clocks_of_changes() {
    clocks(&[5]);
}

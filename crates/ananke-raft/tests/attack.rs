//! Trial only. A second set of random schedules over the real cores, written apart from
//! `sim/cores.rs`. The servers here take snapshots, compact their logs, stream checkpoints,
//! apply late, crash before and after a batch, run without a store while they are re-seeded,
//! and answer as a placeholder does.

use std::collections::{BTreeMap, VecDeque};

use ananke_env::{ApplyEffect, NodeId, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
};
use ananke_raft::invariants::{self, Checker, Traced};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

const RANGE: u64 = ananke_raft::node::SINGLE_GROUP;
const TICK: u64 = 10_000_000;
const WINDOW: u64 = 10;

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().copied().map(ServerId).collect()
}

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

    fn at(&mut self, length: usize) -> usize {
        (self.roll() % length as u64) as usize
    }

    fn one_of(&mut self, of: &[u64]) -> Option<u64> {
        if of.is_empty() {
            None
        } else {
            let at = self.at(of.len());
            Some(of[at])
        }
    }

    fn some(&mut self, of: &[u64], least: usize) -> Vec<u64> {
        loop {
            let mut some = Vec::new();
            for &id in of {
                if self.one_in(2) {
                    some.push(id);
                }
            }
            if some.len() >= least {
                return some;
            }
        }
    }

    fn pick(&mut self, of: &[u64], n: usize) -> Vec<u64> {
        let mut left = of.to_vec();
        while left.len() > n {
            let at = self.at(left.len());
            left.remove(at);
        }
        left
    }
}

/// A checkpoint: the state at an index.
#[derive(Clone, Debug)]
struct Image {
    index: Index,
    term: Term,
    config: Configuration,
    state: Vec<(Term, u64)>,
}

/// What the store's snapshot key holds.
#[derive(Clone, Debug)]
struct Record {
    index: Index,
    term: Term,
    config: Configuration,
    taken: bool,
}

#[derive(Clone, Debug)]
struct Disk {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
    applied: Index,
    state: Vec<(Term, u64)>,
    config: Configuration,
    record: Option<Record>,
    checkpoint: Option<Image>,
    quarantined: bool,
    settled: bool,
    incarnation: u64,
    initial: Vec<u64>,
}

impl Disk {
    fn fresh(initial: &[u64], incarnation: u64) -> Self {
        Self {
            term: 0,
            vote: None,
            log: Vec::new(),
            applied: 0,
            state: Vec::new(),
            config: Configuration::of(&ids(initial)),
            record: None,
            checkpoint: None,
            quarantined: false,
            settled: false,
            incarnation,
            initial: initial.to_vec(),
        }
    }

    fn persist(&mut self, persist: &Persist) {
        self.term = persist.term;
        self.vote = persist.vote;
        self.settled |= persist.settled;
        if let Some(to) = persist.compact_to {
            self.log.retain(|entry| entry.index > to);
        }
        if let Some(from) = persist.truncate_from {
            self.log.retain(|entry| entry.index < from);
        }
        self.log.extend(persist.append.iter().cloned());
    }
}

enum Run {
    Core(Box<Raft>),
    /// The one-group server that was refused: it has no store until an install gives it one.
    Storeless,
    /// A node that holds no replica of the range.
    Placeholder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Job {
    Take,
    Record,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crash {
    Before,
    After,
}

struct Server {
    disk: Disk,
    run: Run,
    life: u64,
    apply_to: Index,
    job: Option<Job>,
    /// What the snapshot task will tell the core.
    news: VecDeque<Input>,
    /// Whether a re-seed built the engine under it.
    rebuilt: bool,
    crash: Option<Crash>,
    compared: Index,
}

struct Stream {
    from: u64,
    life: u64,
    to: u64,
    term: Term,
    image: Image,
    age: u64,
}

#[derive(Clone, Debug)]
enum Cargo {
    Raft(Message),
    Installed {
        life: u64,
        index: Index,
        incarnation: u64,
    },
}

#[derive(Clone, Debug)]
struct Frame {
    from: u64,
    to: u64,
    cargo: Cargo,
    /// How many stores the sender had lost, or its node had collected, when it sent this.
    epoch: u64,
}

#[derive(Clone, Copy, Debug)]
struct World {
    name: &'static str,
    voters: &'static [u64],
    spares: &'static [u64],
    losses: u64,
    /// Whether the servers are nodes, which rebuild an empty store at once, or one-group
    /// servers, which have none until an install.
    nodes: bool,
    /// Whether a change may ask for any number of voters. The first review drew changes that
    /// keep the number.
    sizes: bool,
}

const SIZED: [World; 5] = [
    World {
        name: "3 one-group, any size",
        voters: &[1, 2, 3],
        spares: &[4, 5],
        losses: 3,
        nodes: false,
        sizes: true,
    },
    World {
        name: "3 nodes, any size",
        voters: &[1, 2, 3],
        spares: &[4, 5],
        losses: 3,
        nodes: true,
        sizes: true,
    },
    World {
        name: "5 nodes, any size",
        voters: &[1, 2, 3, 4, 5],
        spares: &[6],
        losses: 4,
        nodes: true,
        sizes: true,
    },
    World {
        name: "2 one-group, any size",
        voters: &[1, 2],
        spares: &[3, 4],
        losses: 2,
        nodes: false,
        sizes: true,
    },
    World {
        name: "4 nodes, any size",
        voters: &[1, 2, 3, 4],
        spares: &[5],
        losses: 3,
        nodes: true,
        sizes: true,
    },
];

const WORLDS: [World; 6] = [
    World {
        name: "3 one-group",
        voters: &[1, 2, 3],
        spares: &[],
        losses: 3,
        nodes: false,
        sizes: false,
    },
    World {
        name: "3 nodes",
        voters: &[1, 2, 3],
        spares: &[],
        losses: 3,
        nodes: true,
        sizes: false,
    },
    World {
        name: "3 one-group that change",
        voters: &[1, 2, 3],
        spares: &[4, 5],
        losses: 3,
        nodes: false,
        sizes: false,
    },
    World {
        name: "3 nodes that change",
        voters: &[1, 2, 3],
        spares: &[4, 5],
        losses: 3,
        nodes: true,
        sizes: false,
    },
    World {
        name: "5 one-group",
        voters: &[1, 2, 3, 4, 5],
        spares: &[],
        losses: 4,
        nodes: false,
        sizes: false,
    },
    World {
        name: "5 nodes that change",
        voters: &[1, 2, 3, 4, 5],
        spares: &[6],
        losses: 4,
        nodes: true,
        sizes: false,
    },
];

#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    schedules: u64,
    losses: u64,
    fences: u64,
    words: u64,
    commits_after_a_loss: u64,
    changes: u64,
    takes: u64,
    records: u64,
    installs: u64,
    installs_into_nothing: u64,
    crashes: u64,
    collected: u64,
    leaders: u64,
    went_on: u64,
    beyond: u64,
    left_out: u64,
    /// Went on only after more than 60 rounds (#368).
    late: u64,
    /// A leader in office with nothing applied (#374).
    unfed: u64,
    /// Joint entries that leaders appended.
    joints: u64,
    /// The servers they brought in whose mark the leader had had.
    told_joints: u64,
}

impl Tally {
    fn add(&mut self, o: &Tally) {
        self.schedules += o.schedules;
        self.losses += o.losses;
        self.fences += o.fences;
        self.words += o.words;
        self.commits_after_a_loss += o.commits_after_a_loss;
        self.changes += o.changes;
        self.takes += o.takes;
        self.records += o.records;
        self.installs += o.installs;
        self.installs_into_nothing += o.installs_into_nothing;
        self.crashes += o.crashes;
        self.collected += o.collected;
        self.leaders += o.leaders;
        self.went_on += o.went_on;
        self.beyond += o.beyond;
        self.left_out += o.left_out;
        self.late += o.late;
        self.unfed += o.unfed;
        self.joints += o.joints;
        self.told_joints += o.told_joints;
    }
}

struct Group {
    world: World,
    variants: Variants,
    threshold: u64,
    servers: BTreeMap<u64, Server>,
    wire: Vec<Frame>,
    streams: Vec<Stream>,
    events: Vec<(u64, TraceEvent)>,
    committed: BTreeMap<Index, (u64, Term, u64, String)>,
    twice: Option<String>,
    clock: u64,
    numbers: u64,
    tally: Tally,
    epochs: BTreeMap<u64, u64>,
    /// For a leader, its term and a server: the epoch of the last mark it had from there.
    heard: BTreeMap<(u64, Term, u64), u64>,
    hasty: Option<String>,
}

fn brief(entry: &Entry) -> String {
    let what = match &entry.payload {
        Payload::Noop => "noop".to_owned(),
        Payload::Command(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Payload::Config(config) => {
            let list =
                |set: &[ServerId]| -> String { set.iter().map(|id| id.0.to_string()).collect() };
            match &config.new_voters {
                Some(new) => format!("{}>{}", list(&config.voters), list(new)),
                None => list(&config.voters),
            }
        }
    };
    format!("{}:{what}@{}", entry.index, entry.term)
}

impl Group {
    fn new(
        world: World,
        variants: Variants,
        threshold: u64,
        numbers: u64,
        dice: &mut Dice,
    ) -> Self {
        let mut group = Self {
            world,
            variants,
            threshold,
            servers: BTreeMap::new(),
            wire: Vec::new(),
            streams: Vec::new(),
            events: Vec::new(),
            committed: BTreeMap::new(),
            twice: None,
            clock: 1_000_000_000,
            numbers,
            tally: Tally::default(),
            epochs: BTreeMap::new(),
            heard: BTreeMap::new(),
            hasty: None,
        };
        let blank = |disk: Disk, run: Run| Server {
            disk,
            run,
            life: 0,
            apply_to: 0,
            job: None,
            news: VecDeque::new(),
            rebuilt: false,
            crash: None,
            compared: 0,
        };
        for &id in world.voters {
            let disk = Disk::fresh(world.voters, 1);
            group.servers.insert(id, blank(disk, Run::Storeless));
            group.start(id);
        }
        for &id in world.spares {
            let disk = Disk::fresh(&[], 1);
            if world.nodes {
                group.servers.insert(id, blank(disk, Run::Placeholder));
                if dice.one_in(3) {
                    group.lose(id);
                }
            } else {
                group.servers.insert(id, blank(disk, Run::Storeless));
                group.start(id);
            }
        }
        group
    }

    fn all(&self) -> Vec<u64> {
        self.servers.keys().copied().collect()
    }

    fn core(&self, id: u64) -> Option<&Raft> {
        match &self.servers[&id].run {
            Run::Core(core) => Some(core),
            _ => None,
        }
    }

    fn leads(&self, id: u64) -> bool {
        self.core(id)
            .is_some_and(|core| core.role() == Role::Leader)
    }

    fn trace(&mut self, id: u64, event: TraceEvent) {
        self.events.push((id, event));
    }

    fn number(&mut self) -> u64 {
        self.numbers += 1;
        self.numbers
    }

    /// A core over what the disk holds, and what a server restates at its start.
    fn start(&mut self, id: u64) {
        let life = self.number();
        let threshold = self.threshold;
        let variants = self.variants;
        let server = self.servers.get_mut(&id).expect("a server");
        server.life = life;
        server.job = None;
        server.news.clear();
        let disk = &mut server.disk;
        let record = disk.record.clone();
        let (floor, floor_term) = record.as_ref().map_or((0, 0), |r| (r.index, r.term));
        disk.log.retain(|entry| entry.index > floor);
        let mut core = Raft::restore_compacted(
            ServerId(id),
            Configuration::of(&ids(&disk.initial)),
            RaftConfig {
                variants,
                snapshot_threshold: threshold,
                ..RaftConfig::default()
            },
            id * 7919 + life * 13,
            disk.term,
            disk.vote,
            floor,
            floor_term,
            record.as_ref().map(|r| r.config.clone()),
            disk.log.clone(),
            disk.quarantined,
        );
        if disk.settled {
            core.settle();
        }
        let _ = core.step(Input::Applied(disk.applied));
        server.apply_to = disk.applied;
        server.compared = disk.applied;
        let mut said = vec![TraceEvent::RaftTruncate {
            server: id,
            range: RANGE,
            from_index: core.last_index() + 1,
        }];
        if let Some(record) = &record {
            said.push(TraceEvent::RaftSnapshot {
                server: id,
                range: RANGE,
                last_index: record.index,
                last_term: record.term,
                taken: record.taken,
            });
        }
        if disk.quarantined {
            said.push(TraceEvent::RaftReseeded {
                server: id,
                range: RANGE,
            });
        }
        for entry in core.log() {
            said.push(TraceEvent::RaftAppend {
                server: id,
                range: RANGE,
                index: entry.index,
                entry_term: entry.term,
                hash: entry.payload.hash(),
            });
        }
        let membership = core.membership();
        said.push(TraceEvent::RaftConfig {
            server: id,
            range: RANGE,
            index: core.membership_index(),
            old: membership.voters.iter().map(|s| s.0).collect(),
            new: membership
                .new_voters
                .as_ref()
                .map(|new| new.iter().map(|s| s.0).collect())
                .unwrap_or_default(),
            joint: membership.new_voters.is_some(),
            learners: membership.learners.iter().map(|s| s.0).collect(),
        });
        said.push(TraceEvent::RaftRecovered {
            server: id,
            range: RANGE,
            term: core.term(),
            applied: disk.applied,
            last_index: core.last_index(),
            incarnation: disk.incarnation,
            state: if disk.quarantined {
                RecoveredAs::Quarantined
            } else {
                RecoveredAs::Neither
            },
        });
        said.push(TraceEvent::RaftTerm {
            server: id,
            range: RANGE,
            term: core.term(),
            role: "follower",
            received: None,
        });
        server.run = Run::Core(Box::new(core));
        for event in said {
            self.trace(id, event);
        }
        // The streams that the process sent ended with it.
        self.streams.retain(|s| s.from != id);
    }

    fn crashed(&mut self, id: u64) {
        self.tally.crashes += 1;
        self.trace(
            id,
            TraceEvent::NodeCrashed {
                node: NodeId::new(u32::try_from(id).expect("small")),
            },
        );
    }

    /// The process ends and starts again. `half` is a crash between a take's record and its
    /// checkpoint.
    fn restart(&mut self, id: u64, half: bool) {
        self.crashed(id);
        let server = self.servers.get_mut(&id).expect("a server");
        server.crash = None;
        if !matches!(server.run, Run::Core(_)) {
            server.life += 1;
            self.streams.retain(|s| s.from != id);
            return;
        }
        if half && server.job == Some(Job::Take) && server.disk.applied > 0 {
            let disk = &mut server.disk;
            disk.record = Some(Record {
                index: disk.applied,
                term: disk.state.last().expect("applied").0,
                config: disk.config.clone(),
                taken: true,
            });
            disk.checkpoint = None;
        }
        self.start(id);
    }

    fn epoch(&self, id: u64) -> u64 {
        self.epochs.get(&id).copied().unwrap_or(0)
    }

    /// A joint entry that a leader appends brings in no server behind an open fence of that
    /// leader, and none whose mark the leader has had from the epoch it is in and which still
    /// gives the mark.
    fn look(&mut self, id: u64, event: &TraceEvent) {
        let TraceEvent::RaftConfig {
            old,
            new,
            joint: true,
            ..
        } = event
        else {
            return;
        };
        let Some(core) = self.core(id) else { return };
        if core.role() != Role::Leader || self.hasty.is_some() {
            return;
        }
        let (term, commit) = (core.term(), core.commit());
        self.tally.joints += 1;
        let mut hasty = None;
        for &arriving in new.iter().filter(|server| !old.contains(server)) {
            let open = self.events.iter().any(|(_, event)| {
                matches!(event, TraceEvent::RaftFenced { server, term: at, follower, index, .. }
                    if (*server, *at, *follower) == (id, term, arriving) && *index > commit)
            });
            let gives_the_mark = match &self.servers[&arriving].run {
                Run::Core(core) => core.quarantined() && !core.settled(),
                Run::Storeless => true,
                Run::Placeholder => self.servers[&arriving].rebuilt,
            };
            let heard = self.heard.get(&(id, term, arriving)) == Some(&self.epoch(arriving));
            if self.heard.contains_key(&(id, term, arriving)) {
                self.tally.told_joints += 1;
            }
            if open || (heard && gives_the_mark) {
                hasty = Some(format!(
                    "a hasty joint entry: server {id} brings in server {arriving} in term {term}, \
                     fence open {open}, untold {}",
                    heard && gives_the_mark
                ));
            }
        }
        self.hasty = hasty;
    }

    fn lose(&mut self, id: u64) {
        *self.epochs.entry(id).or_default() += 1;
        self.tally.losses += 1;
        self.crashed(id);
        self.trace(
            id,
            TraceEvent::RaftRefused {
                server: id,
                reason: "the store lost its state".to_owned(),
            },
        );
        let incarnation = 1_000_000 + self.number();
        let nodes = self.world.nodes;
        let server = self.servers.get_mut(&id).expect("a server");
        server.rebuilt = true;
        server.crash = None;
        server.job = None;
        server.news.clear();
        server.life += 1;
        let holds = matches!(server.run, Run::Core(_));
        self.streams.retain(|s| s.from != id);
        if !nodes {
            let server = self.servers.get_mut(&id).expect("a server");
            server.run = Run::Storeless;
            return;
        }
        if holds {
            let server = self.servers.get_mut(&id).expect("a server");
            let initial = server.disk.initial.clone();
            server.disk = Disk {
                quarantined: true,
                ..Disk::fresh(&initial, incarnation)
            };
            self.start(id);
        }
    }

    /// A node drops the replica of a range that it is no member of. It is asked only of a
    /// re-seeded replica: a node that lost nothing would forget a vote (#346).
    fn collect(&mut self, id: u64) {
        let server = self.servers.get_mut(&id).expect("a server");
        let incarnation = server.disk.incarnation;
        server.run = Run::Placeholder;
        server.life += 1;
        server.job = None;
        server.news.clear();
        server.disk = Disk::fresh(&[], 1);
        *self.epochs.entry(id).or_default() += 1;
        self.tally.collected += 1;
        self.streams.retain(|s| s.from != id);
        self.trace(
            id,
            TraceEvent::RangeRemoved {
                range: RANGE,
                generation: 1,
                incarnation,
                cause: RangeRemovedCause::Collected,
            },
        );
    }

    fn compare(&mut self, id: u64, index: Index, term: Term, hash: u64, what: String) {
        if let Some((first, t, h, known)) = self.committed.get(&index) {
            if (*t, *h) != (term, hash) && self.twice.is_none() {
                self.twice = Some(format!(
                    "index {index} is committed twice: {known} by server {first} and {what} by \
                     server {id}"
                ));
            }
        } else {
            self.committed.insert(index, (id, term, hash, what));
        }
    }

    fn step(&mut self, id: u64, input: Input) {
        let server = self.servers.get_mut(&id).expect("a server");
        let Run::Core(core) = &mut server.run else {
            return;
        };
        let outputs = core.step(input);
        let persists = outputs.iter().any(|o| matches!(o, Output::Persist(_)));
        if persists && server.crash == Some(Crash::Before) {
            self.restart(id, false);
            return;
        }
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    let server = self.servers.get_mut(&id).expect("a server");
                    server.disk.persist(&persist);
                    if server.crash == Some(Crash::After) {
                        self.restart(id, false);
                        return;
                    }
                }
                Output::Send { to, message } => self.send(id, to.0, message),
                Output::Apply { through } => {
                    let server = self.servers.get_mut(&id).expect("a server");
                    server.apply_to = server.apply_to.max(through);
                    let mut learned = Vec::new();
                    if let Run::Core(core) = &server.run {
                        for index in server.compared + 1..=through {
                            match core.entry(index) {
                                Some(entry) => learned.push((
                                    index,
                                    entry.term,
                                    entry.payload.hash(),
                                    brief(entry),
                                )),
                                None => {
                                    if index > core.snapshot().0 && self.twice.is_none() {
                                        self.twice = Some(format!(
                                            "server {id} was told to apply index {index}, which \
                                             it does not hold"
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    server.compared = server.compared.max(through);
                    for (index, term, hash, what) in learned {
                        self.compare(id, index, term, hash, what);
                    }
                }
                Output::Trace(event) => {
                    match &event {
                        TraceEvent::RaftFenced { .. } => self.tally.fences += 1,
                        TraceEvent::RaftReseedSettled { .. } => self.tally.words += 1,
                        TraceEvent::RaftLeader { .. } => self.tally.leaders += 1,
                        _ => {}
                    }
                    self.look(id, &event);
                    self.trace(id, event);
                }
                Output::Snapshot(SnapshotAction::Take) => {
                    self.servers.get_mut(&id).expect("a server").job = Some(Job::Take);
                }
                Output::Snapshot(SnapshotAction::Record) => {
                    self.servers.get_mut(&id).expect("a server").job = Some(Job::Record);
                }
                Output::Snapshot(SnapshotAction::Install { to, index, .. }) => {
                    self.open(id, to.0, index);
                }
                Output::ReadReady { .. } | Output::ReadDropped { .. } | Output::Rejected { .. } => {
                }
            }
        }
    }

    fn open(&mut self, from: u64, to: u64, index: Index) {
        let server = self.servers.get_mut(&from).expect("a server");
        let life = server.life;
        if self.streams.iter().any(|s| s.from == from && s.to == to) {
            return;
        }
        match &server.disk.checkpoint {
            Some(image) if image.index == index => self.streams.push(Stream {
                from,
                life,
                to,
                term: server.disk.term,
                image: image.clone(),
                age: 0,
            }),
            _ => {
                let retake = server.job != Some(Job::Take);
                server.news.push_back(Input::SnapshotFailed {
                    to: ServerId(to),
                    retake,
                });
            }
        }
    }

    fn send(&mut self, from: u64, to: u64, mut message: Message) {
        match &mut message {
            Message::AppendEntries { sent, .. } => *sent = self.clock,
            Message::AppendEntriesResponse { incarnation, .. } => {
                *incarnation = self.servers[&from].disk.incarnation;
            }
            _ => {}
        }
        let epoch = self.epoch(from);
        self.wire.push(Frame {
            from,
            to,
            cargo: Cargo::Raft(message),
            epoch,
        });
    }

    fn deliver(&mut self, frame: Frame) {
        let Frame {
            from,
            to,
            cargo,
            epoch,
        } = frame;
        let now = self.clock;
        if !self.servers.contains_key(&to) {
            return;
        }
        if let Cargo::Raft(Message::AppendEntriesResponse {
            term,
            reseeded: true,
            ..
        }) = &cargo
            && self.leads(to)
            && self.core(to).is_some_and(|core| core.term() == *term)
        {
            let last = self.heard.entry((to, *term, from)).or_default();
            *last = (*last).max(epoch);
        }
        match cargo {
            Cargo::Installed {
                life,
                index,
                incarnation,
            } => {
                let server = self.servers.get_mut(&to).expect("a server");
                if server.life != life {
                    return;
                }
                let before = self.streams.len();
                self.streams.retain(|s| {
                    !(s.from == to && s.to == from && s.life == life && s.image.index == index)
                });
                if self.streams.len() == before {
                    return;
                }
                let server = self.servers.get_mut(&to).expect("a server");
                server.news.push_back(Input::SnapshotInstalled {
                    to: ServerId(from),
                    index,
                    incarnation,
                });
            }
            Cargo::Raft(message) => {
                let marked = !self.variants.contains(Variant::ReseededCountsAtOnce);
                let server = &self.servers[&to];
                let reseeded = match server.run {
                    Run::Core(_) => {
                        self.step(
                            to,
                            Input::Message {
                                from: ServerId(from),
                                message,
                                now,
                            },
                        );
                        return;
                    }
                    Run::Storeless => marked,
                    Run::Placeholder => marked && server.rebuilt,
                };
                if let Message::AppendEntries {
                    term, prev_index, ..
                } = message
                {
                    let epoch = self.epoch(to);
                    self.wire.push(Frame {
                        from: to,
                        to: from,
                        epoch,
                        cargo: Cargo::Raft(Message::AppendEntriesResponse {
                            term,
                            success: false,
                            prev_index,
                            match_index: 0,
                            hint: 1,
                            echo: 0,
                            local: 0,
                            incarnation: 0,
                            refused: true,
                            reseeded,
                        }),
                    });
                }
            }
        }
    }

    /// The whole of a stream has arrived. False if the receiver does not take it.
    fn install(&mut self, at: usize) -> bool {
        let stream = &self.streams[at];
        let (from, to, life, term) = (stream.from, stream.to, stream.life, stream.term);
        let image = stream.image.clone();
        let fresh = 2_000_000 + self.number();
        let server = self.servers.get_mut(&to).expect("a server");
        let answer = |incarnation| Frame {
            from: to,
            to: from,
            epoch: 0,
            cargo: Cargo::Installed {
                life,
                index: image.index,
                incarnation,
            },
        };
        let old = server.disk.clone();
        let (disk, into_nothing) = match &server.run {
            Run::Core(core) => {
                if term < old.term {
                    return false;
                }
                if old.applied >= image.index {
                    self.wire.push(answer(old.incarnation));
                    return true;
                }
                let tail: Vec<Entry> = if core.term_at(image.index) == Some(image.term) {
                    core.log()
                        .iter()
                        .filter(|entry| entry.index > image.index)
                        .cloned()
                        .collect()
                } else {
                    Vec::new()
                };
                let settled = core.settled();
                (
                    Disk {
                        log: tail,
                        settled,
                        ..old
                    },
                    false,
                )
            }
            Run::Storeless => (
                Disk {
                    term,
                    quarantined: true,
                    ..Disk::fresh(&old.initial, fresh)
                },
                true,
            ),
            Run::Placeholder => (
                Disk {
                    term,
                    quarantined: server.rebuilt,
                    ..Disk::fresh(&[], fresh)
                },
                true,
            ),
        };
        let disk = Disk {
            applied: image.index,
            state: image.state.clone(),
            config: image.config.clone(),
            record: Some(Record {
                index: image.index,
                term: image.term,
                config: image.config.clone(),
                taken: false,
            }),
            checkpoint: None,
            ..disk
        };
        let incarnation = disk.incarnation;
        server.disk = disk;
        self.tally.installs += 1;
        self.tally.installs_into_nothing += u64::from(into_nothing);
        self.trace(
            to,
            TraceEvent::RaftSnapshot {
                server: to,
                range: RANGE,
                last_index: image.index,
                last_term: image.term,
                taken: false,
            },
        );
        for (at, &(term, hash)) in image.state.iter().enumerate() {
            let index = at as Index + 1;
            self.compare(to, index, term, hash, format!("{index}:snapshot@{term}"));
        }
        // The new process keeps no stream of its own. Those that others send to it go on: a
        // receiver that knows nothing of a stream has it start over.
        self.start(to);
        self.wire.push(answer(incarnation));
        true
    }

    /// The apply task: up to `most` entries, and a take or a record.
    fn apply(&mut self, id: u64, most: u64, job: bool) {
        for _ in 0..most {
            let server = self.servers.get_mut(&id).expect("a server");
            let Run::Core(core) = &server.run else { return };
            let index = server.disk.applied + 1;
            if index > server.apply_to {
                break;
            }
            let Some(entry) = core.entry(index).cloned() else {
                if self.twice.is_none() {
                    self.twice = Some(format!("server {id} cannot apply index {index}"));
                }
                return;
            };
            let hash = entry.payload.hash();
            server.disk.state.push((entry.term, hash));
            server.disk.applied = index;
            if let Payload::Config(config) = &entry.payload {
                server.disk.config = config.clone();
            }
            self.trace(
                id,
                TraceEvent::RaftApply {
                    server: id,
                    range: RANGE,
                    index,
                    entry_term: entry.term,
                    hash,
                    key: None,
                    effect: ApplyEffect::None,
                },
            );
            self.step(id, Input::Applied(index));
        }
        if !job {
            return;
        }
        let server = self.servers.get_mut(&id).expect("a server");
        let Some(job) = server.job.take() else { return };
        if server.disk.applied == 0 {
            self.step(
                id,
                Input::SnapshotFailed {
                    to: ServerId(id),
                    retake: true,
                },
            );
            return;
        }
        let disk = &mut server.disk;
        let (index, term) = (disk.applied, disk.state.last().expect("applied").0);
        let taken = job == Job::Take;
        disk.record = Some(Record {
            index,
            term,
            config: disk.config.clone(),
            taken,
        });
        disk.checkpoint = taken.then(|| Image {
            index,
            term,
            config: disk.config.clone(),
            state: disk.state.clone(),
        });
        if taken {
            self.tally.takes += 1;
            self.trace(
                id,
                TraceEvent::RaftSnapshot {
                    server: id,
                    range: RANGE,
                    last_index: index,
                    last_term: term,
                    taken: true,
                },
            );
        } else {
            self.tally.records += 1;
        }
        self.step(id, Input::SnapshotTaken { index, term });
    }

    fn news(&mut self, id: u64) {
        while let Some(input) = self
            .servers
            .get_mut(&id)
            .expect("a server")
            .news
            .pop_front()
        {
            self.step(id, input);
        }
    }

    /// The streams between these servers move on.
    fn stream(&mut self, among: &[u64], dice: &mut Dice, calm: bool) {
        let mut at = 0;
        while at < self.streams.len() {
            let stream = &self.streams[at];
            let (from, to) = (stream.from, stream.to);
            if !among.contains(&from) {
                at += 1;
                continue;
            }
            self.streams[at].age += 1;
            let old = self.streams[at].age > 45;
            let broken = !calm && dice.one_in(40);
            if old || broken {
                self.streams.remove(at);
                self.servers
                    .get_mut(&from)
                    .expect("a server")
                    .news
                    .push_back(Input::SnapshotFailed {
                        to: ServerId(to),
                        retake: broken && !old,
                    });
                continue;
            }
            if !among.contains(&to) {
                at += 1;
                continue;
            }
            let takes = match self.core(to) {
                Some(core) => core.term() <= self.streams[at].term,
                None => true,
            };
            match dice.below(3) {
                0 if takes => {
                    self.streams[at].age = 0;
                    self.step(from, Input::SnapshotAcked { to: ServerId(to) });
                    at += 1;
                }
                1 if takes => {
                    let count = self.streams.len();
                    let _ = self.install(at);
                    // The list may have been rebuilt. What was skipped moves next time.
                    if self.streams.len() == count {
                        at += 1;
                    } else {
                        return;
                    }
                }
                _ => at += 1,
            }
        }
    }

    /// Time passes for these servers, with a network and an apply task as the dice will.
    fn pass(&mut self, among: &[u64], ticks: u64, dice: &mut Dice) {
        let slow_apply = dice.one_in(3);
        for _ in 0..ticks {
            self.clock += TICK;
            for &id in among {
                self.news(id);
                self.step(id, Input::Tick);
            }
            for _ in 0..40 {
                let ready: Vec<usize> = self
                    .wire
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| among.contains(&f.from) && among.contains(&f.to))
                    .map(|(at, _)| at)
                    .collect();
                if ready.is_empty() || dice.one_in(50) {
                    break;
                }
                let at = if dice.one_in(4) {
                    ready[dice.at(ready.len())]
                } else {
                    ready[0]
                };
                let frame = self.wire.remove(at);
                if dice.one_in(40) {
                    self.wire.push(frame.clone());
                }
                self.deliver(frame);
                self.foresee();
                if dice.one_in(6) {
                    let id = among[dice.at(among.len())];
                    let job = dice.one_in(2);
                    self.apply(id, 1, job);
                }
            }
            for &id in among {
                let most = if slow_apply {
                    dice.below(2)
                } else {
                    1 + dice.below(8)
                };
                let job = !dice.one_in(3);
                self.apply(id, most, job);
                self.news(id);
            }
            self.stream(among, dice, false);
        }
        let mut kept = Vec::new();
        for frame in std::mem::take(&mut self.wire) {
            if !dice.one_in(3) {
                kept.push(frame);
            }
        }
        let over = kept.len().saturating_sub(80);
        self.wire = kept.split_off(over);
    }

    /// One server asks for votes, and only the election's messages between these arrive.
    fn canvass(&mut self, candidate: u64, among: &[u64], dice: &mut Dice) {
        for &id in among {
            if id != candidate {
                for _ in 0..WINDOW {
                    self.step(id, Input::Tick);
                }
            }
        }
        for _ in 0..10 + dice.below(20) {
            self.step(candidate, Input::Tick);
            for _ in 0..20 {
                let at = self.wire.iter().position(|f| {
                    among.contains(&f.from)
                        && among.contains(&f.to)
                        && matches!(
                            &f.cargo,
                            Cargo::Raft(
                                Message::PreVote { .. }
                                    | Message::PreVoteResponse { .. }
                                    | Message::RequestVote { .. }
                                    | Message::RequestVoteResponse { .. }
                            )
                        )
                });
                let Some(at) = at else { break };
                if dice.one_in(12) {
                    break;
                }
                let frame = self.wire.remove(at);
                self.deliver(frame);
                self.foresee();
            }
        }
        let over = self.wire.len().saturating_sub(80);
        self.wire.drain(..over);
    }

    /// Everybody hears everybody at once. False if somebody answers without end.
    fn rests(&mut self, ticks: u64, dice: &mut Dice) -> bool {
        let all = self.all();
        for _ in 0..ticks {
            self.clock += TICK;
            for &id in &all {
                self.news(id);
                self.step(id, Input::Tick);
            }
            let mut delivered = 0;
            while !self.wire.is_empty() {
                delivered += 1;
                if delivered > 3_000 {
                    return false;
                }
                let frame = self.wire.remove(0);
                self.deliver(frame);
                self.foresee();
            }
            for &id in &all {
                self.apply(id, 1_000, true);
                self.news(id);
            }
            self.stream(&all, dice, true);
        }
        true
    }

    /// A server that a majority would elect as the logs are, or a leader that a majority would
    /// follow as the terms are, that lacks a committed entry.
    fn foresee(&mut self) {
        if self.twice.is_some() || self.hasty.is_some() {
            return;
        }
        let cores: Vec<(u64, &Raft)> = self
            .servers
            .iter()
            .filter_map(|(&id, server)| match &server.run {
                Run::Core(core) => Some((id, &**core)),
                _ => None,
            })
            .collect();
        let lacks = |core: &Raft| {
            let floor = core.snapshot().0;
            self.committed
                .iter()
                .find(|(index, (_, term, _, _))| {
                    **index > floor && core.term_at(**index) != Some(*term)
                })
                .map(|(index, _)| *index)
        };
        let mut foreseen = None;
        for &(id, core) in &cores {
            let majority = |may: &dyn Fn(&Raft) -> bool| {
                let who: Vec<ServerId> = cores
                    .iter()
                    .filter(|(other, server)| *other == id || may(server))
                    .map(|(other, _)| ServerId(*other))
                    .collect();
                core.membership().has_majority(&who)
            };
            let own = (core.last_term(), core.last_index());
            let elects = |voter: &Raft| {
                !voter.quarantined() && (voter.last_term(), voter.last_index()) <= own
            };
            let follows = |server: &Raft| {
                server.term() <= core.term() && (!server.quarantined() || server.settled())
            };
            let electable = !core.quarantined()
                && core.membership().is_voter(ServerId(id))
                && majority(&elects);
            let leads = core.role() == Role::Leader && majority(&follows);
            if (electable || leads)
                && let Some(index) = lacks(core)
            {
                foreseen = Some(format!(
                    "foreseen, electable {electable}, leads {leads}: server {id} lacks index \
                     {index}, which is committed"
                ));
                break;
            }
        }
        self.hasty = foreseen;
    }

    fn left_out(&self) -> bool {
        self.all().iter().any(|&id| {
            self.core(id).is_some_and(|core| {
                let newest = core
                    .log()
                    .iter()
                    .rev()
                    .find(|entry| matches!(entry.payload, Payload::Config(_)));
                newest.is_some_and(|entry| entry.index > core.commit())
                    && !core.membership().is_voter(ServerId(id))
            })
        })
    }

    /// Whether the servers that lost nothing are a majority of each set of voters that any server
    /// holds, and some server holds one. Such a group can elect a leader, and its voters commit
    /// every fence.
    fn first_stores_can_elect(&self) -> bool {
        let first: Vec<ServerId> = self
            .servers
            .iter()
            .filter(|(_, server)| !server.rebuilt)
            .map(|(&id, _)| ServerId(id))
            .collect();
        let sets: Vec<bool> = self
            .all()
            .iter()
            .filter_map(|&id| self.core(id))
            .filter(|core| !core.membership().voters.is_empty())
            .map(|core| core.membership().has_majority(&first))
            .collect();
        !sets.is_empty() && sets.iter().all(|&majority| majority)
    }

    /// A leader in office that has applied nothing.
    fn unfed(&self) -> bool {
        self.all()
            .iter()
            .any(|&id| self.leads(id) && self.core(id).is_some_and(|core| core.applied() == 0))
    }

    /// `Ok(true)` if a leader commits a new write, `Ok(false)` if none does for a long time.
    fn ends(&mut self, dice: &mut Dice, rounds: u64) -> Result<bool, String> {
        for server in self.servers.values_mut() {
            server.crash = None;
        }
        for _ in 0..rounds {
            if !self.rests(WINDOW, dice) {
                return Err("answers without end".to_owned());
            }
            let leader = self
                .all()
                .into_iter()
                .filter(|&id| self.leads(id))
                .max_by_key(|&id| self.core(id).map_or(0, Raft::term));
            let Some(leader) = leader else { continue };
            self.step(leader, Input::Propose(Bytes::from_static(b"at last")));
            let wants = self.core(leader).map_or(0, Raft::last_index);
            if !self.rests(WINDOW, dice) {
                return Err("answers without end".to_owned());
            }
            if self.leads(leader) && self.core(leader).is_some_and(|c| c.commit() >= wants) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn verdict(&self) -> Result<(), String> {
        if let Some(twice) = &self.twice {
            return Err(twice.clone());
        }
        if let Some(hasty) = &self.hasty {
            return Err(hasty.clone());
        }
        let traced = || {
            self.events
                .iter()
                .map(|(node, event)| Traced::new(Some(*node), event))
        };
        let mut checker = Checker::new(self.world.voters.len());
        checker.extend(traced());
        checker.verdict()?;
        invariants::settled_once(traced())?;
        invariants::no_vote_after_a_loss(traced())
    }

    fn show(&self) -> String {
        let mut lines = String::new();
        for (id, server) in &self.servers {
            let line = match &server.run {
                Run::Core(core) => format!(
                    "server {id}: {:?} in term {}, vote {:?}, quarantined {}, told {}, commit {}, \
                     applied {}, floor {:?}, log {}\n",
                    core.role(),
                    core.term(),
                    core.vote().map(|v| v.0),
                    core.quarantined(),
                    core.settled(),
                    core.commit(),
                    server.disk.applied,
                    core.snapshot(),
                    core.log().iter().map(brief).collect::<Vec<_>>().join(" ")
                ),
                Run::Storeless => format!("server {id}: no store\n"),
                Run::Placeholder => {
                    format!("server {id}: a placeholder, rebuilt {}\n", server.rebuilt)
                }
            };
            lines.push_str(&line);
        }
        lines
    }
}

/// One schedule. `say` takes each step.
fn schedule(
    world: World,
    variants: Variants,
    number: u64,
    mut say: impl FnMut(&str, &Group),
) -> (Tally, Result<(), String>, String) {
    let mut dice = Dice(number ^ 0x5eed_0f_a77ac4);
    let threshold = [1, 2, 3, 5, 8, 1_000][dice.at(6)];
    let numbers = dice.below(1 << 30);
    let mut group = Group::new(world, variants, threshold, numbers, &mut dice);
    let all = group.all();
    group.pass(&all, 45, &mut dice);
    say(&format!("threshold {threshold}"), &group);
    let most_losses = 1 + dice.below(world.losses);
    let mut losses = 0;
    let mut before = None;
    let mut writes = 0;
    let mut lost: Option<u64> = None;
    for _ in 0..10 + dice.below(26) {
        let leaders: Vec<u64> = all.iter().copied().filter(|&id| group.leads(id)).collect();
        let leader = dice.one_of(&leaders);
        let any = dice.one_of(&all).expect("a server");
        let mut roll = dice.below(27);
        if world.sizes && roll < 3 {
            roll = 20;
        }
        let what = match (roll, leader) {
            (0..=9, _) => {
                let among = dice.some(&all, 1);
                let most = if dice.one_in(2) { 5 } else { 45 };
                let ticks = 1 + dice.below(most);
                group.pass(&among, ticks, &mut dice);
                format!("{ticks} ticks pass among {among:?}")
            }
            (10..=13, Some(leader)) => {
                let count = 1 + dice.below(3);
                for _ in 0..count {
                    writes += 1;
                    let write = Bytes::from(format!("w{writes}"));
                    group.step(leader, Input::Propose(write));
                }
                format!("server {leader} appends {count} up to w{writes}")
            }
            (14..=16, _) if losses < most_losses => {
                before = before.or(Some(group.committed.len()));
                let wire = std::mem::take(&mut group.wire);
                group.lose(any);
                group.wire = wire;
                losses += 1;
                lost = Some(any);
                format!("server {any} loses its store")
            }
            (17..=18, _) => {
                let when = if dice.one_in(2) {
                    Crash::Before
                } else {
                    Crash::After
                };
                group.servers.get_mut(&any).expect("a server").crash = Some(when);
                format!("server {any} will crash: {when:?} its next batch")
            }
            (19, _) => {
                let half = dice.one_in(2);
                group.restart(any, half);
                format!("server {any} restarts")
            }
            (20, Some(leader)) if !world.spares.is_empty() => {
                let many = if world.sizes {
                    1 + dice.at(all.len())
                } else {
                    world.voters.len()
                };
                let voters = dice.pick(&all, many);
                group.step(leader, Input::Change(ids(&voters)));
                format!("server {leader} is asked for the voters {voters:?}")
            }
            (21, Some(leader)) => {
                group.step(leader, Input::Transfer(ServerId(any)));
                format!("server {leader} is asked to hand over to {any}")
            }
            (22..=23, Some(leader)) if lost.is_some_and(|l| l != leader) => {
                let among = [leader, lost.expect("lost")];
                let ticks = 1 + dice.below(12);
                group.pass(&among, ticks, &mut dice);
                format!("{ticks} ticks pass among {among:?}, a leader and a lost store")
            }
            (24..=25, _) => {
                let mut among = dice.some(&all, 2);
                if !among.contains(&any) {
                    among.push(any);
                }
                group.canvass(any, &among, &mut dice);
                format!("server {any} canvasses {among:?}")
            }
            (26, _) if world.nodes => {
                let collects = |id: &u64| {
                    let server = &group.servers[id];
                    server.disk.quarantined
                        && matches!(&server.run, Run::Core(core)
                            if (core.applied_membership().voters.len() == world.voters.len()
                                || (world.sizes && !core.applied_membership().voters.is_empty()))
                                && core.applied_membership().new_voters.is_none()
                                && !core.membership().is_voter(ServerId(*id))
                                && !core.changing()
                                && core.commit() > 0)
                };
                let can: Vec<u64> = all.iter().copied().filter(collects).collect();
                let Some(id) = dice.one_of(&can) else {
                    continue;
                };
                group.collect(id);
                format!("node {id} collects its replica")
            }
            _ => continue,
        };
        say(&what, &group);
        if group.twice.is_some() {
            break;
        }
    }
    for server in group.servers.values_mut() {
        server.crash = None;
    }
    group.pass(&all, 45, &mut dice);
    say("everybody hears everybody", &group);
    let mut verdict = group.verdict();
    let known = group.committed.len();
    group.tally.schedules = 1;
    group.tally.commits_after_a_loss = before.map_or(0, |b| (known - b) as u64);
    group.tally.changes = group
        .events
        .iter()
        .filter(|(_, e)| matches!(e, TraceEvent::RaftChangeAccepted { .. }))
        .count() as u64;
    let mut end = String::new();
    if verdict.is_ok() {
        let gone = group.servers.values().filter(|s| s.rebuilt).count();
        let beyond = if world.sizes {
            !group.first_stores_can_elect()
        } else {
            gone > (world.voters.len() - 1) / 2
        };
        match group.ends(&mut dice, 60) {
            Err(why) => end = why,
            Ok(true) => group.tally.went_on += 1,
            Ok(false) if beyond => group.tally.beyond += 1,
            // A change that ended since then may have left a set of lost stores in force.
            Ok(false) if world.sizes && !group.first_stores_can_elect() => group.tally.beyond += 1,
            Ok(false) if group.left_out() => group.tally.left_out += 1,
            Ok(false) => match group.ends(&mut dice, 2_000) {
                Err(why) => end = why,
                Ok(true) => {
                    group.tally.went_on += 1;
                    group.tally.late += 1;
                }
                Ok(false) if group.unfed() => group.tally.unfed += 1,
                Ok(false) => end = format!("no commit\n{}", group.show()),
            },
        }
        say("the end", &group);
        verdict = group.verdict();
    }
    (group.tally, verdict, end)
}

fn seeds() -> u64 {
    std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
}

struct Found {
    tally: Tally,
    broken: Vec<(u64, String)>,
    stuck: Vec<(u64, String)>,
}

fn sweep(world: World, variants: Variants, schedules: u64, moves: bool) -> Found {
    let threads = std::thread::available_parallelism().map_or(2, |n| n.get()) as u64;
    let parts: Vec<Found> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let mut found = Found {
                        tally: Tally::default(),
                        broken: Vec::new(),
                        stuck: Vec::new(),
                    };
                    let mut number = thread;
                    while number < schedules {
                        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            if moves {
                                moved(world, variants, number, |_, _| ())
                            } else {
                                schedule(world, variants, number, |_, _| ())
                            }
                        }));
                        let (tally, verdict, end) = run.unwrap_or_else(|_| {
                            (Tally::default(), Err("a panic".to_owned()), String::new())
                        });
                        found.tally.add(&tally);
                        if let Err(why) = verdict {
                            found.broken.push((number, why));
                        } else if !end.is_empty() {
                            found.stuck.push((number, end));
                        }
                        number += threads;
                    }
                    found
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("a thread"))
            .collect()
    });
    let mut sum = Found {
        tally: Tally::default(),
        broken: Vec::new(),
        stuck: Vec::new(),
    };
    for part in parts {
        sum.tally.add(&part.tally);
        sum.broken.extend(part.broken);
        sum.stuck.extend(part.stuck);
    }
    sum.broken.sort();
    sum.stuck.sort();
    sum
}

fn kinds(broken: &[(u64, String)]) -> BTreeMap<String, u64> {
    let mut kinds = BTreeMap::new();
    for (_, why) in broken {
        let kind = if why.contains("is committed twice") {
            "two entries at one index".to_owned()
        } else {
            why.split(':').next().unwrap_or_default().to_owned()
        };
        *kinds.entry(kind).or_insert(0) += 1;
    }
    kinds
}

fn replay(world: World, variants: Variants, number: u64, moves: bool) -> String {
    let mut lines = format!("{}, schedule {number}, {variants:?}\n", world.name);
    let say = |what: &str, group: &Group| {
        lines.push_str(&format!("{what}\n{}", group.show()));
    };
    let (_, verdict, end) = if moves {
        moved(world, variants, number, say)
    } else {
        schedule(world, variants, number, say)
    };
    lines.push_str(&format!("{verdict:?}\n{end}"));
    lines
}

/// Runs every world and prints what it did. Gives how many schedules broke, how many of them
/// with two entries at one index, and how many groups stood still or never came to rest.
fn attack(variants: Variants, schedules: u64) -> (usize, u64, usize) {
    attack_in(&WORLDS, variants, schedules, false)
}

fn attack_in(
    worlds: &[World],
    variants: Variants,
    schedules: u64,
    moves: bool,
) -> (usize, u64, usize) {
    let (mut broken, mut twice, mut stuck) = (0, 0, 0);
    for &world in worlds {
        let found = sweep(world, variants, schedules, moves);
        println!(
            "ATTACK {}: {} broken {:?}, {} stuck; {:?}",
            world.name,
            found.broken.len(),
            kinds(&found.broken),
            found.stuck.len(),
            found.tally
        );
        for (number, why) in found.broken.iter().take(3) {
            println!("ATTACK broken {number}: {why}");
        }
        for (number, why) in found.stuck.iter().take(6) {
            println!("ATTACK stuck {number}: {why}");
        }
        if let Some((number, _)) = found.broken.iter().find(|(_, why)| why != "a panic") {
            println!("{}", replay(world, variants, *number, moves));
        }
        if let Some((number, _)) = found.stuck.first() {
            println!("{}", replay(world, variants, *number, moves));
        }
        broken += found.broken.len();
        twice += kinds(&found.broken)
            .get("two entries at one index")
            .copied()
            .unwrap_or(0);
        stuck += found.stuck.len();
    }
    println!("ATTACK sum: {broken} broken, {twice} twice, {stuck} stuck");
    (broken, twice, stuck)
}

#[test]
fn attack_the_rule() {
    let (broken, _, stuck) = attack(Variants::default(), seeds() * 200);
    assert_eq!((broken, stuck), (0, 0));
}

#[test]
fn attack_the_leader_before() {
    let (broken, twice, _) = attack(
        Variants::of(&[Variant::ReseededCountsAtOnce]),
        seeds() * 200,
    );
    assert!(broken > 0 && twice > 0, "{broken} broken, {twice} twice");
}

#[test]
fn attack_the_early_word() {
    let (broken, twice, _) = attack(Variants::of(&[Variant::ReseededToldAtOnce]), seeds() * 200);
    assert!(broken > 0, "{broken} broken, {twice} twice");
}

#[test]
fn second_changes_of_any_size() {
    let (broken, _, stuck) = attack_in(&SIZED, Variants::default(), seeds() * 1_000, false);
    assert_eq!((broken, stuck), (0, 0));
}

#[test]
fn second_changes_of_any_size_catch_the_leader_before() {
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    let (broken, twice, _) = attack_in(&SIZED, before, seeds() * 200, false);
    assert!(broken > 0 && twice > 0, "{broken} broken, {twice} twice");
}

#[test]
fn second_changes_of_any_size_catch_the_early_word() {
    let early = Variants::of(&[Variant::ReseededToldAtOnce]);
    let (broken, twice, _) = attack_in(&SIZED, early, seeds() * 200, false);
    assert!(broken > 0, "{broken} broken, {twice} twice");
}

/// One change that brings servers in, with losses, crashes, absences and elections beside it,
/// while snapshots are taken and streamed. What broke, and whether the change ended once
/// everybody heard everybody.
fn moved(
    world: World,
    variants: Variants,
    number: u64,
    mut say: impl FnMut(&str, &Group),
) -> (Tally, Result<(), String>, String) {
    let mut dice = Dice(number ^ 0x0f04_2222);
    let threshold = [1, 2, 3, 5, 1_000][dice.at(5)];
    let numbers = dice.below(1 << 30);
    let mut group = Group::new(world, variants, threshold, numbers, &mut dice);
    let all = group.all();
    let arriving = if dice.one_in(3) && world.spares.len() < world.voters.len() {
        world.spares.to_vec()
    } else {
        dice.pick(world.spares, 1)
    };
    let mut target = if dice.one_in(4) {
        world.voters.to_vec()
    } else {
        dice.pick(world.voters, world.voters.len() - arriving.len())
    };
    target.extend(&arriving);
    target.sort_unstable();
    for _ in 0..1 + dice.below(5) {
        if !group.rests(2 * WINDOW, &mut dice) {
            return (group.tally, Ok(()), "answers without end".to_owned());
        }
        if let Some(leader) = group.newest() {
            group.step(leader, Input::Propose(Bytes::from_static(b"early")));
        }
    }
    say(&format!("threshold {threshold}, wants {target:?}"), &group);
    let whole = |group: &Group, set: &[u64]| {
        let whole = set.iter().filter(|id| !group.servers[id].rebuilt).count();
        whole > set.len() / 2
    };
    let (mut losses, mut writes) = (0, 0);
    for _ in 0..4 + dice.below(26) {
        group.ask(&target);
        let any = dice.one_of(&all).expect("a server");
        let arrives = dice.one_of(&arriving).expect("a server");
        let one = if dice.one_in(3) { any } else { arrives };
        let what = match dice.below(17) {
            0..=5 => {
                let ticks = 1 + dice.below(3);
                group.pass(&all, ticks, &mut dice);
                format!("{ticks} ticks pass among all")
            }
            6..=7 => {
                let ticks = 1 + dice.below(25);
                let among: Vec<u64> = all.iter().copied().filter(|&id| id != any).collect();
                group.pass(&among, ticks, &mut dice);
                format!("{ticks} ticks pass among {among:?}")
            }
            8..=9 => {
                let Some(leader) = group.newest().filter(|&id| id != arrives) else {
                    continue;
                };
                let ticks = 1 + dice.below(6);
                group.pass(&[leader, arrives], ticks, &mut dice);
                format!("{ticks} ticks pass among {leader} and {arrives}")
            }
            10 => {
                let ticks = 1 + dice.below(6);
                group.pass(world.voters, ticks, &mut dice);
                format!("{ticks} ticks pass among the voters")
            }
            11 => {
                let Some(leader) = group.newest() else {
                    continue;
                };
                writes += 1;
                let write = Bytes::from(format!("w{writes}"));
                group.step(leader, Input::Propose(write));
                format!("server {leader} appends w{writes}")
            }
            12..=13 if losses < 3 => {
                let wire = std::mem::take(&mut group.wire);
                group.lose(one);
                group.wire = wire;
                losses += 1;
                format!("server {one} loses its store")
            }
            14 => {
                let when = if dice.one_in(2) {
                    Crash::Before
                } else {
                    Crash::After
                };
                group.servers.get_mut(&one).expect("a server").crash = Some(when);
                format!("server {one} will crash: {when:?} its next batch")
            }
            15 => {
                let half = dice.one_in(2);
                group.restart(one, half);
                format!("server {one} restarts")
            }
            16 => {
                let mut among = dice.some(&all, 2);
                if !among.contains(&any) {
                    among.push(any);
                }
                group.canvass(any, &among, &mut dice);
                format!("server {any} canvasses {among:?}")
            }
            _ => continue,
        };
        say(&what, &group);
        if group.twice.is_some() || group.hasty.is_some() {
            break;
        }
    }
    for server in group.servers.values_mut() {
        server.crash = None;
    }
    group.tally.schedules = 1;
    let mut end = String::new();
    let mut verdict = group.verdict();
    if verdict.is_ok() {
        end = "the change does not end".to_owned();
        let mut again = 0;
        for round in 0..80 {
            if !group.rests(WINDOW, &mut dice) {
                end = "answers without end".to_owned();
                break;
            }
            let done = group.newest().is_some_and(|leader| {
                group.core(leader).is_some_and(|core| {
                    let mut voters: Vec<u64> =
                        core.membership().voters.iter().map(|id| id.0).collect();
                    voters.sort_unstable();
                    voters == target && !core.changing() && core.commit() == core.last_index()
                })
            });
            if done {
                end.clear();
                group.tally.went_on += 1;
                group.tally.late += u64::from(round > 20);
                break;
            }
            again += u64::from(group.ask(&target));
        }
        if end == "the change does not end" {
            if !whole(&group, world.voters) || !whole(&group, &target) {
                group.tally.beyond += 1;
                end.clear();
            } else if group.left_out() {
                group.tally.left_out += 1;
                end.clear();
            } else if group.unfed() {
                group.tally.unfed += 1;
                end.clear();
            } else {
                end = format!("{end}, asked {again} times\n{}", group.show());
            }
        } else if end.is_empty() {
            match group.ends(&mut dice, 60) {
                Err(why) => end = why,
                Ok(true) => {}
                Ok(false) if !whole(&group, &target) => group.tally.beyond += 1,
                Ok(false) => end = format!("no commit\n{}", group.show()),
            }
        }
        say("the end", &group);
        verdict = group.verdict();
    }
    group.tally.changes = group
        .events
        .iter()
        .filter(|(_, e)| matches!(e, TraceEvent::RaftChangeAccepted { .. }))
        .count() as u64;
    (group.tally, verdict, end)
}

impl Group {
    fn newest(&self) -> Option<u64> {
        let leaders = self.all().into_iter().filter(|&id| self.leads(id));
        leaders.max_by_key(|&id| self.core(id).map_or(0, Raft::term))
    }

    /// The operator asks the newest leader for these voters, if it has no change under way.
    fn ask(&mut self, target: &[u64]) -> bool {
        let Some(leader) = self.newest() else {
            return false;
        };
        let idle = self.core(leader).is_some_and(|core| {
            let mut voters: Vec<u64> = core.membership().voters.iter().map(|id| id.0).collect();
            voters.sort_unstable();
            !core.changing() && voters != target
        });
        if idle {
            self.step(leader, Input::Change(ids(target)));
        }
        idle
    }
}

const MOVES: [World; 4] = [WORLDS[2], WORLDS[3], WORLDS[5], SIZED[4]];

#[test]
fn fourth_moves() {
    let (broken, _, stuck) = attack_in(&MOVES, Variants::default(), seeds() * 1_000, true);
    assert_eq!((broken, stuck), (0, 0));
}

#[test]
fn fourth_moves_catch_the_variants() {
    for variant in [Variant::ReseededCountsAtOnce, Variant::ReseededToldAtOnce] {
        println!("FOURTH {variant:?}");
        let (broken, twice, _) = attack_in(&MOVES, Variants::of(&[variant]), seeds() * 100, true);
        assert!(broken > 0, "{broken} broken, {twice} twice");
    }
}

//! An attack on the rule that a server which its configuration leaves out stands (D-213), on
//! the core that also has the fence (D-212) and the start promise (D-215). A trial, never
//! merged.
//!
//! A world is a number. It has six real cores. Around them stands what a server does with a
//! core: a step's batch is durable before anything after it leaves, applies lag behind the
//! commit index, a restart keeps the applied index and forgets the commit index, a log is
//! compacted to a record, a leader streams a checkpoint, a receiver keeps the tail that agrees
//! with it, a store is lost and rebuilt, and in half of the worlds a replica that its range left
//! is deleted and comes back from a checkpoint at or above its removal, with the term and the
//! vote it had (D-211).
//!
//! Asked of every world: one leader a term, every new leader holds every committed entry, one
//! entry per index, no stale read. At the end the servers that are up hear each other. Then a
//! leader comes and stays exactly where the majority rule (D-186) finds one.
#![allow(dead_code, unused, clippy::all)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

const TICK: u64 = 10_000_000;
const ALL: [u64; 6] = [1, 2, 3, 4, 5, 6];
/// How long everybody hears everybody at the end, in ticks.
const CALM: usize = 420;
/// How many worlds one seed has.
const PER_SEED: u64 = 1_000;
/// The first world of this reading. The attack ran 0 and up, and 10,000,000 and up.
const FIRST: u64 = 770_000_000;

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().copied().map(ServerId).collect()
}

/// A small generator, so that a world is a number and the same everywhere.
#[derive(Clone)]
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

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn at(&mut self, length: usize) -> usize {
        self.below(length as u64) as usize
    }

    fn one_of(&mut self, of: &[u64]) -> Option<u64> {
        if of.is_empty() {
            return None;
        }
        let at = self.at(of.len());
        Some(of[at])
    }

    /// `n` of these, in their order.
    fn pick(&mut self, of: &[u64], n: usize) -> Vec<u64> {
        let mut left = of.to_vec();
        while left.len() > n {
            let at = self.at(left.len());
            left.remove(at);
        }
        left
    }
}

/// A point of the log with the configuration in force there: a record, or a checkpoint.
#[derive(Clone, Debug)]
struct Point {
    index: Index,
    term: Term,
    config: Configuration,
}

/// What a disk holds of the group.
#[derive(Clone, Debug)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    record: Option<Point>,
    /// The checkpoint that a stream can read, where the record names one.
    checkpoint: Option<Point>,
    log: Vec<Entry>,
    applied: Index,
    quarantined: bool,
    settled: bool,
    incarnation: u64,
}

impl Store {
    fn fresh(incarnation: u64) -> Self {
        Self {
            term: 0,
            vote: None,
            record: None,
            checkpoint: None,
            log: Vec::new(),
            applied: 0,
            quarantined: false,
            settled: false,
            incarnation,
        }
    }
}

/// What a deleted replica leaves behind (D-211).
#[derive(Clone, Debug)]
struct Mark {
    excluded_at: Index,
    term: Term,
    vote: Option<ServerId>,
}

#[derive(Clone, Copy, Debug)]
enum Job {
    Take,
    Record,
}

struct Place {
    core: Option<Raft>,
    store: Option<Store>,
    mark: Option<Mark>,
    /// Whether its engine was lost and rebuilt.
    lost: bool,
    up: bool,
    /// How far the core asked to apply.
    through: Index,
    job: Option<Job>,
    /// The streams it sends, with the tick at which each is given up.
    streams: BTreeMap<u64, u64>,
    /// When it last heard a leader.
    heard: u64,
    compared: Index,
}

#[derive(Clone, Debug)]
enum Parcel {
    Raft(Message),
    Stream { term: Term, point: Point },
    Installed { index: Index, incarnation: u64 },
    Refused,
}

#[derive(Clone, Debug)]
struct Mail {
    from: u64,
    to: u64,
    due: u64,
    parcel: Parcel,
}

/// How a server stands to its latest configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Voter,
    /// Left out, and the entry that leaves it out is not known to be committed.
    Unknown,
    /// Left out by an entry known to be committed, with a later term in its log above what it
    /// knows: only the second question lets it stand.
    Tail,
    /// Left out, and it knows both.
    Out,
}

fn class(core: &Raft) -> Class {
    if core.membership().is_voter(core.id()) {
        return Class::Voter;
    }
    let known = core.commit().max(core.applied());
    if core.membership_index() > known {
        Class::Unknown
    } else if core.term_at(known) != Some(core.last_term()) {
        Class::Tail
    } else {
        Class::Out
    }
}

macro_rules! tally {
    ($($name:ident),* $(,)?) => {
        /// What worlds did, so that a sweep which did nothing shows.
        #[derive(Clone, Debug, Default)]
        struct Tally { $($name: u64),* }
        impl Tally {
            fn add(&mut self, other: &Self) { $(self.$name += other.$name;)* }
            fn line(&self) -> String {
                let mut out = String::new();
                $(out.push_str(&format!("{} {}, ", stringify!($name), self.$name));)*
                out
            }
        }
    };
}
tally!(
    worlds,
    elections,
    won_by_unknown,
    won_by_tail,
    won_after_a_commit,
    won_after_a_commit_unknown,
    won_never_a_voter,
    told_that_it_is_out,
    stood_unknown,
    stood_tail,
    stood_learner,
    worlds_with_a_tail,
    worlds_with_an_outsider,
    worlds_with_a_silent_tail,
    changes_asked,
    configs_committed,
    configs_cut,
    restarts,
    crashes_before_durable,
    losses,
    reseeded_followers_fenced,
    takes,
    records,
    records_that_name_nobody,
    checkpoints_that_name_nobody,
    installs,
    installs_with_a_tail,
    installs_with_a_tail_left_out,
    installs_joint,
    collected,
    returned,
    refused_below_removal,
    transfers,
    reads_by_lease,
    reads_by_round,
    commits,
);

struct Group {
    shard: bool,
    voters: Vec<u64>,
    /// The servers that a change may name.
    pool: Vec<u64>,
    config: RaftConfig,
    places: BTreeMap<u64, Place>,
    wire: Vec<Mail>,
    cut: BTreeSet<(u64, u64)>,
    now: u64,
    numbers: u64,
    dice: Dice,
    calm: bool,
    delay: u64,
    lossy: u64,
    /// How many messages arrive in a tick at most.
    budget: u64,
    /// Messages stop arriving as soon as this server leads.
    stop_at: Option<u64>,
    tail_seen: bool,
    /// One in how many ticks a leader that may is asked for another change; 0 for never.
    eager: u64,
    committed: BTreeMap<Index, Entry>,
    /// The term of the leader that committed each index.
    committed_in: BTreeMap<Index, Term>,
    leaders: BTreeMap<Term, u64>,
    asked: Vec<Index>,
    crashes: Option<u64>,
    wrong: Option<String>,
    tally: Tally,
    say: bool,
    said: Vec<String>,
    todo: VecDeque<(u64, Input)>,
}

fn brief(entry: &Entry) -> String {
    let what = match &entry.payload {
        Payload::Noop => "-".to_owned(),
        Payload::Command(_) => "w".to_owned(),
        Payload::Config(config) => named(config),
    };
    format!("{}:{what}@{}", entry.index, entry.term)
}

fn named(config: &Configuration) -> String {
    let list = |set: &[ServerId]| -> String { set.iter().map(|id| id.0.to_string()).collect() };
    match &config.new_voters {
        Some(new) => format!("{}>{}", list(&config.voters), list(new)),
        None => format!("[{}]", list(&config.voters)),
    }
}

impl Group {
    fn new(shard: bool, voters: &[u64], pool: &[u64], config: RaftConfig, number: u64) -> Self {
        let mut dice = Dice(number.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ 0x5bd1_e995);
        let numbers = dice.below(1 << 40);
        let mut group = Self {
            shard,
            voters: voters.to_vec(),
            pool: pool.to_vec(),
            config,
            places: BTreeMap::new(),
            wire: Vec::new(),
            cut: BTreeSet::new(),
            now: 100,
            numbers,
            dice,
            calm: true,
            delay: 0,
            lossy: 0,
            budget: 400,
            stop_at: None,
            tail_seen: false,
            eager: 0,
            committed: BTreeMap::new(),
            committed_in: BTreeMap::new(),
            leaders: BTreeMap::new(),
            asked: Vec::new(),
            crashes: None,
            wrong: None,
            tally: Tally::default(),
            say: false,
            said: Vec::new(),
            todo: VecDeque::new(),
        };
        for id in ALL {
            // On a node of the shard layer a server outside the configuration is a placeholder,
            // which runs no core. The one-group server runs one that names nobody.
            let held = !shard || voters.contains(&id);
            group.places.insert(
                id,
                Place {
                    core: None,
                    store: held.then(|| Store::fresh(1)),
                    mark: None,
                    lost: false,
                    up: true,
                    through: 0,
                    job: None,
                    streams: BTreeMap::new(),
                    heard: 0,
                    compared: 0,
                },
            );
            if held {
                group.start(id);
            }
        }
        group
    }

    fn clock(&self) -> u64 {
        self.now * TICK
    }

    fn core(&self, id: u64) -> Option<&Raft> {
        self.places[&id].core.as_ref()
    }

    fn note(&mut self, text: impl FnOnce() -> String) {
        if self.say {
            let text = text();
            self.said.push(format!("t{} {text}", self.now));
        }
    }

    /// A core over what the disk of `id` holds.
    fn start(&mut self, id: u64) {
        self.numbers += 1;
        let seed = id * 7919 + self.numbers;
        let initial = if self.voters.contains(&id) {
            Configuration::of(&ids(&self.voters))
        } else {
            Configuration::default()
        };
        let config = self.config.clone();
        let now = self.now;
        let place = self.places.get_mut(&id).expect("a place");
        let store = place.store.clone().expect("a store");
        let (index, term, at) = match &store.record {
            Some(point) => (point.index, point.term, Some(point.config.clone())),
            None => (0, 0, None),
        };
        let log: Vec<Entry> = store
            .log
            .iter()
            .filter(|entry| entry.index > index)
            .cloned()
            .collect();
        let mut core = Raft::restore_compacted(
            ServerId(id),
            initial,
            config,
            seed,
            store.term,
            store.vote,
            index,
            term,
            at,
            log,
            store.quarantined,
        );
        core.step(Input::Applied(store.applied));
        place.core = Some(core);
        place.through = 0;
        place.job = None;
        place.streams.clear();
        place.heard = now;
        place.compared = 0;
    }

    fn restart(&mut self, id: u64) {
        if self.places[&id].store.is_some() {
            self.start(id);
        }
    }

    /// The disk of `id` is lost, and a re-seed builds an empty one.
    fn lose(&mut self, id: u64) {
        self.numbers += 1;
        let incarnation = 1_000 + self.numbers;
        let placed = !self.shard || self.voters.contains(&id);
        let place = self.places.get_mut(&id).expect("a place");
        place.lost = true;
        place.mark = None;
        place.core = None;
        place.job = None;
        place.streams.clear();
        place.store = placed.then(|| Store {
            quarantined: true,
            ..Store::fresh(incarnation)
        });
        self.tally.losses += 1;
        if placed {
            self.start(id);
        }
    }

    fn step(&mut self, id: u64, input: Input) {
        self.todo.push_back((id, input));
        while let Some((id, input)) = self.todo.pop_front() {
            self.step_one(id, input);
        }
    }

    fn step_one(&mut self, id: u64, input: Input) {
        let place = self.places.get_mut(&id).expect("a place");
        let Some(core) = place.core.as_mut() else {
            return;
        };
        let stands = class(core);
        let quarantined = core.quarantined();
        let led = core.role() == Role::Leader;
        let outputs = core.step(input);
        self.tally.told_that_it_is_out +=
            u64::from(!led && stands == Class::Unknown && class(core) == Class::Out);
        self.tail_seen |= !quarantined && class(core) == Class::Tail;
        if self.crashes == Some(id) && outputs.iter().any(|o| matches!(o, Output::Persist(_))) {
            // The batch is a step's first output, so nothing of this step has happened.
            self.crashes = None;
            self.tally.crashes_before_durable += 1;
            self.note(|| format!("server {id} crashes before its batch is durable"));
            self.restart(id);
            return;
        }
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    let place = self.places.get_mut(&id).expect("a place");
                    let store = place.store.as_mut().expect("a store");
                    store.term = persist.term;
                    store.vote = persist.vote;
                    if let Some(from) = persist.truncate_from {
                        let gone = store
                            .log
                            .iter()
                            .filter(|e| e.index >= from && matches!(e.payload, Payload::Config(_)))
                            .count();
                        self.tally.configs_cut += gone as u64;
                        store.log.retain(|entry| entry.index < from);
                    }
                    store.log.extend(persist.append.iter().cloned());
                    if let Some(to) = persist.compact_to {
                        store.log.retain(|entry| entry.index > to);
                    }
                }
                Output::Send { to, message } => self.send(id, to.0, message),
                Output::Apply { through } => {
                    self.compare(id, through);
                    let place = self.places.get_mut(&id).expect("a place");
                    place.through = place.through.max(through);
                }
                Output::Trace(event) => match &event {
                    TraceEvent::RaftLeader { term, .. } => {
                        let term = *term;
                        self.tally.elections += 1;
                        match stands {
                            Class::Unknown => self.tally.won_by_unknown += 1,
                            Class::Tail | Class::Out => self.tally.won_by_tail += 1,
                            Class::Voter => {}
                        }
                        self.note(|| format!("server {id} leads term {term}, as {stands:?}"));
                        self.elected(id, term);
                    }
                    TraceEvent::RaftTerm { role, .. } if *role == "pre-candidate" => {
                        match stands {
                            Class::Unknown => self.tally.stood_unknown += 1,
                            Class::Tail => self.tally.stood_tail += 1,
                            Class::Out => self.tally.stood_learner += 1,
                            Class::Voter => {}
                        }
                        self.note(|| format!("server {id} asks for a pre-vote, as {stands:?}"));
                    }
                    _ => {}
                },
                Output::Snapshot(SnapshotAction::Take) => {
                    self.places.get_mut(&id).expect("a place").job = Some(Job::Take);
                }
                Output::Snapshot(SnapshotAction::Record) => {
                    self.places.get_mut(&id).expect("a place").job = Some(Job::Record);
                }
                Output::Snapshot(SnapshotAction::Install { to, index, .. }) => {
                    let now = self.now;
                    let place = self.places.get_mut(&id).expect("a place");
                    let term = place.core.as_ref().expect("a core").term();
                    let point = place
                        .store
                        .as_ref()
                        .and_then(|store| store.checkpoint.clone())
                        .filter(|point| point.index == index);
                    match point {
                        Some(point) => {
                            place.streams.insert(to.0, now + 30);
                            self.post(id, to.0, Parcel::Stream { term, point });
                        }
                        None => {
                            let retake = place.job.is_none();
                            self.todo
                                .push_back((id, Input::SnapshotFailed { to, retake }));
                        }
                    }
                }
                Output::ReadReady {
                    id: read,
                    index,
                    lease,
                } => {
                    let floor = self.asked[read as usize];
                    if lease {
                        self.tally.reads_by_lease += 1;
                    } else {
                        self.tally.reads_by_round += 1;
                    }
                    if index < floor && self.wrong.is_none() {
                        self.wrong = Some(format!(
                            "a stale read: server {id} served read {read} at {index}, lease \
                             {lease}, and {floor} was committed when it was asked"
                        ));
                    }
                }
                Output::ReadDropped { .. } | Output::Rejected { .. } => {}
            }
        }
        let _ = quarantined;
    }

    fn send(&mut self, from: u64, to: u64, mut message: Message) {
        let clock = self.clock();
        let own = self.places[&from]
            .store
            .as_ref()
            .map_or(0, |store| store.incarnation);
        match &mut message {
            Message::AppendEntries { sent, .. } => *sent = clock,
            Message::AppendEntriesResponse {
                incarnation, local, ..
            } => {
                *incarnation = own;
                *local = clock;
            }
            _ => {}
        }
        self.post(from, to, Parcel::Raft(message));
    }

    fn post(&mut self, from: u64, to: u64, parcel: Parcel) {
        let wait = if self.delay == 0 {
            0
        } else {
            let most = self.delay + 1;
            self.dice.below(most)
        };
        let due = self.now + wait;
        self.wire.push(Mail {
            from,
            to,
            due,
            parcel,
        });
    }

    /// Compares what `id` learned to be committed with what anyone learned before.
    fn compare(&mut self, id: u64, through: Index) {
        let place = self.places.get_mut(&id).expect("a place");
        let core = place.core.as_ref().expect("a core");
        let from = place.compared.max(core.snapshot().0) + 1;
        for index in from..=through {
            let Some(entry) = core.entry(index) else {
                self.wrong.get_or_insert(format!(
                    "server {id} commits {index}, which it does not hold"
                ));
                break;
            };
            match self.committed.get(&index) {
                None => {
                    self.tally.commits += 1;
                    if matches!(entry.payload, Payload::Config(_)) {
                        self.tally.configs_committed += 1;
                    }
                    self.committed.insert(index, entry.clone());
                    // The leader is always the first to say it, so this is its term.
                    self.committed_in.insert(index, core.term());
                }
                Some(known) if known == entry => {}
                Some(known) => {
                    let why = format!(
                        "index {index} is committed twice: {} and {} by server {id}",
                        brief(known),
                        brief(entry)
                    );
                    self.wrong.get_or_insert(why);
                }
            }
        }
        place.compared = place.compared.max(through);
    }

    /// One leader a term, and it holds every entry that was committed in an earlier term. A
    /// candidate can win an old term late, on votes that were long under way: it owes
    /// nothing of a later term.
    fn elected(&mut self, id: u64, term: Term) {
        if let Some(other) = self.leaders.insert(term, id) {
            self.wrong
                .get_or_insert(format!("term {term} has two leaders: {other} and {id}"));
        }
        let core = self.places[&id].core.as_ref().expect("a core");
        if !core.membership().is_voter(core.id()) {
            let at = core.membership_index();
            let past = self
                .committed
                .keys()
                .next_back()
                .is_some_and(|&last| last > at);
            self.tally.won_after_a_commit += u64::from(past);
            self.tally.won_after_a_commit_unknown +=
                u64::from(past && core.commit().max(core.applied()) < at);
            let named_once = self.voters.contains(&id)
                || self.committed.values().any(|entry| {
                    matches!(&entry.payload,
                    Payload::Config(config) if config.is_voter(core.id()))
                });
            self.tally.won_never_a_voter += u64::from(!named_once);
        }
        let floor = core.snapshot().0;
        for (&index, entry) in &self.committed {
            if index > floor && self.committed_in[&index] < term && core.entry(index) != Some(entry)
            {
                self.wrong.get_or_insert(format!(
                    "leader {id} of term {term} misses the committed {}",
                    brief(entry)
                ));
                break;
            }
        }
    }

    fn deliver(&mut self, mail: Mail) {
        let Mail {
            from, to, parcel, ..
        } = mail;
        if !self.places[&to].up {
            return;
        }
        match parcel {
            Parcel::Raft(message) => {
                if self.places[&to].core.is_none() {
                    self.unheld(from, to, message);
                    return;
                }
                if matches!(
                    message,
                    Message::AppendEntries { .. } | Message::TimeoutNow { .. }
                ) {
                    self.places.get_mut(&to).expect("a place").heard = self.now;
                }
                let now = self.clock();
                self.step(
                    to,
                    Input::Message {
                        from: ServerId(from),
                        message,
                        now,
                    },
                );
            }
            Parcel::Stream { term, point } => self.stream(from, to, term, point),
            Parcel::Installed { index, incarnation } => {
                let place = self.places.get_mut(&to).expect("a place");
                if place.streams.remove(&from).is_some() {
                    self.step(
                        to,
                        Input::SnapshotInstalled {
                            to: ServerId(from),
                            index,
                            incarnation,
                        },
                    );
                }
            }
            Parcel::Refused => {
                let place = self.places.get_mut(&to).expect("a place");
                if place.streams.remove(&from).is_some() {
                    self.step(
                        to,
                        Input::SnapshotFailed {
                            to: ServerId(from),
                            retake: true,
                        },
                    );
                }
            }
        }
    }

    /// What a placeholder does with a message: it asks a leader for a checkpoint, and it gives
    /// no vote.
    fn unheld(&mut self, from: u64, to: u64, message: Message) {
        if let Message::AppendEntries {
            term, prev_index, ..
        } = message
        {
            let reseeded = self.places[&to].lost;
            self.send(
                to,
                from,
                Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: true,
                },
            );
        }
    }

    /// The configuration in force at `index` by the committed entries, with its own index.
    fn configured_at(&self, index: Index) -> (Index, Configuration) {
        self.committed
            .range(..=index)
            .rev()
            .find_map(|(&at, entry)| match &entry.payload {
                Payload::Config(config) => Some((at, config.clone())),
                _ => None,
            })
            .unwrap_or_else(|| (0, Configuration::of(&ids(&self.voters))))
    }

    /// A finished stream of `point` arrives at `to`.
    fn stream(&mut self, from: u64, to: u64, term: Term, point: Point) {
        self.numbers += 1;
        let fresh = 1_000 + self.numbers;
        // The checkpoint is of committed entries only.
        let true_term = self.committed.get(&point.index).map(|entry| entry.term);
        // A one-group joiner starts with a configuration that names nobody. Its record says so
        // too while no configuration entry lies at or below it. Counted, not judged.
        let nobody = point.config.voters.is_empty();
        self.tally.checkpoints_that_name_nobody += u64::from(nobody);
        if true_term != Some(point.term)
            || (!nobody && self.configured_at(point.index).1 != point.config)
        {
            self.wrong.get_or_insert(format!(
                "a checkpoint at {} of term {} with {} is not what was committed",
                point.index,
                point.term,
                named(&point.config)
            ));
            return;
        }
        let index = point.index;
        let now = self.now;
        let place = self.places.get_mut(&to).expect("a place");
        place.heard = now;
        let mut kept = 0;
        let mut came_back = false;
        match place.store.clone() {
            None => {
                let (hard, vote) = match &place.mark {
                    Some(mark) if index < mark.excluded_at => {
                        self.tally.refused_below_removal += 1;
                        self.post(to, from, Parcel::Refused);
                        return;
                    }
                    Some(mark) if mark.term >= term => (mark.term, mark.vote),
                    _ => (term, None),
                };
                came_back = place.mark.take().is_some();
                place.store = Some(Store {
                    term: hard,
                    vote,
                    record: Some(point.clone()),
                    checkpoint: None,
                    log: Vec::new(),
                    applied: index,
                    quarantined: place.lost,
                    settled: false,
                    incarnation: fresh,
                });
            }
            Some(store) => {
                if term < store.term {
                    return;
                }
                if store.applied >= index {
                    let incarnation = store.incarnation;
                    self.post(to, from, Parcel::Installed { index, incarnation });
                    return;
                }
                let core = place.core.as_ref().expect("a core");
                let tail: Vec<Entry> = if core.term_at(index) == Some(point.term) {
                    (index + 1..=core.last_index())
                        .filter_map(|at| core.entry(at).cloned())
                        .collect()
                } else {
                    Vec::new()
                };
                kept = tail.len();
                place.store = Some(Store {
                    record: Some(point.clone()),
                    checkpoint: None,
                    log: tail,
                    applied: index,
                    ..store
                });
            }
        }
        self.start(to);
        let core = self.places[&to].core.as_ref().expect("a core");
        let stands = class(core);
        self.tally.installs += 1;
        self.tally.returned += u64::from(came_back);
        self.tally.installs_joint += u64::from(point.config.new_voters.is_some());
        if kept > 0 {
            self.tally.installs_with_a_tail += 1;
            if stands != Class::Voter {
                self.tally.installs_with_a_tail_left_out += 1;
            }
        }
        self.note(|| {
            format!(
                "server {to} installs {index} with {}, a tail of {kept}",
                named(&point.config)
            )
        });
        let incarnation = self.places[&to]
            .store
            .as_ref()
            .expect("a store")
            .incarnation;
        self.post(to, from, Parcel::Installed { index, incarnation });
    }

    /// The tasks beside a core: the applies, a take or a record, and streams that ran out.
    fn work(&mut self, id: u64) {
        let slow = !self.calm;
        let place = &self.places[&id];
        let Some(core) = &place.core else { return };
        let applied = core.applied();
        if place.through > applied {
            let through = place.through;
            if !(slow && self.dice.one_in(3)) {
                let next = if slow && self.dice.one_in(2) {
                    applied + 1
                } else {
                    through
                };
                let place = self.places.get_mut(&id).expect("a place");
                place.store.as_mut().expect("a store").applied = next;
                self.step(id, Input::Applied(next));
            }
        }
        if let Some(job) = self.places[&id].job {
            if !(slow && self.dice.one_in(2)) {
                self.job(id, job);
            }
        }
        let now = self.now;
        let late: Vec<u64> = self.places[&id]
            .streams
            .iter()
            .filter(|(_, until)| **until <= now)
            .map(|(&to, _)| to)
            .collect();
        for to in late {
            let place = self.places.get_mut(&id).expect("a place");
            place.streams.remove(&to);
            self.step(
                id,
                Input::SnapshotFailed {
                    to: ServerId(to),
                    retake: false,
                },
            );
        }
    }

    fn job(&mut self, id: u64, job: Job) {
        let place = self.places.get_mut(&id).expect("a place");
        place.job = None;
        let Some(core) = &place.core else { return };
        let index = core.applied();
        if index == 0 {
            self.step(
                id,
                Input::SnapshotFailed {
                    to: ServerId(id),
                    retake: true,
                },
            );
            return;
        }
        let Some(term) = core.term_at(index) else {
            self.wrong.get_or_insert(format!(
                "server {id} no longer holds {index}, which it applied"
            ));
            return;
        };
        let point = Point {
            index,
            term,
            config: core.applied_membership(),
        };
        self.tally.records_that_name_nobody += u64::from(point.config.voters.is_empty());
        let store = place.store.as_mut().expect("a store");
        store.record = Some(point.clone());
        store.checkpoint = match job {
            Job::Take => Some(point),
            Job::Record => None,
        };
        match job {
            Job::Take => self.tally.takes += 1,
            Job::Record => self.tally.records += 1,
        }
        self.step(id, Input::SnapshotTaken { index, term });
    }

    fn tick(&mut self, id: u64) {
        if !self.places[&id].up || self.places[&id].core.is_none() {
            return;
        }
        self.step(id, Input::Tick);
        self.work(id);
    }

    /// What is due between these servers arrives, and what it causes.
    fn mail(&mut self, among: &[u64], frozen: &[u64]) {
        for _ in 0..self.budget {
            if self.stop_at.is_some_and(|id| self.leads(id)) {
                break;
            }
            let now = self.now;
            let ready: Vec<usize> = self
                .wire
                .iter()
                .enumerate()
                .filter(|(_, mail)| {
                    mail.due <= now
                        && among.contains(&mail.from)
                        && among.contains(&mail.to)
                        && !frozen.contains(&mail.to)
                        && !self.cut.contains(&(mail.from, mail.to))
                })
                .map(|(at, _)| at)
                .collect();
            if ready.is_empty() || self.wrong.is_some() {
                break;
            }
            let at = if !self.calm && self.dice.one_in(4) {
                ready[self.dice.at(ready.len())]
            } else {
                ready[0]
            };
            let mail = self.wire.remove(at);
            if !self.calm {
                if self.dice.below(100) < self.lossy {
                    continue;
                }
                if self.dice.one_in(if late() { 5 } else { 40 }) {
                    let mut copy = mail.clone();
                    if late() {
                        copy.due = now + self.dice.below(60);
                    }
                    self.wire.push(copy);
                }
            }
            self.deliver(mail);
        }
    }

    /// The leaders in office, whoever still thinks so.
    fn leading(&self) -> Vec<u64> {
        ALL.into_iter()
            .filter(|&id| {
                self.places[&id].up
                    && self
                        .core(id)
                        .is_some_and(|core| core.role() == Role::Leader)
            })
            .collect()
    }

    fn leads(&self, id: u64) -> bool {
        self.places[&id].up
            && self
                .core(id)
                .is_some_and(|core| core.role() == Role::Leader)
    }

    /// Only so many messages arrive, and no time passes.
    fn trickle(&mut self, count: u64, among: &[u64]) {
        let budget = std::mem::replace(&mut self.budget, count);
        self.mail(among, &[]);
        self.budget = budget;
    }

    fn set_up(&mut self, id: u64, up: bool) {
        let place = self.places.get_mut(&id).expect("a place");
        let was = std::mem::replace(&mut place.up, up);
        if up && !was {
            self.restart(id);
        }
        self.note(|| format!("server {id} is up: {up}"));
    }

    fn newest_leader(&self) -> Option<u64> {
        self.leading()
            .into_iter()
            .max_by_key(|&id| self.core(id).map_or(0, Raft::term))
    }

    /// The voters a change asks for: often one server in the place of another.
    fn target(&mut self, leader: u64) -> Vec<ServerId> {
        let pool = self.pool.clone();
        let voters: Vec<u64> = self.core(leader).map_or_else(Vec::new, |core| {
            core.membership().voters.iter().map(|id| id.0).collect()
        });
        if self.dice.one_in(2) && !voters.is_empty() {
            let mut target = voters.clone();
            let out = self.dice.at(target.len());
            let others: Vec<u64> = pool
                .iter()
                .copied()
                .filter(|id| !voters.contains(id))
                .collect();
            match self.dice.below(6) {
                0 if target.len() > 1 => {
                    target.remove(out);
                }
                1 if target.len() < 4 => target.extend(self.dice.one_of(&others)),
                _ => {
                    if let Some(new) = self.dice.one_of(&others) {
                        target[out] = new;
                    }
                }
            }
            target.sort_unstable();
            return ids(&target);
        }
        let size = match self.dice.below(10) {
            0 => 1,
            1 | 2 => 2,
            3..=8 => 3,
            _ => 4,
        };
        let target = self.dice.pick(&pool, size);
        ids(&target)
    }

    fn change(&mut self, leader: u64) {
        let target = self.target(leader);
        self.tally.changes_asked += 1;
        self.note(|| {
            let list: Vec<u64> = target.iter().map(|id| id.0).collect();
            format!("server {leader} is asked for the voters {list:?}")
        });
        self.step(leader, Input::Change(target));
    }

    /// Ticks for everybody but the frozen, and mail among these.
    fn pass(&mut self, ticks: u64, among: &[u64], frozen: &[u64]) {
        for _ in 0..ticks {
            self.now += 1;
            for id in ALL {
                if !frozen.contains(&id) {
                    self.tick(id);
                }
            }
            if self.eager > 0 && self.dice.one_in(self.eager) {
                let ready: Vec<u64> = self
                    .leading()
                    .into_iter()
                    .filter(|&id| {
                        !frozen.contains(&id) && self.core(id).is_some_and(|c| !c.changing())
                    })
                    .collect();
                if let Some(leader) = self.dice.one_of(&ready) {
                    self.change(leader);
                }
            }
            self.mail(among, frozen);
            if self.wrong.is_some() {
                return;
            }
        }
    }

    /// Everything that is due arrives or is lost, as `through` says. What goes to a frozen
    /// server waits.
    fn flow(&mut self, frozen: &[u64], through: &dyn Fn(&Mail) -> bool) {
        for _ in 0..400 {
            let now = self.now;
            let next = self
                .wire
                .iter()
                .position(|mail| mail.due <= now && !frozen.contains(&mail.to));
            let Some(at) = next else { return };
            let mail = self.wire.remove(at);
            if through(&mail) {
                self.deliver(mail);
            }
            if self.wrong.is_some() {
                return;
            }
        }
    }

    /// Ticks for everybody but the frozen, and only the mail that `through` lets through.
    fn pass_where(&mut self, ticks: u64, frozen: &[u64], through: &dyn Fn(&Mail) -> bool) {
        for _ in 0..ticks {
            self.now += 1;
            for id in ALL {
                if !frozen.contains(&id) {
                    self.tick(id);
                }
            }
            self.flow(frozen, through);
            if self.wrong.is_some() {
                return;
            }
        }
    }

    /// Deletes a replica that its range left, on the word of the leader (D-211).
    fn collect(&mut self) {
        let Some(leader) = self.newest_leader() else {
            return;
        };
        let core = self.core(leader).expect("a leader");
        if core.changing() {
            return;
        }
        let (excluded_at, config) = self.configured_at(core.applied());
        let latest = core.membership().members();
        for id in ALL {
            if id == leader
                || config.members().contains(&ServerId(id))
                || latest.contains(&ServerId(id))
            {
                continue;
            }
            let now = self.now;
            let place = self.places.get_mut(&id).expect("a place");
            let (Some(core), Some(store)) = (&place.core, &place.store) else {
                continue;
            };
            if !place.up
                || core.role() == Role::Leader
                || core.commit() > core.applied()
                || excluded_at < core.membership_index()
                || now < place.heard + 20
            {
                continue;
            }
            place.mark = Some(Mark {
                excluded_at,
                term: store.term,
                vote: store.vote,
            });
            place.core = None;
            place.store = None;
            place.job = None;
            place.streams.clear();
            self.tally.collected += 1;
            self.note(|| format!("server {id} deletes its replica, removed at {excluded_at}"));
        }
    }

    fn able(&self, id: u64) -> bool {
        let place = &self.places[&id];
        place.up && place.core.as_ref().is_some_and(|core| !core.quarantined())
    }

    /// The majority rule: whether some server's own configuration has, in each of its sets, a
    /// majority of able servers whose logs are no better than its own (D-186).
    fn live(&self) -> bool {
        let end = |id: u64| {
            self.core(id)
                .map_or((0, 0), |core| (core.last_term(), core.last_index()))
        };
        ALL.into_iter().filter(|&id| self.able(id)).any(|id| {
            let config = self.core(id).expect("able").membership();
            let enough = |set: &[ServerId]| {
                let count = set
                    .iter()
                    .filter(|voter| self.able(voter.0) && end(voter.0) <= end(id))
                    .count();
                count * 2 > set.len()
            };
            enough(&config.voters) && config.new_voters.as_deref().is_none_or(enough)
        })
    }

    /// Whether the best log is on a server that its own latest configuration leaves out.
    fn best_is_left_out(&self) -> Option<Class> {
        ALL.into_iter()
            .filter(|&id| self.able(id))
            .max_by_key(|&id| {
                let core = self.core(id).expect("able");
                (core.last_term(), core.last_index())
            })
            .map(|id| class(self.core(id).expect("able")))
    }

    fn show(&self) -> String {
        let mut out = String::new();
        for id in ALL {
            let place = &self.places[&id];
            match (&place.core, &place.store) {
                (Some(core), Some(store)) => {
                    let log: Vec<String> = core.log().iter().map(brief).collect();
                    out.push_str(&format!(
                        "    {id}{} {:?} term {} vote {:?} {:?}{} snap {}@{} commit {} applied {} \
                         in force {} from {}: {}\n",
                        if place.up { "" } else { " down" },
                        core.role(),
                        core.term(),
                        core.vote().map(|vote| vote.0),
                        class(core),
                        if core.quarantined() {
                            " quarantined"
                        } else {
                            ""
                        },
                        core.snapshot().0,
                        core.snapshot().1,
                        core.commit(),
                        core.applied(),
                        named(core.membership()),
                        core.membership_index(),
                        log.join(" ")
                    ));
                    let _ = store;
                }
                _ => out.push_str(&format!("    {id} holds nothing, mark {:?}\n", place.mark)),
            }
        }
        out
    }

    fn say_state(&mut self, what: &str) {
        if self.say {
            let show = self.show();
            self.said.push(format!("t{} {what}\n{show}", self.now));
        }
    }
}

/// What became of a world.
#[derive(Clone, Debug, Default)]
struct End {
    number: u64,
    /// The majority rule at the start of the calm, and at its end.
    live: bool,
    live_end: bool,
    /// The longest time without a leader in the calm.
    gap: u64,
    /// A leader was there at the end, and committed a write.
    leads: bool,
    /// The best log was on a server that is left out: by an entry it does not know to be
    /// committed, or by the second question only.
    ahead_unknown: bool,
    ahead_tail: bool,
    /// When the first leader came and when the last one did, in ticks of the calm.
    first: Option<u64>,
    last: u64,
    /// How many times the lead moved in the calm after its first leader.
    moves: u64,
    /// The leader that came first in the calm was left out.
    left_out_first: bool,
    wrong: Option<String>,
    tally: Tally,
    said: Vec<String>,
}

/// A change removes a server, which holds the new configuration and does not know that it is
/// committed. Perhaps the leader starts to add it back. The leader falls silent, and the
/// server wins a term from outside. Its first entry reaches some of the others, or none.
fn outsider(group: &mut Group, dice: &mut Dice) {
    let all = ALL.to_vec();
    group.calm = true;
    let Some(leader) = group.newest_leader() else {
        group.calm = false;
        return;
    };
    let voters: Vec<u64> = group.core(leader).map_or_else(Vec::new, |core| {
        core.membership().voters.iter().map(|id| id.0).collect()
    });
    let spares: Vec<u64> = group
        .pool
        .iter()
        .copied()
        .filter(|id| !voters.contains(id))
        .collect();
    let out = voters.iter().copied().filter(|&id| id != leader).max();
    let (Some(out), Some(spare)) = (out, dice.one_of(&spares)) else {
        group.calm = false;
        return;
    };
    let mut target: Vec<u64> = voters.iter().copied().filter(|&id| id != out).collect();
    if !dice.one_in(4) {
        target.push(spare);
    }
    target.sort_unstable();
    group.step(leader, Input::Change(ids(&target)));
    for _ in 0..60 {
        group.pass(1, &all, &[]);
        let done = group.core(leader).is_some_and(|core| {
            core.membership().new_voters.is_none()
                && !core.membership().is_voter(ServerId(out))
                && core.commit() >= core.membership_index()
        });
        if done {
            break;
        }
    }
    group.say_state(&format!("server {out} was replaced"));
    if dice.one_in(2) {
        // It is added again, and some of the messages of that arrive.
        let mut back = target.clone();
        if dice.one_in(2) && back.len() > 1 {
            back.retain(|&id| id != spare);
        }
        back.push(out);
        back.sort_unstable();
        group.step(leader, Input::Change(ids(&back)));
        let some = dice.below(16);
        group.trickle(some, &all);
        group.say_state("some messages of a change that adds it back");
    }
    if dice.one_in(2) {
        group.wire.clear();
    }
    group.stop_at = Some(out);
    for _ in 0..45 {
        group.pass(1, &all, &[leader]);
        if group.leads(out) {
            break;
        }
    }
    group.stop_at = None;
    if group.leads(out) {
        group.tally.worlds_with_an_outsider += 1;
        if !dice.one_in(4) {
            group.wire.retain(|mail| mail.from != out);
        }
        group.say_state(&format!("server {out} won from outside"));
        group.calm = false;
        let rest: Vec<u64> = all.iter().copied().filter(|&id| id != out).collect();
        group.budget = if dice.one_in(2) {
            1 + dice.below(8)
        } else {
            400
        };
        let ticks = dice.below(30);
        group.pass(ticks, &rest, &[]);
        group.budget = 400;
        group.say_state("the others go on without it");
    }
    group.calm = false;
}

/// Changes of which some messages arrive. Then something ends, and there is time for an
/// election among some of the servers.
fn cuts(group: &mut Group, dice: &mut Dice, losses: &mut u64) {
    let all = ALL.to_vec();
    for _ in 0..3 + dice.below(8) {
        if group.wrong.is_some() {
            return;
        }
        let leading = group.leading();
        if let Some(leader) = dice.one_of(&leading) {
            if dice.one_in(6) {
                group.step(leader, Input::Propose(Bytes::from_static(b"w")));
            }
            if dice.one_in(8) {
                let to = dice.one_of(&all).expect("a server");
                group.tally.transfers += 1;
                group.step(leader, Input::Transfer(ServerId(to)));
                group.note(|| format!("server {leader} is asked to hand over to {to}"));
            }
            if !dice.one_in(5) {
                group.change(leader);
            }
            for _ in 0..dice.below(4) {
                let among = if dice.one_in(2) {
                    all.clone()
                } else {
                    let size = 2 + dice.at(4);
                    dice.pick(&all, size)
                };
                let some = dice.below(9);
                group.trickle(some, &among);
                if dice.one_in(3) {
                    group.pass(1, &among, &[]);
                }
            }
            group.say_state("some messages arrived");
        }
        let any = dice.one_of(&all).expect("a server");
        match (dice.below(9), group.newest_leader()) {
            (0..=2, Some(leader)) => group.set_up(leader, false),
            (3, Some(leader)) => {
                group.tally.restarts += 1;
                group.restart(leader);
                group.note(|| format!("server {leader} restarts"));
            }
            (4, _) => {
                group.tally.restarts += 1;
                group.restart(any);
                group.note(|| format!("server {any} restarts"));
            }
            (5, _) => {
                let up = group.places[&any].up;
                group.set_up(any, !up);
            }
            (6, _) if *losses > 0 => {
                *losses -= 1;
                group.lose(any);
                group.note(|| format!("server {any} loses its disk"));
            }
            (7, _) => group.crashes = Some(any),
            _ => {}
        }
        if dice.one_in(2) {
            group.wire.retain(|_| !dice.one_in(2));
        }
        let size = 2 + dice.at(5);
        let among = dice.pick(&all, size);
        let frozen: Vec<u64> = all
            .iter()
            .copied()
            .filter(|id| !among.contains(id) && dice.one_in(2))
            .collect();
        let ticks = [2, 12, 22, 35][dice.at(4)];
        group.budget = if dice.one_in(3) {
            1 + dice.below(10)
        } else {
            400
        };
        group.pass(ticks, &among, &frozen);
        group.budget = 400;
        group.say_state(&format!("{ticks} ticks among {among:?}, frozen {frozen:?}"));
        if group.shard && dice.one_in(3) {
            group.collect();
        }
        for id in ALL {
            if !group.places[&id].up && dice.one_in(2) {
                group.set_up(id, true);
            }
        }
        let over = group.wire.len().saturating_sub(60);
        group.wire.drain(..over);
    }
}

fn world(number: u64, variants: Variants, say: bool) -> End {
    let mut dice = Dice(number ^ 0x00a7_7ac4);
    let shard = dice.one_in(2);
    let kind = dice.below(3);
    // A third of the worlds stay close to the shapes that need three things at once: few
    // servers, one entry a message.
    let narrow = dice.one_in(3) || kind == 2;
    let voters: Vec<u64> = match dice.below(8) {
        0 => vec![1],
        1 => vec![1, 2],
        2 => vec![1, 2, 3, 4],
        _ => vec![1, 2, 3],
    };
    let voters = if narrow { vec![1, 2, 3] } else { voters };
    let pool: Vec<u64> = if narrow || dice.one_in(2) {
        vec![1, 2, 3, 4]
    } else {
        ALL.to_vec()
    };
    let max_batch = if narrow {
        1 + dice.below(2) as usize
    } else {
        [1, 2, 3, 64][dice.at(4)]
    };
    let snapshot_threshold = [1, 2, 4, 1 << 30, 1 << 30][dice.at(5)];
    let config = RaftConfig {
        max_batch,
        max_inflight: [1, 2, 8][dice.at(3)],
        snapshot_threshold,
        variants,
        ..RaftConfig::default()
    };
    let mut group = Group::new(shard, &voters, &pool, config, number);
    group.say = say;
    let all = ALL.to_vec();
    group.pass(45, &all, &[]);
    group.calm = false;
    group.lossy = [0, 2, 10, 25][dice.at(4)];
    group.delay = [0, 0, 1, 4][dice.at(4)];
    if late() {
        group.delay = [10, 25, 60][dice.at(3)];
    }
    group.eager = [0, 0, 6, 25][dice.at(4)];
    let mut losses = if dice.one_in(3) { 1 + dice.below(2) } else { 0 };
    if !lossy_disks() {
        losses = 0;
    }
    group.say_state("the start");
    if kind == 2 {
        outsider(&mut group, &mut dice);
    }
    if kind > 0 {
        group.eager = 0;
        cuts(&mut group, &mut dice, &mut losses);
    }
    let steps = if kind == 0 { 6 + dice.below(26) } else { 0 };
    for _ in 0..steps {
        let leading = group.leading();
        let leader = dice.one_of(&leading);
        let any = dice.one_of(&all).expect("a server");
        match (dice.below(30), leader) {
            (0..=12, _) => {
                let size = 1 + dice.at(6);
                let among = dice.pick(&all, size.max(2));
                let rest: Vec<u64> = all
                    .iter()
                    .copied()
                    .filter(|id| !among.contains(id))
                    .collect();
                let frozen: Vec<u64> = rest.into_iter().filter(|_| dice.one_in(2)).collect();
                group.cut.clear();
                if dice.one_in(3) {
                    for &from in &all {
                        for &to in &all {
                            if from != to && dice.one_in(4) {
                                group.cut.insert((from, to));
                            }
                        }
                    }
                }
                let most = [4, 12, 45][dice.at(3)];
                let ticks = 1 + dice.below(most);
                group.pass(ticks, &among, &frozen);
                if group.say {
                    let cut = group.cut.clone();
                    let what =
                        format!("{ticks} ticks among {among:?}, frozen {frozen:?}, cut {cut:?}");
                    group.say_state(&what);
                }
                group.wire.retain(|_| !dice.one_in(3));
                let over = group.wire.len().saturating_sub(60);
                group.wire.drain(..over);
            }
            (13..=14, Some(leader)) => {
                for _ in 0..=dice.below(2) {
                    group.step(leader, Input::Propose(Bytes::from_static(b"w")));
                }
                group.note(|| format!("server {leader} appends"));
            }
            (15..=18, Some(leader)) => group.change(leader),
            (19, Some(leader)) => {
                group.tally.transfers += 1;
                group.step(leader, Input::Transfer(ServerId(any)));
                group.note(|| format!("server {leader} is asked to hand over to {any}"));
            }
            (20..=21, _) => {
                group.tally.restarts += 1;
                group.restart(any);
                if dice.one_in(2) {
                    group.wire.retain(|mail| mail.to != any);
                }
                group.say_state(&format!("server {any} restarts"));
            }
            (22, _) => {
                group.crashes = Some(any);
            }
            (23, _) if losses > 0 => {
                losses -= 1;
                group.lose(any);
                group.say_state(&format!("server {any} loses its disk"));
            }
            (24, _) => {
                let place = group.places.get_mut(&any).expect("a place");
                place.up = !place.up;
                let up = place.up;
                if up {
                    group.restart(any);
                }
                group.note(|| format!("server {any} is up: {up}"));
            }
            (25..=26, _) if shard => group.collect(),
            (27..=29, Some(leader)) => {
                let read = group.asked.len() as u64;
                let floor = group.committed.keys().next_back().copied().unwrap_or(0);
                group.asked.push(floor);
                let now = group.clock();
                group.step(leader, Input::Read { id: read, now });
            }
            _ => {}
        }
        if group.wrong.is_some() {
            break;
        }
    }

    // The calm: what was under way is lost, and the servers that are up hear each other.
    group.crashes = None;
    group.wire.clear();
    group.cut.clear();
    group.calm = true;
    group.delay = 0;
    group.eager = 0;
    group.budget = 400;
    group.stop_at = None;
    let everybody = dice.one_in(2);
    for id in ALL {
        let up = everybody || !dice.one_in(4);
        let was = group.places[&id].up;
        group.places.get_mut(&id).expect("a place").up = up;
        if up && !was {
            group.restart(id);
        }
    }
    if dice.one_in(4) {
        for id in ALL {
            group.restart(id);
        }
    }
    let live = group.live();
    let ahead = group.best_is_left_out();
    group.say_state(&format!("the calm begins, live: {live}"));
    let mut end = End {
        number,
        live,
        ahead_unknown: ahead == Some(Class::Unknown),
        ahead_tail: ahead == Some(Class::Tail),
        ..End::default()
    };
    let mut leads: Option<u64> = None;
    let mut without = 0;
    for tick in 1..=CALM as u64 {
        if group.wrong.is_some() {
            break;
        }
        group.pass(1, &all, &[]);
        if shard && tick % 10 == 0 {
            group.collect();
        }
        let now = group.newest_leader();
        without = if now.is_none() { without + 1 } else { 0 };
        end.gap = end.gap.max(without);
        if now != leads {
            if let Some(leader) = now {
                if end.first.is_none() {
                    end.first = Some(tick);
                    let core = group.core(leader).expect("a leader");
                    end.left_out_first = !core.membership().is_voter(core.id());
                } else {
                    end.moves += 1;
                }
            }
            end.last = tick;
            leads = now;
        }
    }
    if let (Some(leader), None) = (leads, &group.wrong) {
        group.step(leader, Input::Propose(Bytes::from_static(b"at last")));
        let wants = group.core(leader).map_or(0, Raft::last_index);
        group.pass(10, &all, &[]);
        end.leads = group.core(leader).is_some_and(|core| {
            core.role() == Role::Leader
                && core.commit() >= wants
                && core.membership().is_voter(core.id())
        });
    }
    end.live_end = group.live();
    group.say_state(&format!("the end, live: {}", end.live_end));
    end.wrong = group.wrong.clone();
    group.tally.worlds = 1;
    group.tally.worlds_with_a_tail = u64::from(group.tail_seen);
    end.tally = group.tally.clone();
    end.said = std::mem::take(&mut group.said);
    end
}

/// Whether the worlds of this run may lose a disk.
fn lossy_disks() -> bool {
    LOSSY.load(Ordering::Relaxed) == 1
}

static LOSSY: AtomicU64 = AtomicU64::new(0);

/// Whether messages may be very late, and be doubled often.
fn late() -> bool {
    LATE.load(Ordering::Relaxed) == 1
}

static LATE: AtomicU64 = AtomicU64::new(0);

fn seeds() -> u64 {
    std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(20)
}

/// Runs `run` for 0 to `count`, on every core of the machine, and gives the results in order.
fn spread<T: Send>(count: u64, run: impl Fn(u64) -> T + Sync) -> Vec<T> {
    let next = AtomicU64::new(0);
    let results: Mutex<Vec<(u64, T)>> = Mutex::new(Vec::new());
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let at = next.fetch_add(1, Ordering::Relaxed);
                    if at >= count {
                        break;
                    }
                    let result = run(at);
                    results.lock().expect("no panic").push((at, result));
                }
            });
        }
    });
    let mut results = results.into_inner().expect("no panic");
    results.sort_by_key(|(at, _)| *at);
    results.into_iter().map(|(_, result)| result).collect()
}

/// What the worlds of a sweep came to.
#[derive(Default)]
struct Sum {
    tally: Tally,
    live_led: u64,
    live_dead: Vec<u64>,
    /// Live at the start of the calm, and not at its end: the leader moved the group to a
    /// configuration in which nobody can be elected.
    moved_dead: Vec<u64>,
    gaps: Vec<u64>,
    longest: (u64, u64),
    dead_dead: u64,
    dead_led: Vec<u64>,
    wrong: Vec<(u64, String)>,
    ahead_unknown: u64,
    ahead_tail: u64,
    left_out_first: u64,
    firsts: Vec<u64>,
    lasts: Vec<u64>,
    moves: BTreeMap<u64, u64>,
    most_moves: (u64, u64),
}

fn sum(name: &str, variants: impl Into<Variants>) -> Sum {
    sum_from(FIRST, name, variants)
}

/// The worlds from `first` on.
fn sum_from(first: u64, name: &str, variants: impl Into<Variants>) -> Sum {
    let variants = variants.into();
    let parts = spread(seeds(), |seed| {
        (0..PER_SEED)
            .map(|k| world(first + seed * PER_SEED + k, variants, false))
            .collect::<Vec<End>>()
    });
    let mut sum = Sum::default();
    for end in parts.into_iter().flatten() {
        sum.tally.add(&end.tally);
        if let Some(why) = end.wrong {
            sum.wrong.push((end.number, why));
            continue;
        }
        sum.ahead_unknown += u64::from(end.ahead_unknown);
        sum.ahead_tail += u64::from(end.ahead_tail);
        sum.left_out_first += u64::from(end.left_out_first);
        if end.leads {
            sum.gaps.push(end.gap);
            sum.longest = sum.longest.max((end.gap, end.number));
        }
        if end.live_end && !end.leads {
            sum.live_dead.push(end.number);
            continue;
        }
        match (end.live, end.leads) {
            (true, true) => {
                sum.live_led += 1;
                sum.firsts.push(end.first.unwrap_or(0));
                sum.lasts.push(end.last);
                *sum.moves.entry(end.moves).or_default() += 1;
                if end.moves > sum.most_moves.0 {
                    sum.most_moves = (end.moves, end.number);
                }
            }
            (true, false) => sum.moved_dead.push(end.number),
            (false, true) => sum.dead_led.push(end.number),
            (false, false) => sum.dead_dead += 1,
        }
    }
    sum.firsts.sort_unstable();
    sum.lasts.sort_unstable();
    sum.gaps.sort_unstable();
    println!("== {name}, {variants:?}, worlds from {first}");
    println!("   did: {}", sum.tally.line());
    println!(
        "   live and led {}, STUCK (live at the end, no leader) {}, live and then moved to voters \
         that cannot elect {}, dead and dead {}, dead and led {}, a check broke {}",
        sum.live_led,
        sum.live_dead.len(),
        sum.moved_dead.len(),
        sum.dead_dead,
        sum.dead_led.len(),
        sum.wrong.len()
    );
    println!(
        "   at the start of the calm the best log was left out in {} by an entry not known to be \
         committed and in {} by the second question only; a left-out server led first in {}",
        sum.ahead_unknown, sum.ahead_tail, sum.left_out_first
    );
    println!(
        "   longest time without a leader: {}, world {}",
        spreads(&sum.gaps),
        sum.longest.1
    );
    println!(
        "   first leader: {}; last leader: {}; moves of the lead in the calm: {:?}, the most {:?}",
        spreads(&sum.firsts),
        spreads(&sum.lasts),
        sum.moves,
        sum.most_moves
    );
    for (what, list) in [
        ("STUCK", &sum.live_dead),
        ("moved to voters that cannot elect", &sum.moved_dead),
        ("dead and led", &sum.dead_led),
    ] {
        if !list.is_empty() {
            println!("   {what}: {:?}", &list[..list.len().min(12)]);
        }
    }
    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    for (_, why) in &sum.wrong {
        let kind: String = why
            .chars()
            .filter(|c| !c.is_ascii_digit())
            .take(40)
            .collect();
        *kinds.entry(kind).or_default() += 1;
    }
    println!("   what broke: {kinds:?}");
    for (number, why) in sum.wrong.iter().take(6) {
        println!("   world {number}: {why}");
    }
    sum
}

fn spreads(sorted: &[u64]) -> String {
    if sorted.is_empty() {
        return "none".to_owned();
    }
    let at = |per_mille: usize| sorted[(sorted.len() - 1) * per_mille / 1000];
    let mean = sorted.iter().sum::<u64>() as f64 / sorted.len() as f64;
    format!(
        "mean {mean:.2}, half {}, 99% {}, 99.9% {}, most {} ticks",
        at(500),
        at(990),
        at(999),
        sorted[sorted.len() - 1]
    )
}

fn replay(number: u64, variants: impl Into<Variants>) {
    let end = world(number, variants.into(), true);
    println!("---- world {number}: {:?}", end.wrong);
    let lines: Vec<String> = end
        .said
        .iter()
        .flat_map(|said| said.lines().map(str::to_owned).collect::<Vec<_>>())
        .collect();
    // The last part tells most.
    let from = lines.len().saturating_sub(400);
    for line in &lines[from..] {
        println!("{line}");
    }
}

#[test]
fn a_design_as_it_is() {
    let sum = sum("the design", Variants::default());
    if let Some((number, _)) = sum.wrong.first() {
        replay(*number, Variants::default());
    }
    if let Some(number) = sum.live_dead.first() {
        replay(*number, Variants::default());
    }
    for number in sum.dead_led.iter().take(3) {
        replay(*number, Variants::default());
    }
    if sum.most_moves.0 > 4 {
        replay(sum.most_moves.1, Variants::default());
    }
    if sum.longest.0 > 80 {
        replay(sum.longest.1, Variants::default());
    }
    assert!(sum.wrong.is_empty(), "a check broke");
    assert!(sum.live_dead.is_empty(), "a live group has no leader");
    let more = sum_from(
        FIRST + 1_000_000_000,
        "the design, other worlds",
        Variants::default(),
    );
    if let Some((number, _)) = more.wrong.first() {
        replay(*number, Variants::default());
    }
    if let Some(number) = more.live_dead.first() {
        replay(*number, Variants::default());
    }
    assert!(more.wrong.is_empty(), "a check broke");
    assert!(more.live_dead.is_empty(), "a live group has no leader");
}

#[test]
fn b_never_stands() {
    let sum = sum("as before D-213", Variant::LeftOutNeverStands);
    assert!(sum.wrong.is_empty(), "a check broke");
}

#[test]
fn c_counts_itself() {
    let sum = sum(
        "a left-out server counts itself",
        Variant::LeftOutCountsItself,
    );
    println!("   broke: {}", sum.wrong.len());
}

#[test]
fn d_forgets_its_tail() {
    let sum = sum(
        "without the second question",
        Variant::LeftOutForgetsItsTail,
    );
    for number in sum.live_dead.iter().take(2) {
        replay(*number, Variant::LeftOutForgetsItsTail);
    }
    assert!(sum.wrong.is_empty(), "a check broke");
}

#[test]
fn e_keeps_its_leader() {
    let sum = sum(
        "a silent server vouches",
        Variant::SilentServerKeepsItsLeader,
    );
    assert!(sum.wrong.is_empty(), "a check broke");
}

#[test]
fn f_stands_at_once() {
    let sum = sum(
        "a deposed leader stands at once",
        Variant::DeposedLeaderStandsAtOnce,
    );
    assert!(sum.wrong.is_empty(), "a check broke");
}

/// Three voters, one of them replaced. The one that leaves holds the new configuration and does
/// not know that it is committed. None where the shape did not come.
fn replaced(number: u64, variants: Variants) -> Option<(Group, u64, u64)> {
    let config = RaftConfig {
        variants,
        ..RaftConfig::default()
    };
    let mut group = Group::new(false, &[1, 2, 3], &[1, 2, 3, 4], config, number);
    let all = ALL.to_vec();
    group.pass(45, &all, &[]);
    let leader = group.newest_leader()?;
    let out = (1..=3).rev().find(|&id| id != leader)?;
    let target: Vec<u64> = (1..=4).filter(|&id| id != out).collect();
    group.step(leader, Input::Change(ids(&target)));
    for _ in 0..20 {
        group.pass(1, &all, &[]);
        let core = group.core(leader)?;
        if core.membership().new_voters.is_none()
            && !core.membership().is_voter(ServerId(out))
            && core.commit() >= core.membership_index()
        {
            let holds = group.core(out)?;
            let stuck = class(holds) == Class::Unknown && holds.commit() < holds.last_index();
            return stuck.then_some((group, leader, out));
        }
    }
    None
}

/// The leader's process stops for a while and goes on, in a range where a removed server holds
/// the configuration that leaves it out. How often the lead moves, with the rule and without.
#[test]
fn g_a_pause_of_the_leader() {
    let count = seeds() * 4;
    for pause in [6u64, 8, 10, 11, 12, 13, 14, 16, 18, 20] {
        for (name, variants) in [
            ("before", Variants::from(Variant::LeftOutNeverStands)),
            ("design", Variants::default()),
        ] {
            let runs = spread(count, |number| {
                let (mut group, leader, out) = replaced(number, variants)?;
                let all = ALL.to_vec();
                let quiet = 20 + group.dice.below(40);
                group.pass(quiet, &all, &[]);
                let before = group.newest_leader();
                let term = group.core(leader)?.term();
                let mut without = 0;
                for _ in 0..pause {
                    group.pass(1, &all, &[leader]);
                }
                for _ in 0..80 {
                    group.pass(1, &all, &[]);
                    without += u64::from(group.newest_leader().is_none());
                }
                let after = group.newest_leader().expect("a leader after the pause");
                let term_after = group.core(after)?.term();
                let by_out = group.leaders.range(term + 1..).any(|(_, &id)| id == out);
                assert_eq!(before, Some(leader), "the lead moved before the pause");
                assert!(group.wrong.is_none(), "{:?}", group.wrong);
                Some((term_after > term, by_out, without))
            });
            let runs: Vec<_> = runs.into_iter().flatten().collect();
            let moved = runs.iter().filter(|run| run.0).count();
            let by_out = runs.iter().filter(|run| run.1).count();
            let without: u64 = runs.iter().map(|run| run.2).sum();
            println!(
                "pause of {pause} ticks, {name}: {} worlds, the lead moved in {moved} ({:.1}%), the \
                 removed server led in {by_out}, {without} ticks without a leader",
                runs.len(),
                100.0 * moved as f64 / runs.len().max(1) as f64
            );
        }
    }
}

/// The leader ends right after a removal in a range without writes: when a voter leads for good.
#[test]
fn h_the_leader_ends_after_a_removal() {
    let count = seeds() * 20;
    for wait in [0u64, 2, 20, 100, 101, 107] {
        for (name, variants) in [
            ("before", Variants::from(Variant::LeftOutNeverStands)),
            ("design", Variants::default()),
        ] {
            let runs = spread(count, |number| {
                let (mut group, leader, out) = replaced(number, variants)?;
                let all = ALL.to_vec();
                group.pass(wait, &all, &[]);
                if group.newest_leader() != Some(leader) {
                    return None;
                }
                let term = group.core(leader)?.term();
                group.places.get_mut(&leader).expect("a place").up = false;
                let mut first = None;
                let mut last = 0;
                let mut leads = None;
                for tick in 1..=200u64 {
                    group.pass(1, &all, &[]);
                    let now = group.newest_leader();
                    if now != leads {
                        if now.is_some() {
                            first = first.or(Some(tick));
                        }
                        last = tick;
                        leads = now;
                    }
                }
                let by_out = group.leaders.range(term + 1..).any(|(_, &id)| id == out);
                assert!(group.wrong.is_none(), "{:?}", group.wrong);
                Some((first.unwrap_or(999), last, by_out, leads.is_some()))
            });
            let runs: Vec<_> = runs.into_iter().flatten().collect();
            let mut firsts: Vec<u64> = runs.iter().map(|run| run.0).collect();
            let mut lasts: Vec<u64> = runs.iter().map(|run| run.1).collect();
            firsts.sort_unstable();
            lasts.sort_unstable();
            println!(
                "the leader ends {wait} ticks after the commit, {name}: {} worlds, the removed \
                 server led in {}, no leader at the end in {}; first {}; lasting {}",
                runs.len(),
                runs.iter().filter(|run| run.2).count(),
                runs.iter().filter(|run| !run.3).count(),
                spreads(&firsts),
                spreads(&lasts)
            );
        }
    }
}

/// Whether an append carries an entry past `index`.
fn past(mail: &Mail, index: Index) -> bool {
    matches!(&mail.parcel, Parcel::Raft(Message::AppendEntries { entries, .. })
        if entries.iter().any(|entry| entry.index > index))
}

/// The second question of rule 1 on the real core, with the leader's own stream. One entry a
/// message, and a checkpoint as soon as there is something to take.
///
/// 1. Server x is replaced by server 4. It holds the new configuration.
/// 2. The leader l starts to put x back in the place of 4. The change's no-op reaches
///    everybody, and the joint entry that follows reaches nobody.
/// 3. x restarts before it has applied its removal. l is not heard for a while. x wins a term
///    from outside, and nobody takes its entry.
/// 4. x is cut off. l wins the next term.
/// 5. v takes the joint entry from l, and not the entry of the new term that follows it: that
///    message is lost each time. Nothing that l appends reaches x or 4. After 20 ticks without
///    a word from x, l streams it a checkpoint. x keeps its own entry above it.
/// 6. l ends. v, x and 4 hear each other.
///
/// None where an election went another way.
fn kept_tail(number: u64, variants: Variants, say: bool) -> Option<(Group, u64, u64, u64)> {
    let config = RaftConfig {
        max_batch: 1,
        snapshot_threshold: 1,
        variants,
        ..RaftConfig::default()
    };
    let mut group = Group::new(false, &[1, 2, 3], &[1, 2, 3, 4], config, number);
    group.say = say;
    let all = ALL.to_vec();
    group.pass(45, &all, &[]);
    let l = group.newest_leader()?;
    let x = (1..=3).rev().find(|&id| id != l)?;
    let v = (1..=3).find(|&id| id != l && id != x)?;
    let n = 4;
    let set = |of: [u64; 3]| {
        let mut of = of.to_vec();
        of.sort_unstable();
        ids(&of)
    };
    group.step(l, Input::Change(set([l, v, n])));
    let mut removed = false;
    for _ in 0..20 {
        group.pass(1, &all, &[]);
        let core = group.core(l)?;
        removed = core.membership().new_voters.is_none()
            && !core.membership().is_voter(ServerId(x))
            && core.applied() >= core.membership_index();
        if removed {
            break;
        }
    }
    let removal = group.core(l)?.membership_index();
    if !removed || group.core(x)?.membership_index() != removal {
        return None;
    }
    group.pass(3, &all, &[]);
    group.say_state("1: replaced");

    group.step(l, Input::Change(set([l, v, x])));
    let noop = removal + 1;
    group.flow(&[], &|mail| !past(mail, noop));
    let holds = |group: &Group, id: u64| group.core(id).map(|c| (c.last_term(), c.last_index()));
    if group.core(l)?.membership_index() != noop + 1
        || [v, n, x]
            .iter()
            .any(|&id| holds(&group, id) != Some((1, noop)))
    {
        return None;
    }
    group.restart(x);
    group.wire.clear();
    if class(group.core(x)?) != Class::Unknown {
        return None;
    }
    group.say_state("2 and 3: the joint entry is on the leader alone, and x restarted");

    let appends = |mail: &Mail| matches!(mail.parcel, Parcel::Raft(Message::AppendEntries { .. }));
    for _ in 0..45 {
        group.pass_where(1, &[l], &|mail| !appends(mail));
        if group.leads(x) || group.leads(v) || group.leads(n) {
            break;
        }
    }
    group.wire.clear();
    if !group.leads(x) || holds(&group, x) != Some((2, noop + 1)) {
        return None;
    }
    group.say_state("3: x won from outside");

    for _ in 0..80 {
        group.pass_where(1, &[], &|mail| {
            mail.from != x && mail.to != x && !past(mail, noop)
        });
        if group
            .leading()
            .iter()
            .any(|&id| id != x && group.core(id).map_or(0, Raft::term) > 2)
        {
            break;
        }
    }
    if !group.leads(l) || group.core(l)?.term() != 3 {
        return None;
    }
    group.say_state("4: l won the next term");

    let mut lost = 0;
    let mut kept = false;
    for _ in 0..40 {
        let counted = std::cell::Cell::new(0);
        group.pass_where(1, &[], &|mail| {
            if mail.from == l && mail.to == v && past(mail, noop + 1) {
                counted.set(counted.get() + 1);
                return false;
            }
            (mail.from, mail.to) == (l, v)
                || (mail.from, mail.to) == (v, l)
                || ((mail.from, mail.to) == (l, x) && !appends(mail))
        });
        lost += counted.get();
        if !group.leads(l) {
            return None;
        }
        kept = class(group.core(x)?) == Class::Tail;
        if kept {
            break;
        }
    }
    if !kept || holds(&group, v) != Some((1, noop + 1)) {
        return None;
    }
    group.places.get_mut(&l).expect("a place").up = false;
    group.wire.clear();
    group.say_state("5 and 6: x keeps its entry above the checkpoint, and l ends");
    Some((group, l, x, lost))
}

/// With the second question a voter leads in the end. Without it nobody ever does.
#[test]
fn i_the_second_question() {
    let count = seeds() * 40;
    for (name, variants) in [
        ("design", Variants::default()),
        (
            "without the second question",
            Variants::from(Variant::LeftOutForgetsItsTail),
        ),
    ] {
        let run = |number: u64, say: bool| {
            let (mut group, _, x, lost) = kept_tail(number, variants, say)?;
            let live = group.live();
            let all = ALL.to_vec();
            let term = group.core(x)?.term();
            let mut first = None;
            for tick in 1..=CALM as u64 {
                group.pass(1, &all, &[]);
                if first.is_none() && group.newest_leader().is_some() {
                    first = Some(tick);
                }
            }
            let end = group.newest_leader();
            let led = end.is_some_and(|id| {
                let core = group.core(id).expect("a leader");
                core.membership().is_voter(core.id()) && core.commit() == core.last_index()
            });
            let by_x = group
                .leaders
                .range(term.max(3) + 1..)
                .next()
                .map(|(_, &id)| id)
                == Some(x);
            group.say_state("the end");
            assert!(group.wrong.is_none(), "{:?}", group.wrong);
            Some((
                live,
                led,
                by_x,
                lost,
                first,
                std::mem::take(&mut group.said),
            ))
        };
        let runs = spread(count, |number| run(number, false).map(|end| (number, end)));
        let runs: Vec<_> = runs.into_iter().flatten().collect();
        let mut firsts: Vec<u64> = runs.iter().filter_map(|(_, run)| run.4).collect();
        firsts.sort_unstable();
        println!(
            "the second question, {name}: the shape came in {} of {count} worlds, live by the \
             majority rule {}, a voter leads at the end in {}, x led first in {}; messages with \
             the new term's entry that were lost: {:?}; the first leader: {}",
            runs.len(),
            runs.iter().filter(|(_, run)| run.0).count(),
            runs.iter().filter(|(_, run)| run.1).count(),
            runs.iter().filter(|(_, run)| run.2).count(),
            runs.iter().map(|(_, run)| run.3).collect::<BTreeSet<_>>(),
            spreads(&firsts)
        );
        if let Some((number, _)) = runs.first() {
            if let Some(end) = run(*number, true) {
                println!("---- world {number}");
                for line in end.5.iter().flat_map(|said| said.lines()) {
                    println!("{line}");
                }
            }
        }
        assert!(!runs.is_empty(), "the shape never came");
        if name == "design" {
            assert!(
                runs.iter().all(|(_, run)| run.1),
                "a voter leads at the end"
            );
        } else {
            assert!(runs.iter().all(|(_, run)| !run.1), "nobody leads");
        }
    }
}

/// Everything as it was before D-213 and D-219.
fn before() -> Variants {
    Variants::of(&[
        Variant::LeftOutNeverStands,
        Variant::SilentServerKeepsItsLeader,
        Variant::DeposedLeaderStandsAtOnce,
    ])
}

/// With disks that are lost: what breaks now, beside what broke before.
#[test]
fn j_disks_are_lost_now() {
    LOSSY.store(1, Ordering::Relaxed);
    let sum = sum("now, and disks are lost", Variants::default());
    for number in sum.live_dead.iter().take(1) {
        replay(*number, Variants::default());
    }
    if let Some((number, _)) = sum.wrong.first() {
        replay(*number, Variants::default());
    }
}

#[test]
fn k_disks_are_lost_before() {
    LOSSY.store(1, Ordering::Relaxed);
    let sum = sum("as before, and disks are lost", before());
    if let Some((number, _)) = sum.wrong.first() {
        replay(*number, before());
    }
}

/// F1. For how long a server can name a leader that it does not hear, where the network brings
/// one vote request `times` times, each at the worst moment: just before the timer runs out.
#[test]
fn l_a_repeated_vote_request() {
    for times in 0..=4u64 {
        let mut most = (0u64, 0u64);
        for seed in 0..2_000u64 {
            let mut core = Raft::restore(
                ServerId(3),
                Configuration::of(&ids(&[1, 2, 3])),
                RaftConfig::default(),
                seed,
                1,
                None,
                vec![],
            );
            core.step(Input::Message {
                from: ServerId(1),
                message: Message::AppendEntries {
                    term: 2,
                    prev_index: 0,
                    prev_term: 0,
                    entries: vec![],
                    commit: 0,
                    sent: 0,
                },
                now: 0,
            });
            let mut left = times;
            let mut ticks = 0;
            while core.leader().is_some() {
                let mut next = core.clone();
                next.step(Input::Tick);
                if next.leader().is_none() && left > 0 {
                    left -= 1;
                    core.step(Input::Message {
                        from: ServerId(2),
                        message: Message::RequestVote {
                            term: 2,
                            last_index: 0,
                            last_term: 0,
                            transfer: false,
                        },
                        now: 0,
                    });
                    // Where the drawn timeout is the minimum one, it has still heard 1.
                    assert_eq!(core.leader(), Some(ServerId(1)), "it still names 1");
                }
                core.step(Input::Tick);
                ticks += 1;
            }
            most = most.max((ticks, seed));
        }
        println!(
            "VERIFY F1 one vote request that arrives {times} times: the leader is named for at \
             most {} ticks after it was last heard (core seed {}), of {} that two maximum \
             timeouts are",
            most.0,
            most.1,
            2 * RaftConfig::default().election_ticks.1
        );
    }
}

#[test]
fn m_late_and_doubled_now() {
    LATE.store(1, Ordering::Relaxed);
    let sum = sum("now, with late and doubled messages", Variants::default());
    for number in sum.live_dead.iter().take(1) {
        replay(*number, Variants::default());
    }
    if let Some((number, _)) = sum.wrong.first() {
        replay(*number, Variants::default());
    }
    assert!(sum.wrong.is_empty(), "a check broke");
    assert!(sum.live_dead.is_empty(), "a live group has no leader");
}

#[test]
fn n_late_and_doubled_before() {
    LATE.store(1, Ordering::Relaxed);
    let sum = sum("as before, with late and doubled messages", before());
    assert!(sum.wrong.is_empty(), "a check broke");
}

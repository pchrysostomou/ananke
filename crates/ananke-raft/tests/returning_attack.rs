//! ATTACK(readd-vote): the random walk of `returning_walk.rs` with what it leaves out. A server
//! ends and starts again at any moment, with what its disk holds. A collection can end between
//! the tombstone and the deletion. The tombstone can keep the term and drop the vote. And each
//! walk is healed at its end: everybody is up and nothing is lost, and the group has to elect
//! a leader, commit, and take back every server that ever left it.
//!
//! Two things are drawn that the other walk leaves out: a leader hands its office on, whose
//! `TimeoutNow` lets a server stand without a pre-vote and at any later time; and a server that
//! has just come back is given, as it stands, the votes that are on the wire for it.
//!
//! `ANANKE_SEEDS` times 200 walks a test, of 2000 steps each.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{ApplyEffect, RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction};
use ananke_raft::invariants::{self, Traced};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

const SERVERS: u64 = 6;

/// What a node does when it leaves a group and comes back to it.
#[derive(Clone, Copy, Debug)]
struct Rules {
    /// It takes no state below the generation of the answer it deleted its replica on.
    generation: bool,
    /// The new replica goes on from the old one's term and vote.
    hard_state: bool,
    /// Of the two, the vote too.
    vote: bool,
    /// The answer is confirmed by a round begun after the question. Without it a leader
    /// answers from its applied state, as one that trusts a clock that stood still does.
    round: bool,
    /// In place of the round, the core's own lease answers, where it says that it holds.
    lease: bool,
}

#[derive(Clone, Debug)]
struct Checkpoint {
    index: Index,
    term: Term,
    config: Configuration,
    generation: u64,
    voters: Vec<ServerId>,
}

#[derive(Clone, Debug)]
enum Wire {
    Core(Message),
    Checkpoint(Term, Checkpoint),
    /// The stream's term and index, its generation, and the incarnation it made, if any.
    Received(Term, Index, u64, Option<u64>),
    Question(u64),
    Answer(u64, u64, Vec<ServerId>),
}

#[derive(Default)]
struct Server {
    core: Option<Raft>,
    generation: u64,
    voters: Vec<ServerId>,
    incarnation: u64,
    checkpoint: Option<Checkpoint>,
    /// The generation, the term and the vote.
    tombstone: Option<(u64, Term, Option<ServerId>)>,
    contact: u64,
    question: Option<(u64, u64)>,
    /// The collectors' reads the core holds, and who asked what.
    asked: BTreeMap<u64, (ServerId, u64)>,
    streams: BTreeMap<ServerId, (Term, Index)>,
    /// The snapshot record: a restart's log begins after it.
    record: Option<(Index, Term, Configuration)>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Counted {
    collected: u64,
    returned: u64,
    /// Of those, from a state older than the removal.
    older: u64,
    refused: u64,
    changes: u64,
    leaders: u64,
    applied: u64,
    /// Servers that ended and started again, and those that did it between the tombstone and
    /// the deletion.
    crashed: u64,
    marked: u64,
    /// New replicas that started in a term above their leader's.
    above: u64,
    healed: u64,
    /// Groups that no healing brings back because of issue 349, and nothing else.
    left_out: u64,
    /// The most rounds a healing took.
    slowest: u64,
}

impl Counted {
    fn add(&mut self, other: Self) {
        self.collected += other.collected;
        self.returned += other.returned;
        self.older += other.older;
        self.refused += other.refused;
        self.changes += other.changes;
        self.leaders += other.leaders;
        self.applied += other.applied;
        self.crashed += other.crashed;
        self.marked += other.marked;
        self.above += other.above;
        self.healed += other.healed;
        self.left_out += other.left_out;
        self.slowest = self.slowest.max(other.slowest);
    }
}

struct Walk {
    draw: u64,
    /// The voters the group began with.
    first: Vec<ServerId>,
    rules: Rules,
    config: RaftConfig,
    servers: BTreeMap<ServerId, Server>,
    /// Everything sent and not yet forgotten, oldest first.
    wire: Vec<(ServerId, ServerId, Wire)>,
    /// Which side of a partition each server is on, and who is awake.
    side: BTreeMap<ServerId, u64>,
    awake: BTreeSet<ServerId>,
    now: u64,
    /// How long each machine was suspended: its clock did not count that time.
    slept: BTreeMap<ServerId, u64>,
    numbers: u64,
    /// A server that has just come back.
    back: Option<ServerId>,
    trace: Vec<(u64, TraceEvent)>,
    counted: Counted,
}

impl Walk {
    fn new(seed: u64, rules: Rules) -> Self {
        let mut walk = Self::empty(seed, rules);
        // Some leaders keep an old checkpoint for long, and some take one at every turn.
        walk.config.snapshot_threshold =
            2 + [walk.below(8), walk.below(80)][usize::try_from(walk.draw % 2).unwrap()];
        let first = 3 + walk.below(3);
        walk.begin(seed, first);
        walk
    }

    fn empty(seed: u64, rules: Rules) -> Self {
        Self {
            draw: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d,
            first: Vec::new(),
            rules,
            config: RaftConfig {
                max_batch: 4,
                ..RaftConfig::default()
            },
            servers: BTreeMap::new(),
            wire: Vec::new(),
            side: BTreeMap::new(),
            awake: BTreeSet::new(),
            now: 1,
            slept: BTreeMap::new(),
            numbers: 1,
            back: None,
            trace: Vec::new(),
            counted: Counted::default(),
        }
    }

    /// The group starts, with servers 1 to `first` as its voters.
    fn begin(&mut self, seed: u64, first: u64) {
        let walk = self;
        let voters: Vec<ServerId> = (1..=first).map(ServerId).collect();
        walk.first.clone_from(&voters);
        for id in (1..=SERVERS).map(ServerId) {
            let mut server = Server::default();
            if voters.contains(&id) {
                server.core = Some(Raft::restore(
                    id,
                    Configuration::of(&voters),
                    walk.config.clone(),
                    seed ^ (id.0 << 32),
                    0,
                    None,
                    vec![],
                ));
                server.generation = 1;
                server.voters.clone_from(&voters);
                server.incarnation = 1;
                walk.created(id, RangeCause::Bootstrap, 1, &voters, (0, 0), 1);
            }
            walk.servers.insert(id, server);
            walk.side.insert(id, 0);
            walk.awake.insert(id);
        }
    }

    fn clock(&self, id: ServerId) -> u64 {
        self.now - self.slept.get(&id).copied().unwrap_or(0)
    }

    fn next(&mut self) -> u64 {
        self.draw = self.draw.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.draw;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn one_of(&mut self, among: &[ServerId]) -> Option<ServerId> {
        if among.is_empty() {
            return None;
        }
        let at = self.below(among.len() as u64);
        Some(among[usize::try_from(at).unwrap()])
    }

    fn created(
        &mut self,
        id: ServerId,
        cause: RangeCause,
        generation: u64,
        voters: &[ServerId],
        floor: (Index, Term),
        incarnation: u64,
    ) {
        self.trace.push((
            id.0,
            TraceEvent::RangeCreated {
                range: self.config.range,
                cause,
                parent: None,
                start: Bytes::new(),
                end: Bytes::new(),
                generation,
                voters: voters.iter().map(|v| v.0).collect(),
                floor_index: floor.0,
                floor_term: floor.1,
                incarnation,
            },
        ));
    }

    fn core(&self, id: ServerId) -> Option<&Raft> {
        self.servers[&id].core.as_ref()
    }

    fn leads(&self, id: ServerId) -> bool {
        self.core(id)
            .is_some_and(|core| core.role() == Role::Leader)
    }

    fn server(&mut self, id: ServerId) -> &mut Server {
        self.servers.get_mut(&id).expect("a server")
    }

    /// Steps `id`'s core, and does what its node does with what comes out. Whether the core
    /// refused the input.
    fn step(&mut self, id: ServerId, input: Input) -> bool {
        let mut inputs = vec![input];
        let mut refused = false;
        while let Some(input) = inputs.pop() {
            let Some(core) = self.server(id).core.as_mut() else {
                return true;
            };
            for output in core.step(input) {
                match output {
                    Output::Send { to, mut message } => {
                        let (now, incarnation) = (self.clock(id), self.servers[&id].incarnation);
                        match &mut message {
                            Message::AppendEntries { sent, .. } => *sent = now,
                            Message::AppendEntriesResponse {
                                incarnation: of,
                                local,
                                ..
                            } => {
                                *of = incarnation;
                                *local = now;
                            }
                            _ => {}
                        }
                        self.wire.push((id, to, Wire::Core(message)));
                    }
                    Output::Trace(event) => {
                        self.counted.leaders +=
                            u64::from(matches!(event, TraceEvent::RaftLeader { .. }));
                        self.trace.push((id.0, event));
                    }
                    Output::Rejected { .. } => refused = true,
                    Output::ReadReady { id: read, .. } => {
                        if let Some((asker, number)) = self.server(id).asked.remove(&read) {
                            self.answer(id, asker, number);
                        }
                    }
                    Output::ReadDropped { id: read } => {
                        self.server(id).asked.remove(&read);
                    }
                    Output::Snapshot(action) => inputs.extend(self.snapshot(id, action)),
                    Output::Persist(_) | Output::Apply { .. } => {}
                }
            }
        }
        refused
    }

    /// What the snapshot task answers.
    fn snapshot(&mut self, id: ServerId, action: SnapshotAction) -> Option<Input> {
        let range = self.config.range;
        let server = self.servers.get_mut(&id).expect("a server");
        let core = server.core.as_ref().expect("a core that asks");
        match action {
            SnapshotAction::Take | SnapshotAction::Record => {
                let index = core.applied();
                let Some(term) = core.term_at(index).filter(|_| index > 0) else {
                    return Some(Input::SnapshotFailed {
                        to: id,
                        retake: true,
                    });
                };
                let kept = matches!(action, SnapshotAction::Take).then(|| Checkpoint {
                    index,
                    term,
                    config: core.applied_membership(),
                    generation: server.generation,
                    voters: server.voters.clone(),
                });
                server.record = Some((index, term, core.applied_membership()));
                server.checkpoint = kept;
                self.trace.push((
                    id.0,
                    TraceEvent::RaftSnapshot {
                        server: id.0,
                        range,
                        last_index: index,
                        last_term: term,
                        taken: true,
                    },
                ));
                Some(Input::SnapshotTaken { index, term })
            }
            SnapshotAction::Install { to, index, .. } => match &server.checkpoint {
                Some(checkpoint) if checkpoint.index == index => {
                    let term = core.term();
                    server.streams.insert(to, (term, index));
                    let stream = Wire::Checkpoint(term, checkpoint.clone());
                    self.wire.push((id, to, stream));
                    None
                }
                _ => Some(Input::SnapshotFailed { to, retake: true }),
            },
        }
    }

    fn answer(&mut self, leader: ServerId, asker: ServerId, number: u64) {
        let server = &self.servers[&leader];
        let answer = Wire::Answer(number, server.generation, server.voters.clone());
        self.wire.push((leader, asker, answer));
    }

    fn apply(&mut self, id: ServerId) {
        let range = self.config.range;
        let server = self.servers.get_mut(&id).expect("a server");
        let Some(core) = &server.core else { return };
        let index = core.applied() + 1;
        if index > core.commit() {
            return;
        }
        let Some(entry) = core.log().iter().find(|entry| entry.index == index) else {
            return;
        };
        let Entry { term, payload, .. } = entry.clone();
        let effect = match &payload {
            Payload::Command(_) => ApplyEffect::Applied,
            _ => ApplyEffect::None,
        };
        if let Payload::Config(config) = &payload
            && config.new_voters.is_none()
        {
            server.generation += 1;
            server.voters.clone_from(&config.voters);
        }
        self.counted.applied += 1;
        self.trace.push((
            id.0,
            TraceEvent::RaftApply {
                server: id.0,
                range,
                index,
                entry_term: term,
                hash: payload.hash(),
                key: None,
                effect,
            },
        ));
        self.step(id, Input::Applied(index));
    }

    fn deliver(&mut self, from: ServerId, to: ServerId, wire: Wire) {
        let now = self.clock(to);
        if matches!(
            wire,
            Wire::Checkpoint(..)
                | Wire::Core(Message::AppendEntries { .. } | Message::TimeoutNow { .. })
        ) {
            self.server(to).contact += 1;
        }
        match wire {
            Wire::Core(message) if self.core(to).is_some() => {
                self.step(to, Input::Message { from, message, now });
            }
            // A placeholder answers as a refused server does, and asks for a checkpoint.
            Wire::Core(Message::AppendEntries {
                term, prev_index, ..
            }) => {
                let answer = Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: now,
                    incarnation: 0,
                    refused: true,
                };
                self.wire.push((to, from, Wire::Core(answer)));
            }
            Wire::Core(_) => {}
            Wire::Checkpoint(term, checkpoint) => self.receive(from, to, term, checkpoint),
            Wire::Received(term, index, generation, made) => {
                let server = self.server(to);
                if server.streams.get(&from) != Some(&(term, index)) {
                    return;
                }
                server.streams.remove(&from);
                let input = match made {
                    Some(incarnation) => Input::SnapshotInstalled {
                        to: from,
                        index,
                        incarnation,
                    },
                    None => Input::SnapshotFailed {
                        to: from,
                        retake: server.generation != generation,
                    },
                };
                self.step(to, input);
            }
            Wire::Question(number) => self.question(from, to, number),
            Wire::Answer(number, generation, voters) => {
                self.collect(to, number, generation, &voters);
            }
        }
    }

    /// A whole checkpoint reaches `to`.
    fn receive(&mut self, from: ServerId, to: ServerId, term: Term, checkpoint: Checkpoint) {
        let range = self.config.range;
        let Checkpoint {
            index,
            term: last_term,
            config,
            generation,
            voters,
        } = checkpoint;
        self.numbers += 1;
        let number = self.numbers;
        let seed = self.next();
        let raft = self.config.clone();
        let server = self.servers.get_mut(&to).expect("a server");
        let made = if let Some(core) = &server.core {
            if term < core.term() || core.role() == Role::Leader {
                return;
            }
            if index > core.applied() {
                let record = Some((index, last_term, config.clone()));
                // An install over a replica that is there: its term, its vote and what its log
                // holds past the checkpoint stay.
                let vote = if term > core.term() {
                    None
                } else {
                    core.vote()
                };
                let tail: Vec<Entry> = if core.term_at(index) == Some(last_term) {
                    let log = core.log().iter();
                    log.filter(|entry| entry.index > index).cloned().collect()
                } else {
                    vec![]
                };
                let cut = tail.is_empty() && core.last_index() > index;
                server.core = Some(Raft::restore_compacted(
                    to,
                    Configuration::default(),
                    raft,
                    seed,
                    term,
                    vote,
                    index,
                    last_term,
                    Some(config),
                    tail,
                    false,
                ));
                server.record = record;
                server.generation = generation;
                server.voters = voters;
                server.checkpoint = None;
                if cut {
                    self.trace.push((
                        to.0,
                        TraceEvent::RaftTruncate {
                            server: to.0,
                            range,
                            from_index: index + 1,
                        },
                    ));
                }
                self.trace.push((
                    to.0,
                    TraceEvent::RaftSnapshot {
                        server: to.0,
                        range,
                        last_index: index,
                        last_term,
                        taken: false,
                    },
                ));
            }
            Some(server.incarnation)
        } else {
            let (kept, kept_term, kept_vote) = server.tombstone.unwrap_or_default();
            if self.rules.generation && generation < kept {
                self.counted.refused += 1;
                None
            } else {
                let (own_term, vote) = if self.rules.hard_state && kept_term >= term {
                    (kept_term, kept_vote.filter(|_| self.rules.vote))
                } else {
                    (term, None)
                };
                self.counted.above += u64::from(own_term > term);
                server.record = Some((index, last_term, config.clone()));
                server.core = Some(Raft::restore_compacted(
                    to,
                    Configuration::default(),
                    raft,
                    seed,
                    own_term,
                    vote,
                    index,
                    last_term,
                    Some(config),
                    vec![],
                    false,
                ));
                server.generation = generation;
                server.voters.clone_from(&voters);
                server.incarnation = number;
                server.checkpoint = None;
                self.counted.returned += u64::from(kept > 0);
                self.counted.older += u64::from(generation < kept);
                self.back = Some(to);
                let floor = (index, last_term);
                self.created(to, RangeCause::Snapshot, generation, &voters, floor, number);
                self.trace.push((
                    to.0,
                    TraceEvent::RaftRecovered {
                        server: to.0,
                        range,
                        term: own_term,
                        applied: index,
                        last_index: index,
                        incarnation: number,
                        state: RecoveredAs::Neither,
                    },
                ));
                Some(number)
            }
        };
        let received = Wire::Received(term, index, generation, made);
        self.wire.push((to, from, received));
    }

    fn question(&mut self, asker: ServerId, leader: ServerId, number: u64) {
        let Some(core) = self.core(leader) else {
            return;
        };
        let named = core.membership().is_voter(asker)
            || core
                .change_in_flight()
                .is_some_and(|change| change.new_voters.contains(&asker));
        if core.role() != Role::Leader || named {
            return;
        }
        if self.rules.round || self.rules.lease {
            self.numbers += 1;
            let (id, now) = (self.numbers, self.clock(leader));
            self.server(leader).asked.insert(id, (asker, number));
            let read = Input::Read {
                id,
                now,
                by_lease: self.rules.lease,
            };
            if self.step(leader, read) {
                self.server(leader).asked.remove(&id);
            }
        } else if core.applied() == core.commit()
            && core.term_at(core.commit()) == Some(core.term())
        {
            self.answer(leader, asker, number);
        }
    }

    fn collect(&mut self, id: ServerId, number: u64, generation: u64, voters: &[ServerId]) {
        let range = self.config.range;
        let server = self.servers.get_mut(&id).expect("a server");
        let Some(core) = &server.core else { return };
        let proves = generation > server.generation
            || (generation == server.generation && !server.voters.contains(&id));
        if server.question != Some((number, server.contact))
            || voters.contains(&id)
            || !proves
            || core.role() == Role::Leader
            || core.commit() > core.applied()
        {
            return;
        }
        let hard = (core.term(), core.vote());
        let kept = server.tombstone.unwrap_or_default();
        server.tombstone = Some((generation.max(kept.0), hard.0, hard.1));
        if self.below(4) == 0 {
            // The process ends here: the tombstone is on the disk, and so is the replica.
            self.counted.marked += 1;
            self.crash(id);
            return;
        }
        let server = self.servers.get_mut(&id).expect("a server");
        let removed = TraceEvent::RangeRemoved {
            range,
            generation: server.generation,
            incarnation: server.incarnation,
            cause: RangeRemovedCause::Collected,
        };
        server.core = None;
        server.record = None;
        server.checkpoint = None;
        server.question = None;
        server.asked.clear();
        server.streams.clear();
        self.trace.push((id.0, removed));
        self.counted.collected += 1;
    }

    /// The process ends and starts again: what the disk holds comes back, and nothing else.
    fn crash(&mut self, id: ServerId) {
        let seed = self.next();
        let raft = self.config.clone();
        let first = Configuration::of(&self.first);
        self.counted.crashed += 1;
        let server = self.servers.get_mut(&id).expect("a server");
        server.question = None;
        server.asked.clear();
        server.streams.clear();
        let Some(core) = &server.core else { return };
        let (index, term, config) = match &server.record {
            Some((index, term, config)) => (*index, *term, Some(config.clone())),
            None => (0, 0, None),
        };
        let log = core.log().iter();
        let tail: Vec<Entry> = log.filter(|entry| entry.index > index).cloned().collect();
        let applied = core.applied();
        server.core = Some(Raft::restore_compacted(
            id,
            first,
            raft,
            seed,
            core.term(),
            core.vote(),
            index,
            term,
            config,
            tail,
            false,
        ));
        self.step(id, Input::Applied(applied));
    }

    /// Applies everything `id` has committed.
    fn catch_up(&mut self, id: ServerId) {
        while self
            .core(id)
            .is_some_and(|core| core.applied() < core.commit())
        {
            let before = self.core(id).map(Raft::applied);
            self.apply(id);
            if self.core(id).map(Raft::applied) == before {
                return;
            }
        }
    }

    /// Everybody is up, nothing sent from here on is lost, and what was sent before is. The
    /// group has to elect a leader, commit, and take back every server that ever left it.
    fn heal(&mut self) -> Result<(), String> {
        const ROUNDS: u64 = 4000;
        let everyone: Vec<ServerId> = self.servers.keys().copied().collect();
        self.wire.clear();
        for id in &everyone {
            self.side.insert(*id, 0);
            self.awake.insert(*id);
            for to in std::mem::take(&mut self.server(*id).streams).into_keys() {
                self.step(*id, Input::SnapshotFailed { to, retake: false });
            }
        }
        let wanted: Vec<ServerId> = everyone
            .iter()
            .copied()
            .filter(|id| self.servers[id].tombstone.is_some())
            .collect();
        let floor = everyone
            .iter()
            .filter_map(|id| self.core(*id).map(Raft::commit))
            .max();
        let mut proposed = false;
        for round in 0..ROUNDS {
            for id in &everyone {
                self.step(*id, Input::Tick);
            }
            for _ in 0..4000 {
                if self.wire.is_empty() {
                    break;
                }
                self.now += 1;
                let (from, to, wire) = self.wire.remove(0);
                self.deliver(from, to, wire);
            }
            self.back = None;
            for id in &everyone {
                self.catch_up(*id);
            }
            let Some(leader) = everyone
                .iter()
                .copied()
                .filter(|id| self.leads(*id))
                .max_by_key(|id| self.core(*id).map(Raft::term))
            else {
                continue;
            };
            let core = self.core(leader).expect("a leader");
            let (names, joint) = (
                core.membership().voters.clone(),
                core.membership().new_voters.is_some(),
            );
            let settled = !core.changing() && !joint && core.applied() == core.commit();
            let commit = core.commit();
            let well = |id: &ServerId| {
                names.contains(id) && self.core(*id).is_some_and(|core| core.commit() >= commit)
            };
            if settled && wanted.iter().all(well) && Some(commit) > floor && proposed {
                self.counted.healed += 1;
                self.counted.slowest = self.counted.slowest.max(round);
                return Ok(());
            }
            if round % 40 == 39 {
                proposed |= !self.step(leader, Input::Propose(Bytes::from_static(b"well")));
                if settled && let Some(back) = wanted.iter().find(|id| !names.contains(id)) {
                    let mut next = names.clone();
                    next.push(*back);
                    next.sort_unstable();
                    self.step(leader, Input::Change(next));
                }
            }
        }
        let state: Vec<String> = everyone
            .iter()
            .map(|id| {
                let server = &self.servers[id];
                match &server.core {
                    Some(core) => format!(
                        "{}: {:?} term {} commit {} applied {} last {} generation {} {:?}",
                        id.0,
                        core.role(),
                        core.term(),
                        core.commit(),
                        core.applied(),
                        core.last_index(),
                        server.generation,
                        core.membership(),
                    ),
                    None => format!("{}: nothing, tombstone {:?}", id.0, server.tombstone),
                }
            })
            .collect();
        Err(format!("STUCK, wanted {wanted:?}: {}", state.join("; ")))
    }

    fn change(&mut self, leader: ServerId) {
        let now: Vec<ServerId> = self
            .core(leader)
            .map(|core| core.membership().voters.clone())
            .unwrap_or_default();
        let mut next: BTreeSet<ServerId> = now.iter().copied().collect();
        let everyone: Vec<ServerId> = self.servers.keys().copied().collect();
        for _ in 0..=self.below(2) {
            let one = self.one_of(&everyone).expect("there are servers");
            if !next.remove(&one) {
                next.insert(one);
            }
        }
        if next.len() < 2 {
            return;
        }
        if !self.step(leader, Input::Change(next.into_iter().collect())) {
            self.counted.changes += 1;
            // A change asked later takes the collectors' reads back.
            self.server(leader).asked.clear();
        }
    }

    /// Delivers the message at `at`, and now and then leaves a copy to arrive again.
    fn take(&mut self, at: usize) {
        let again = self.below(8) == 0;
        let (from, to, wire) = if again {
            self.wire[at].clone()
        } else {
            self.wire.remove(at)
        };
        self.deliver(from, to, wire);
    }

    /// Delivers what a few servers have just sent each other, oldest first, and applies.
    fn settle(&mut self, among: &[ServerId]) {
        for _ in 0..80 {
            let from = self.wire.len().saturating_sub(40);
            let found = self.wire[from..]
                .iter()
                .position(|(a, b, _)| among.contains(a) && among.contains(b));
            let Some(at) = found else { break };
            self.now += 1;
            self.take(from + at);
            if self.back.is_some() {
                return;
            }
        }
        for id in among {
            for _ in 0..self.below(12) {
                self.apply(*id);
            }
        }
    }

    /// Some of the awake servers on one side of the partition.
    fn some(&mut self) -> Vec<ServerId> {
        let awake: Vec<ServerId> = self.awake.iter().copied().collect();
        let Some(one) = self.one_of(&awake) else {
            return vec![];
        };
        let side = self.side[&one];
        let few = self.below(3) == 0;
        let mut some = Vec::new();
        for id in awake {
            if self.side[&id] == side && (id == one || !few || self.below(2) == 0) {
                some.push(id);
            }
        }
        some
    }

    /// The moment that matters: a server that has just come back is cut off with a few
    /// others, and one of them stands. Half the time they are whoever the draw says, and
    /// half the time those that hold the configuration it came back with.
    fn cut_with(&mut self, back: ServerId) {
        let mut with = vec![back];
        let alike = self.below(2) == 0;
        let came_with = self.core(back).map(|core| core.membership().clone());
        for id in (1..=SERVERS).map(ServerId) {
            let holds = self.core(id).map(|core| core.membership().clone()) == came_with;
            let drawn = self.below(2) == 0;
            if id != back && if alike { holds } else { drawn } {
                with.push(id);
            }
            self.side.insert(id, u64::from(!with.contains(&id)));
            self.awake.insert(id);
        }
        for _ in 0..4 {
            let stands = self.one_of(&with).expect("one came back");
            for _ in 0..25 {
                self.step(stands, Input::Tick);
            }
            if self.below(2) == 0 {
                self.late_votes(stands);
            }
            self.settle(&with);
        }
    }

    /// Every vote and pre-vote on the wire for `to`, however old, reaches it.
    fn late_votes(&mut self, to: ServerId) {
        let votes: Vec<(ServerId, Wire)> = self
            .wire
            .iter()
            .filter(|(_, at, wire)| {
                *at == to
                    && matches!(
                        wire,
                        Wire::Core(
                            Message::PreVoteResponse { .. } | Message::RequestVoteResponse { .. }
                        )
                    )
            })
            .map(|(from, _, wire)| (*from, wire.clone()))
            .collect();
        for (from, wire) in votes {
            self.deliver(from, to, wire);
        }
    }

    fn walk(&mut self) {
        self.now += 1;
        if let Some(back) = self.back.take()
            && self.below(3) == 0
        {
            return self.cut_with(back);
        }
        let everyone: Vec<ServerId> = self.servers.keys().copied().collect();
        if self.below(50) == 0 {
            let id = self.one_of(&everyone).expect("there are servers");
            return self.crash(id);
        }
        let awake: Vec<ServerId> = self.awake.iter().copied().collect();
        let leaders: Vec<ServerId> = awake.iter().copied().filter(|id| self.leads(*id)).collect();
        if self.below(40) == 0
            && let Some(leader) = self.one_of(&leaders)
        {
            let voters = self.core(leader).expect("it leads").membership().voters.clone();
            let to = self.one_of(&voters).expect("there are voters");
            self.step(leader, Input::Transfer(to));
            return;
        }
        match self.below(100) {
            0..30 => {
                let some = self.some();
                self.settle(&some);
            }
            30..45 => {
                if self.wire.is_empty() {
                    return;
                }
                // Any message that was ever sent, however old.
                let at = self.below(self.wire.len() as u64);
                let at = usize::try_from(at).unwrap();
                if self.awake.contains(&self.wire[at].1) {
                    self.take(at);
                }
            }
            45..68 => {
                if let Some(id) = self.one_of(&awake) {
                    let ticks = [1, 1, 2, 3, 12, 25][usize::try_from(self.below(6)).unwrap()];
                    for _ in 0..ticks {
                        self.step(id, Input::Tick);
                    }
                    // A stream nobody answers is given up.
                    if self.below(10) == 0 {
                        for to in std::mem::take(&mut self.server(id).streams).into_keys() {
                            self.step(id, Input::SnapshotFailed { to, retake: false });
                        }
                    }
                }
            }
            68..74 => {
                if let Some(id) = self.one_of(&awake) {
                    self.apply(id);
                }
            }
            74..80 => {
                if let Some(id) = self.one_of(&leaders) {
                    let command = Bytes::from(self.now.to_be_bytes().to_vec());
                    self.step(id, Input::Propose(command));
                }
            }
            80..88 => {
                if let Some(id) = self.one_of(&leaders) {
                    self.change(id);
                }
            }
            88..96 => {
                // Mostly a server that some leader leaves out.
                let out: Vec<ServerId> = everyone
                    .iter()
                    .copied()
                    .filter(|id| {
                        self.core(*id).is_some()
                            && !self.leads(*id)
                            && leaders.iter().any(|leader| {
                                !self.core(*leader).unwrap().membership().is_voter(*id)
                            })
                    })
                    .collect();
                let Some(id) = self.one_of(&out) else { return };
                self.numbers += 1;
                let number = self.numbers;
                let server = self.server(id);
                server.question = Some((number, server.contact));
                for to in everyone {
                    if to != id {
                        self.wire.push((id, to, Wire::Question(number)));
                    }
                }
                let some = self.some();
                self.settle(&some);
            }
            96..99 => {
                // Another partition, and other servers that stand still.
                let sides = 1 + self.below(3);
                for id in everyone {
                    let side = self.below(sides);
                    self.side.insert(id, side);
                    if self.below(5) == 0 {
                        self.awake.remove(&id);
                    } else {
                        self.awake.insert(id);
                    }
                }
            }
            _ => {
                for id in everyone {
                    self.side.insert(id, 0);
                    self.awake.insert(id);
                }
            }
        }
        while self.wire.len() > 1500 {
            // Something has to be lost: any one of them.
            let at = self.below(self.wire.len() as u64);
            self.wire.remove(usize::try_from(at).unwrap());
        }
    }

    /// Issue 349: nobody that may campaign can win, and a server could that its own latest
    /// configuration leaves out.
    fn left_out(&self) -> bool {
        let could = |id: ServerId, core: &Raft| {
            let last = |core: &Raft| (core.last_term(), core.last_index());
            let votes: Vec<ServerId> = self
                .servers
                .keys()
                .copied()
                .filter(|v| *v == id || self.core(*v).is_some_and(|it| last(it) <= last(core)))
                .collect();
            core.membership().has_majority(&votes)
        };
        let winners: Vec<bool> = self
            .servers
            .keys()
            .filter_map(|id| self.core(*id).map(|core| (*id, core)))
            .filter(|(id, core)| could(*id, core))
            .map(|(id, core)| core.membership().is_voter(id))
            .collect();
        !winners.is_empty() && !winners.contains(&true)
    }

    fn verdict(&self) -> Option<String> {
        let traced = self
            .trace
            .iter()
            .map(|(node, event)| Traced::new(Some(*node), event));
        invariants::all(traced).err()
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The walks of one part under one set of rules, and what each seed broke or left stuck.
fn walks(name: &str, rules: Rules, part: u64, safe: bool) {
    let (seeds, steps) = (number("ANANKE_SEEDS", 20) * 200, 2000);
    let from = (1 + part) * 1_000_000;
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
    let done: Vec<_> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..threads)
            .map(|at| {
                scope.spawn(move || {
                    let (mut all, mut broken, mut stuck) =
                        (Counted::default(), BTreeMap::new(), BTreeMap::new());
                    for seed in (from + at..from + seeds).step_by(threads as usize) {
                        let mut walk = Walk::new(seed, rules);
                        for _ in 0..steps {
                            walk.walk();
                        }
                        let mut ill = walk.verdict();
                        // One walk in five is healed: a healing costs more than a walk.
                        if ill.is_none() && seed % 5 == 0 {
                            match walk.heal() {
                                Err(_) if walk.left_out() => walk.counted.left_out += 1,
                                Err(why) => drop(stuck.insert(seed, why)),
                                Ok(()) => {}
                            }
                            ill = walk.verdict();
                        }
                        all.add(walk.counted);
                        if let Some(why) = ill {
                            broken.insert(seed, why);
                        }
                    }
                    (all, broken, stuck)
                })
            })
            .collect();
        running
            .into_iter()
            .map(|thread| thread.join().expect("a walk"))
            .collect()
    });
    let (mut all, mut broken, mut stuck) = (Counted::default(), BTreeMap::new(), BTreeMap::new());
    for (counted, failed, left) in done {
        all.add(counted);
        broken.extend(failed);
        stuck.extend(left);
    }
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for why in broken.values() {
        let kind = why.split(':').next().unwrap_or_default();
        *kinds.entry(kind.to_owned()).or_default() += 1;
    }
    println!(
        "ATTACK-WALK {name}, part {part}: {seeds} walks, broken {}, {kinds:?}, stuck {}; {all:?}",
        broken.len(),
        stuck.len()
    );
    for (seed, why) in broken.iter().chain(&stuck).take(6) {
        println!("ATTACK-WALK   seed {seed}: {why}");
    }
    if safe {
        assert!(broken.is_empty(), "{name}: a check broke");
        assert!(stuck.is_empty(), "{name}: a group stayed stuck");
    }
}

const NONE: Rules = Rules {
    generation: false,
    hard_state: false,
    vote: false,
    round: true,
    lease: false,
};
const DESIGN: Rules = Rules {
    generation: true,
    hard_state: true,
    vote: true,
    round: true,
    lease: false,
};
const NO_ROUND: Rules = Rules {
    round: false,
    ..DESIGN
};
const TERM_ONLY: Rules = Rules {
    vote: false,
    ..DESIGN
};
const GENERATION_ONLY: Rules = Rules {
    generation: true,
    ..NONE
};

macro_rules! parts {
    ($($name:ident: $what:expr, $rules:expr, $part:expr, $safe:expr;)*) => {
        $(
            #[test]
            fn $name() {
                walks($what, $rules, $part, $safe);
            }
        )*
    };
}

parts! {
    walk_no_rule_0: "no rule", NONE, 0, false;
    walk_no_rule_1: "no rule", NONE, 1, false;
    walk_design_0: "the design", DESIGN, 0, true;
    walk_design_1: "the design", DESIGN, 1, true;
    walk_design_2: "the design", DESIGN, 2, true;
    walk_design_3: "the design", DESIGN, 3, true;
    walk_term_only_0: "the term and not the vote", TERM_ONLY, 0, true;
    walk_term_only_1: "the term and not the vote", TERM_ONLY, 1, true;
    walk_term_only_2: "the term and not the vote", TERM_ONLY, 2, true;
    walk_term_only_3: "the term and not the vote", TERM_ONLY, 3, true;
    walk_generation_only_0: "the generation alone", GENERATION_ONLY, 0, false;
    walk_generation_only_1: "the generation alone", GENERATION_ONLY, 1, false;
    walk_generation_only_2: "the generation alone", GENERATION_ONLY, 2, false;
    walk_no_round_0: "the design without the round", NO_ROUND, 0, false;
    walk_no_round_1: "the design without the round", NO_ROUND, 1, false;
    walk_no_round_2: "the design without the round", NO_ROUND, 2, false;
}

impl Walk {
    /// Delivers every message that `may` lets through, oldest first, until none is left or a
    /// server has just come back. Who gets one applies what it has committed.
    fn run(&mut self, may: impl Fn(ServerId, ServerId, &Wire) -> bool) {
        for _ in 0..10_000 {
            let found = self.wire.iter().position(|(from, to, wire)| may(*from, *to, wire));
            let Some(at) = found else { return };
            self.now += 1;
            let (from, to, wire) = self.wire.remove(at);
            self.deliver(from, to, wire);
            self.catch_up(to);
            if self.back == Some(ServerId(3)) {
                return;
            }
        }
    }

    fn tick(&mut self, id: ServerId) {
        self.now += self.config.tick_nanos;
        self.step(id, Input::Tick);
    }

    /// `id` stands before anybody else does. Whether it leads.
    fn elect(&mut self, id: ServerId, among: &[ServerId]) -> bool {
        for other in among.iter().filter(|other| **other != id) {
            for _ in 0..10 {
                self.tick(*other);
            }
        }
        for _ in 0..40 {
            let before = self.wire.len();
            self.tick(id);
            let stands = |(from, _, wire): &(ServerId, ServerId, Wire)| {
                *from == id && matches!(wire, Wire::Core(Message::PreVote { .. }))
            };
            if self.wire[before..].iter().any(stands) {
                break;
            }
        }
        self.run(|from, to, _| among.contains(&from) && among.contains(&to));
        self.leads(id)
    }

    fn config_of(&self, id: ServerId) -> Option<&Configuration> {
        self.core(id).map(Raft::membership)
    }
}

/// A leader's machine is suspended while the others move on, and the range takes server 3 back
/// and commits the end of that change with it. The leader wakes, its lease still good by its
/// own clock, and server 3 asks it. Whether server 3 deleted its replica, whether a server
/// without the committed entry led afterwards, and what broke; or where the draw went another
/// way.
fn suspended(
    seed: u64,
    rules: Rules,
) -> Result<(bool, bool, Option<String>), &'static str> {
    let [one, two, three, four] = [1, 2, 3, 4].map(ServerId);
    let mut walk = Walk::empty(seed, rules);
    walk.config.snapshot_threshold = 2;
    walk.begin(seed, 3);
    let within = |among: [ServerId; 3]| {
        move |from: ServerId, to: ServerId, _: &Wire| among.contains(&from) && among.contains(&to)
    };
    // Server 1 leads and moves the range from 3 to 4. Server 3 hears nothing of it.
    if !walk.elect(one, &[one, two, three]) {
        return Err("1 does not lead");
    }
    walk.wire.clear();
    if walk.step(one, Input::Change(vec![one, two, four])) {
        return Err("1 refuses the move");
    }
    for _ in 0..150 {
        walk.tick(one);
        walk.run(within([one, two, four]));
    }
    let moved = Configuration::of(&[one, two, four]);
    for id in [one, two, four] {
        if walk.config_of(id) != Some(&moved) || walk.servers[&id].generation != 2 {
            return Err("the move is not over");
        }
    }
    // Its machine is suspended here. Server 2 leads, and takes 3 back in place of 4.
    let asleep = walk.now;
    walk.wire.clear();
    if !walk.elect(two, &[two, four]) {
        return Err("2 does not lead");
    }
    if walk.step(two, Input::Change(vec![one, two, three])) {
        return Err("2 refuses to take 3 back");
    }
    // Where the checkpoint falls depends on how many entries there are.
    for _ in 0..seed % 4 {
        walk.step(two, Input::Propose(Bytes::from_static(b"more")));
    }
    let back = Configuration::of(&[one, two, three]);
    let ends = |wire: &Wire| {
        matches!(wire, Wire::Core(Message::AppendEntries { entries, .. })
            if entries.iter().any(|entry| entry.payload == Payload::Config(back.clone())))
    };
    // What ends the change waits on the wire. Server 2's checkpoint is from before it, and of
    // the generation that the sleeping leader holds.
    let below = |walk: &Walk| {
        walk.servers[&two]
            .checkpoint
            .as_ref()
            .is_some_and(|kept| kept.generation == 2)
    };
    for _ in 0..60 {
        walk.tick(two);
        walk.run(|from, to, wire| within([two, three, four])(from, to, wire) && !ends(wire));
        if walk.config_of(two) == Some(&back) && below(&walk) {
            break;
        }
    }
    if walk.config_of(two) != Some(&back) {
        return Err("the end of the change is not appended");
    }
    if !below(&walk) {
        if seed < 8 {
            for id in [two, three, four] {
                let server = &walk.servers[&id];
                let core = server.core.as_ref().expect("a replica");
                let kept = server.checkpoint.as_ref();
                println!(
                    "ATTACK-SUSPENDED seed {seed}: {} is {:?} at {}, commit {} applied {} last {} \
                     snapshot {:?} generation {}, log {:?}, checkpoint {:?}",
                    id.0,
                    core.role(),
                    core.term(),
                    core.commit(),
                    core.applied(),
                    core.last_index(),
                    core.snapshot(),
                    server.generation,
                    core.log(),
                    kept.map(|kept| (kept.index, kept.generation, &kept.config)),
                );
            }
        }
        return Err("no checkpoint from below the end of the change");
    }
    let joint = walk.config_of(four).expect("4 holds a replica").clone();
    if joint.new_voters.is_none() || walk.config_of(three) != Some(&joint) {
        return Err("3 and 4 do not both hold the joint entry alone");
    }
    // It reaches server 3, whose word commits it, and nothing reaches server 3 after that.
    let index_of_end = |walk: &Walk| {
        let log = walk.core(two).expect("2 leads").log();
        let end = log.iter().find(|entry| entry.payload == Payload::Config(back.clone()));
        end.map(|entry| (entry.index, entry.term))
    };
    let (end, end_term) = index_of_end(&walk).ok_or("2 has compacted the end of the change")?;
    let at = walk.wire.iter().position(|(_, to, wire)| *to == three && ends(wire));
    let at = at.ok_or("the end of the change was not sent to 3")?;
    let (from, to, wire) = walk.wire.remove(at);
    walk.wire.clear();
    walk.deliver(from, to, wire);
    walk.catch_up(three);
    walk.run(|from, to, _| (from, to) == (three, two));
    walk.catch_up(two);
    if walk.core(two).expect("2 leads").commit() < end {
        return Err("3's word does not commit the end of the change");
    }
    if walk.core(three).expect("3 holds a replica").commit() >= end {
        return Err("3 has heard that the change is over");
    }
    walk.wire.clear();
    // Ten seconds later server 1 wakes, and server 3, silent for that long, asks it.
    walk.now += 10_000_000_000;
    let away = walk.now - asleep;
    walk.slept.insert(one, away);
    for _ in 0..10 {
        if walk.core(three).is_none() {
            break;
        }
        walk.numbers += 1;
        let number = walk.numbers;
        let server = walk.server(three);
        server.question = Some((number, server.contact));
        walk.deliver(three, one, Wire::Question(number));
        // The question's round reaches everybody it is sent to.
        walk.run(|from, to, _| from == one || to == one);
    }
    let deleted = walk.core(three).is_none();
    if deleted {
        // Server 2 still leads and still counts server 3 as a voter. Its next heartbeat finds
        // a placeholder, so it streams its last checkpoint.
        walk.wire.clear();
        for _ in 0..2 {
            walk.tick(two);
        }
        walk.run(|from, to, _| [two, three].contains(&from) && [two, three].contains(&to));
        walk.back.take().ok_or("3 does not come back")?;
    }
    // Server 2 is cut off from the rest, and they elect whom they can.
    walk.wire.clear();
    let mut led = false;
    for _ in 0..5 {
        walk.elect(four, &[one, three, four]);
        walk.run(within([one, three, four]));
        led |= [one, three, four].iter().any(|id| {
            let core = walk.core(*id);
            core.is_some_and(|core| {
                core.role() == Role::Leader
                    && core.term() > end_term
                    && core.term_at(end) != Some(end_term)
            })
        });
        if led {
            break;
        }
    }
    if !led {
        assert!(walk.heal().is_ok(), "seed {seed}: the group comes back");
    }
    Ok((deleted, led, walk.verdict()))
}

/// ATTACK(readd-vote): R1 as designed, and the answer given by the core's lease, as the rebuild
/// has it, or by a round, as R2 has it.
#[test]
fn a_lease_kept_over_a_suspension_gets_past_the_tombstone() {
    for (name, rules) in [
        (
            "the lease may answer",
            Rules {
                round: false,
                lease: true,
                ..DESIGN
            },
        ),
        ("only a round may answer", DESIGN),
    ] {
        let (mut reached, mut deleted, mut led) = (0, 0, 0);
        let mut broken: BTreeMap<String, usize> = BTreeMap::new();
        let mut elsewhere: BTreeMap<&str, usize> = BTreeMap::new();
        let mut first = None;
        for seed in 0..2000 {
            let (gone, wrong, verdict) = match suspended(seed, rules) {
                Ok(seen) => seen,
                Err(why) => {
                    *elsewhere.entry(why).or_default() += 1;
                    continue;
                }
            };
            reached += 1;
            deleted += usize::from(gone);
            led += usize::from(wrong);
            if let Some(why) = verdict {
                let kind = why.split(':').next().unwrap_or_default().to_owned();
                *broken.entry(kind).or_default() += 1;
                first.get_or_insert((seed, why));
            }
        }
        println!(
            "ATTACK-SUSPENDED {name}: {reached} of 2000 seeds reach the question; server 3 \
             deleted its replica on {deleted}, a server without the committed entry led on {led}, \
             broken {broken:?}; first {first:?}; elsewhere {elsewhere:?}"
        );
        assert!(reached > 100, "{name}: {reached}");
        if rules.round {
            assert_eq!((deleted, led, broken.len()), (0, 0, 0), "{name}");
        } else {
            assert_eq!((deleted, led), (reached, reached), "{name}");
            assert_eq!(broken.values().sum::<usize>(), reached, "{name}");
        }
    }
}

/// ATTACK(readd-vote): the one stuck group that is not issue 349's shape, looked at closely.
#[test]
fn look_at_the_stuck_seed() {
    let seed = 1_189_935;
    let (generation, round, lease) = (true, true, false);
    let all = [
        ("the design", DESIGN),
        ("the term and not the vote", Rules { vote: false, ..DESIGN }),
        (
            "the generation alone",
            Rules { generation, hard_state: false, vote: false, round, lease },
        ),
        ("no rule", NONE),
    ];
    for (name, rules) in all {
        let mut walk = Walk::new(seed, rules);
        for _ in 0..2000 {
            walk.walk();
        }
        let before: Vec<String> = walk
            .servers
            .iter()
            .map(|(id, server)| match &server.core {
                Some(core) => format!(
                    "{}: {:?} term {} commit {} last {} snapshot {:?} generation {} {:?}, its \
                     checkpoint {:?}, tombstone {:?}",
                    id.0,
                    core.role(),
                    core.term(),
                    core.commit(),
                    core.last_index(),
                    core.snapshot(),
                    server.generation,
                    core.membership(),
                    server.checkpoint.as_ref().map(|kept| (kept.index, kept.term, kept.generation)),
                    server.tombstone,
                ),
                None => format!("{}: nothing, tombstone {:?}", id.0, server.tombstone),
            })
            .collect();
        println!("ATTACK-STUCK {name}: at the end of the walk:");
        for line in before {
            println!("ATTACK-STUCK   {line}");
        }
        match walk.heal() {
            Ok(()) => {
                println!("ATTACK-STUCK {name}: it came back, in {} rounds", walk.counted.slowest);
                continue;
            }
            Err(why) => println!("ATTACK-STUCK {name}: {why}"),
        }
        let leaders: Vec<ServerId> = walk
            .servers
            .keys()
            .copied()
            .filter(|id| walk.leads(*id))
            .collect();
        for leader in &leaders {
            let whole = format!("{:?}", walk.core(*leader).expect("it leads"));
            let from = whole.find("progress:").unwrap_or(0);
            println!("ATTACK-STUCK   leader {}: {}", leader.0, &whole[from..]);
            let server = &walk.servers[leader];
            println!(
                "ATTACK-STUCK   its checkpoint {:?}, its record {:?}, its streams {:?}, log from {}",
                server.checkpoint,
                server.record,
                server.streams,
                walk.core(*leader).map_or(0, Raft::first_index),
            );
        }
        let whole = format!("{:?}", walk.core(ServerId(3)));
        println!("ATTACK-STUCK   server 3: {whole}");
        let everyone: Vec<ServerId> = walk.servers.keys().copied().collect();
        for round in 0..45 {
            for id in &everyone {
                walk.step(*id, Input::Tick);
            }
            for _ in 0..4000 {
                if walk.wire.is_empty() {
                    break;
                }
                walk.now += 1;
                let (from, to, wire) = walk.wire.remove(0);
                if from == ServerId(3) || to == ServerId(3) {
                    println!("ATTACK-STUCK   round {round}: {} to {}: {wire:?}", from.0, to.0);
                }
                walk.deliver(from, to, wire);
            }
            for id in &everyone {
                walk.catch_up(*id);
            }
        }
    }
}

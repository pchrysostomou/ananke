//! PROTOTYPE(readd-vote): random schedules over the real cores, for the rules under which a
//! server comes back to a group after it deleted its replica.
//!
//! Nothing bounds a delay here. Any message ever sent can arrive, more than once and at any
//! later time, and a server can stand still for as long as the walk likes. The walk plays what
//! a node does around its core: it applies, takes and streams checkpoints, asks a leader
//! whether it is out, deletes its replica on the answer, keeps a tombstone, and makes a new
//! replica from whatever checkpoint reaches it. A collection waits for no silence, so what
//! rests on the ten election timeouts (leases) is not walked.
//!
//! `WALKS` seeds of `WALK_STEPS` steps each, for every set of rules. The hole is rare on a
//! random schedule: without a rule about one seed in 700 shows it, and three of the first 600.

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
    /// The answer is confirmed by a round begun after the question. Without it a leader
    /// answers from its applied state, as one that trusts a clock that stood still does.
    round: bool,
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
}

struct Walk {
    draw: u64,
    rules: Rules,
    config: RaftConfig,
    servers: BTreeMap<ServerId, Server>,
    /// Everything sent and not yet forgotten, oldest first.
    wire: Vec<(ServerId, ServerId, Wire)>,
    /// Which side of a partition each server is on, and who is awake.
    side: BTreeMap<ServerId, u64>,
    awake: BTreeSet<ServerId>,
    now: u64,
    numbers: u64,
    /// A server that has just come back.
    back: Option<ServerId>,
    trace: Vec<(u64, TraceEvent)>,
    counted: Counted,
}

impl Walk {
    fn new(seed: u64, rules: Rules) -> Self {
        let mut walk = Self {
            draw: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d,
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
            numbers: 1,
            back: None,
            trace: Vec::new(),
            counted: Counted::default(),
        };
        // Some leaders keep an old checkpoint for long, and some take one at every turn.
        walk.config.snapshot_threshold =
            2 + [walk.below(8), walk.below(80)][usize::try_from(walk.draw % 2).unwrap()];
        let first = 3 + walk.below(3);
        let voters: Vec<ServerId> = (1..=first).map(ServerId).collect();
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
        walk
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
                        let (now, incarnation) = (self.now, self.servers[&id].incarnation);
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
        let now = self.now;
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
                    (kept_term, kept_vote)
                } else {
                    (term, None)
                };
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
        if self.rules.round {
            self.numbers += 1;
            let (id, now) = (self.numbers, self.now);
            self.server(leader).asked.insert(id, (asker, number));
            let read = Input::Read {
                id,
                now,
                by_lease: false,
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
        let removed = TraceEvent::RangeRemoved {
            range,
            generation: server.generation,
            incarnation: server.incarnation,
            cause: RangeRemovedCause::Collected,
        };
        server.core = None;
        server.checkpoint = None;
        server.question = None;
        server.asked.clear();
        server.streams.clear();
        self.trace.push((id.0, removed));
        self.counted.collected += 1;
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
            self.settle(&with);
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
        let awake: Vec<ServerId> = self.awake.iter().copied().collect();
        let leaders: Vec<ServerId> = awake.iter().copied().filter(|id| self.leads(*id)).collect();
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

/// Every seed under one set of rules: what was walked, and each seed that broke a check.
fn walks(rules: Rules) -> (Counted, BTreeMap<u64, String>) {
    let (seeds, steps) = (number("WALKS", 600), number("WALK_STEPS", 2000));
    let threads = number("WALK_THREADS", 4);
    let done: Vec<_> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..threads)
            .map(|at| {
                scope.spawn(move || {
                    let (mut all, mut broken) = (Counted::default(), BTreeMap::new());
                    for seed in (at..seeds).step_by(usize::try_from(threads).unwrap()) {
                        let mut walk = Walk::new(seed, rules);
                        for _ in 0..steps {
                            walk.walk();
                        }
                        let counted = walk.counted;
                        all.collected += counted.collected;
                        all.returned += counted.returned;
                        all.older += counted.older;
                        all.refused += counted.refused;
                        all.changes += counted.changes;
                        all.leaders += counted.leaders;
                        all.applied += counted.applied;
                        if let Some(why) = walk.verdict() {
                            broken.insert(seed, why);
                        }
                    }
                    (all, broken)
                })
            })
            .collect();
        running
            .into_iter()
            .map(|thread| thread.join().expect("a walk"))
            .collect()
    });
    let (mut all, mut broken) = (Counted::default(), BTreeMap::new());
    for (counted, failed) in done {
        all.collected += counted.collected;
        all.returned += counted.returned;
        all.older += counted.older;
        all.refused += counted.refused;
        all.changes += counted.changes;
        all.leaders += counted.leaders;
        all.applied += counted.applied;
        broken.extend(failed);
    }
    (all, broken)
}

#[test]
fn no_returned_replica_breaks_raft_on_a_random_schedule() {
    let of = |generation, hard_state, round| Rules {
        generation,
        hard_state,
        round,
    };
    let only = number("WALK_RULES", u64::MAX);
    for (at, (name, rules, safe)) in (0u64..).zip([
        ("no rule", of(false, false, true), false),
        ("the term and the vote alone", of(false, true, true), false),
        ("the generation alone", of(true, false, true), true),
        ("R1 without R2", of(true, true, false), true),
        ("R1 and R2", of(true, true, true), true),
    ]) {
        if only != u64::MAX && only != at {
            continue;
        }
        let (counted, broken) = walks(rules);
        let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
        for why in broken.values() {
            let kind = why.split(':').next().unwrap_or_default();
            *kinds.entry(kind.to_owned()).or_default() += 1;
        }
        eprintln!(
            "WALK, {name}: broken {}, {kinds:?}; {counted:?}",
            broken.len()
        );
        for (seed, why) in broken.iter().take(3) {
            eprintln!("  seed {seed}: {why}");
        }
        if name == "R1 and R2" {
            assert!(broken.is_empty(), "{name}");
        } else if !safe {
            assert!(
                !broken.is_empty(),
                "{name}: the walk does not reach the hole"
            );
        }
    }
}

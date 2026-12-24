//! `sim/returning.rs` (#346, D-211): a server that leaves its group and comes back to it, on
//! Raft's cores alone.
//!
//! A node deletes its replica of a range that dropped it, and may be given another one later.
//! The new replica is made from a leader's checkpoint. The entries that the old one
//! acknowledged and the votes that it gave are gone, and others may still count them. D-211 says
//! what the node keeps of them, and who may tell it that it is out. [`Rules`] takes each part of
//! that away by itself.
//!
//! There is no simulator here. The cores are the crate's own, and the schedule steps them by
//! hand, so no message has a bound on its delay. What stands around the cores is this file's: a
//! wire, a state machine that is a generation with its voters, one checkpoint for each server,
//! the placeholder that a server without a replica is, and the mark. The node's own code for
//! them runs on whole nodes, in `sim/collection.rs` and `sim/ranges/registration.rs`.
//!
//! **A random schedule** ([`walk`]). Six servers, and [`STEPS`] draws. Any message may arrive at
//! any later time, more than once or never. Servers stand still, stop and start again. Members
//! change, servers left out ask and delete, and come back. One walk in five is healed at its end:
//! everybody is up, nothing more is lost, and the group has to commit and take back every server
//! that ever left it. The walks find a node that takes a checkpoint from before its removal.
//! They are weak for the rest: a lost term or vote, and an answer by the lease, broke nothing in
//! hundreds of thousands of them. [`claimed`] and [`suspended`] are built for one schedule each,
//! and `crates/ananke-raft/tests/membership.rs` has the one for the term.
//!
//! **The claim of #346** ([`claimed`]). Server 1 leads {1, 2, 3} and has a checkpoint from before
//! the change that follows. Server 2 is cut off. The range moves from 3 to 4, so the joint entry
//! commits on {1, 3} and on {1, 4}. Server 3 is told that it is out and deletes its replica. It is
//! made again from the checkpoint, where it is a voter of {1, 2, 3} and has none of what was
//! committed since. Servers 2 and 3 are a majority of those three.
//!
//! **A leader that stood still** ([`suspended`]). Server 1 leads and moves the range from 3 to 4.
//! Its machine is suspended. Server 2 leads and takes 3 back in place of 4, and 3's own word
//! commits the end of that change. Server 1 wakes. By its clock no time has passed, so its lease
//! is good, and server 3 asks it.
// D-211

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{
    ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RecoveredAs, RemovalKept,
    TraceEvent,
};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_shard::invariants::Fold;
use bytes::Bytes;

/// The servers of a walk.
const SERVERS: u64 = 6;
/// How many draws a walk makes.
pub const STEPS: u64 = 2_000;
/// The rounds a healing may take: far past the 1,082 of the slowest one seen.
const HEALING: u64 = 4_000;

/// What a node keeps of a replica that it deletes, and who may tell it that it is out.
#[derive(Clone, Copy, Debug)]
pub struct Rules {
    /// The node takes no checkpoint from below the generation of the answer it left on.
    pub generation: bool,
    /// The next replica starts in no lower term than the old one's last.
    pub term: bool,
    /// It keeps the old one's vote in that term.
    pub vote: bool,
    /// The leader's lease may confirm that a node is out. Otherwise a heartbeat round sent at or
    /// after the question has to.
    pub by_lease: bool,
}

impl Rules {
    /// D-211's.
    pub const CORRECT: Self = Self {
        generation: true,
        term: true,
        vote: true,
        by_lease: false,
    };
}

/// A leader's checkpoint: its last entry, the configuration there, and the state machine's
/// generation and voters.
#[derive(Clone, Debug)]
struct Checkpoint {
    index: Index,
    term: Term,
    config: Configuration,
    generation: u64,
    voters: Vec<ServerId>,
}

/// What the wire carries.
#[derive(Clone, Debug)]
enum Carried {
    /// A core's message, or a placeholder's answer.
    Core(Message),
    /// A checkpoint, whole, with its stream's term.
    Checkpoint(Term, Checkpoint),
    /// The receiver's answer to one: the stream's term and index, the checkpoint's generation,
    /// and the incarnation of the replica it went into. `None` where the node refused it.
    Received(Term, Index, u64, Option<u64>),
    /// A collector's question, by its number.
    Question(u64),
    /// A leader's answer to one: its descriptor's generation and voters.
    Answer(u64, u64, Vec<ServerId>),
}

/// A node and what it holds of the group.
#[derive(Default)]
struct Server {
    core: Option<Raft>,
    generation: u64,
    voters: Vec<ServerId>,
    incarnation: u64,
    checkpoint: Option<Checkpoint>,
    /// What the node keeps of the replicas that it deleted: the generation, the term, the vote.
    mark: Option<(u64, Term, Option<ServerId>)>,
    /// How often a leader was heard. An answer to an older question proves nothing.
    contact: u64,
    question: Option<(u64, u64)>,
    /// The collectors' reads that the core holds, and who asked what.
    asked: BTreeMap<u64, (ServerId, u64)>,
    streams: BTreeMap<ServerId, (Term, Index)>,
    /// The snapshot record: a restart's log begins after it.
    record: Option<(Index, Term, Configuration)>,
}

/// What the walks did.
#[derive(Clone, Copy, Debug, Default)]
pub struct Counted {
    /// Replicas that their node deleted.
    pub collected: u64,
    /// Replicas made on a node that had deleted one.
    pub returned: u64,
    /// Of those, the ones from a state older than the removal.
    pub older: u64,
    /// Checkpoints refused for being older than the removal.
    pub refused: u64,
    /// New replicas whose kept term was above their leader's.
    pub above: u64,
    /// Servers that stopped and started again, and of those the ones that did it between the
    /// mark and the deletion.
    pub crashed: u64,
    /// See `crashed`.
    pub between: u64,
    /// Groups that were healed and came back.
    pub healed: u64,
    /// Groups that no healing brings back, for #349's reason and no other.
    pub left_out: u64,
}

impl Counted {
    /// Adds another walk's.
    pub fn add(&mut self, other: Self) {
        self.collected += other.collected;
        self.returned += other.returned;
        self.older += other.older;
        self.refused += other.refused;
        self.above += other.above;
        self.crashed += other.crashed;
        self.between += other.between;
        self.healed += other.healed;
        self.left_out += other.left_out;
    }
}

/// How one schedule ended.
#[derive(Clone, Debug, Default)]
pub struct Ended {
    /// What it did.
    pub counted: Counted,
    /// The first of Raft's checks that it broke.
    pub broken: Option<String>,
    /// Check 23's violation (SHARD.md §8), which names the cause where there is one.
    pub returned_wrongly: Option<String>,
    /// The state of a healed group that did not come back.
    pub stuck: Option<String>,
    /// A verifier's probe of check 13.
    pub thirteen: Thirteen,
    /// A second verifier's.
    pub held: Held,
}

/// A second verifier's probe of check 13: the joint entries that took on a learner whose stores
/// did not answer the round, and whether the check named them.
#[derive(Clone, Debug, Default)]
pub struct Held {
    /// The voters that the leaders' joint entries took on.
    pub joined: usize,
    /// Those of whose stores none stood at the leader's term with the round's target in its log
    /// at any moment after the leader took the change on.
    pub untrue: usize,
    /// Of those, the ones whose node held no replica at the joint entry.
    pub without: usize,
    /// Of those, the ones whose node held another replica, short of the target.
    pub short: usize,
    /// The records of the first untrue one, and of the first with a short replica.
    pub first: Option<usize>,
    /// See `first`.
    pub first_short: Option<usize>,
    /// The record at which check 13 failed, and whether an untrue one was there.
    pub failed: Option<(usize, bool)>,
    /// What happened from the acceptance on, for the first short one or the first failure.
    pub history: Vec<String>,
}

/// A verifier's probe: what check 13 says of a schedule, and what the schedule says of it by a
/// reading of its own.
#[derive(Clone, Debug, Default)]
pub struct Thirteen {
    /// Check 13's verdict, where it is a violation.
    pub why: Option<String>,
    /// The voters that the leaders' joint entries took on.
    pub joined: usize,
    /// Of those, the ones at a later term than the leader's by then.
    pub gone_on: usize,
    /// The ones whose replica was deleted after it held the round's target at the leader's term.
    pub deleted: usize,
    /// Of those, the ones that had another replica by then.
    pub again: usize,
    /// The ones that never held the target at the leader's term.
    pub never: usize,
    /// Of those, the ones that check 13 passes.
    pub let_go: usize,
    /// At the joint entry that check 13 fails: the learner held the target at the leader's term.
    pub held: bool,
    /// Its replica had been deleted since.
    pub gone: bool,
    /// What happened from then on.
    pub history: Vec<String>,
}

/// One server's replica, as the probe follows it.
#[derive(Default)]
struct Followed {
    term: Term,
    last: Index,
    leads: Option<Term>,
    /// Per term, how far its log ever reached there, and the record where it first did.
    held: BTreeMap<Term, BTreeMap<Index, usize>>,
    /// The records of its deletions and of its creations.
    deleted: Vec<usize>,
    created: Vec<usize>,
}

/// A schedule's draws, one after another from its seed.
struct Draw(u64);

impl Draw {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d)
    }

    fn any(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.any() % n
    }

    /// One of `among`, if there is one.
    fn one_of(&mut self, among: &[ServerId]) -> Option<ServerId> {
        if among.is_empty() {
            return None;
        }
        let at = self.below(among.len() as u64);
        Some(among[at as usize])
    }
}

/// The servers, what is on the wire between them, and the draws.
struct Group {
    draw: Draw,
    /// The voters the group began with.
    first: Vec<ServerId>,
    rules: Rules,
    config: RaftConfig,
    servers: BTreeMap<ServerId, Server>,
    /// Everything sent and not yet forgotten, oldest first.
    wire: Vec<(ServerId, ServerId, Carried)>,
    /// Which side of a partition each server is on, and who is awake.
    side: BTreeMap<ServerId, u64>,
    awake: BTreeSet<ServerId>,
    now: u64,
    /// How long each machine was suspended. Its clock did not count that time.
    slept: BTreeMap<ServerId, u64>,
    numbers: u64,
    /// A server whose replica was just made again.
    back: Option<ServerId>,
    trace: Vec<TraceRecord>,
    /// The records after which a leader had a change under way that it had not before.
    taken_on: Vec<(usize, ServerId)>,
    counted: Counted,
    /// A verifier's bias: leaders sleep on a learner's true answer, and hear it first.
    sleepy: bool,
    /// The one asleep: how many draws are left, who answered, the leader, and the answer.
    asleep: Option<(u64, ServerId, ServerId, Carried)>,
}

impl Group {
    /// Servers 1 to `servers`, of which 1 to `first` are the group's voters. A leader takes a
    /// checkpoint every `threshold` entries.
    fn new(draw: Draw, rules: Rules, servers: u64, first: u64, threshold: u64) -> Self {
        let voters: Vec<ServerId> = (1..=first).map(ServerId).collect();
        let mut group = Self {
            draw,
            first: voters.clone(),
            rules,
            config: RaftConfig {
                max_batch: 4,
                snapshot_threshold: threshold,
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
            taken_on: Vec::new(),
            counted: Counted::default(),
            sleepy: false,
            asleep: None,
        };
        for id in (1..=servers).map(ServerId) {
            let mut server = Server::default();
            if voters.contains(&id) {
                let seed = group.draw.any();
                server.core = Some(Raft::restore(
                    id,
                    Configuration::of(&voters),
                    group.config.clone(),
                    seed,
                    0,
                    None,
                    vec![],
                ));
                server.generation = 1;
                server.voters.clone_from(&voters);
                server.incarnation = 1;
                group.created(id, RangeCause::Bootstrap, 1, &voters, (0, 0), 1);
            }
            group.servers.insert(id, server);
            group.side.insert(id, 0);
            group.awake.insert(id);
        }
        group
    }

    /// What `id`'s clock reads.
    fn clock(&self, id: ServerId) -> u64 {
        self.now - self.slept.get(&id).copied().unwrap_or(0)
    }

    fn record(&mut self, id: ServerId, event: TraceEvent) {
        let at = Instant::from_nanos(self.now);
        self.trace.push(TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(u32::try_from(id.0).expect("few servers"))),
            event,
        });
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
        let created = TraceEvent::RangeCreated {
            range: self.config.range,
            cause,
            parent: None,
            start: Bytes::new(),
            end: Bytes::new(),
            generation,
            voters: voters.iter().map(|voter| voter.0).collect(),
            floor_index: floor.0,
            floor_term: floor.1,
            incarnation,
        };
        self.record(id, created);
    }

    fn core(&self, id: ServerId) -> Option<&Raft> {
        self.servers[&id].core.as_ref()
    }

    fn server(&mut self, id: ServerId) -> &mut Server {
        self.servers.get_mut(&id).expect("a server")
    }

    fn everyone(&self) -> Vec<ServerId> {
        self.servers.keys().copied().collect()
    }

    fn leads(&self, id: ServerId) -> bool {
        self.core(id)
            .is_some_and(|core| core.role() == Role::Leader)
    }

    /// Steps `id`'s core and does what its node does with what comes out. Whether the core
    /// refused the input.
    fn step(&mut self, id: ServerId, input: Input) -> bool {
        let fresh = matches!(input, Input::Change(_))
            && self
                .core(id)
                .is_some_and(|core| core.change_in_flight().is_none());
        let before = self.trace.len();
        let mut inputs = vec![input];
        let mut refused = false;
        while let Some(input) = inputs.pop() {
            let Some(core) = self.server(id).core.as_mut() else {
                return true;
            };
            for output in core.step(input) {
                match output {
                    Output::Send { to, mut message } => {
                        let (now, held) = (self.clock(id), self.servers[&id].incarnation);
                        match &mut message {
                            Message::AppendEntries { sent, .. } => *sent = now,
                            Message::AppendEntriesResponse {
                                incarnation, local, ..
                            } => {
                                *incarnation = held;
                                *local = now;
                            }
                            _ => {}
                        }
                        self.wire.push((id, to, Carried::Core(message)));
                    }
                    Output::Trace(event) => self.record(id, event),
                    Output::Rejected { .. } => refused = true,
                    Output::ReadReady {
                        id: read, lease, ..
                    } => {
                        if let Some((asker, number)) = self.server(id).asked.remove(&read) {
                            self.answer(id, asker, number, lease);
                        }
                    }
                    Output::ReadDropped { id: read } => {
                        self.server(id).asked.remove(&read);
                    }
                    Output::Snapshot(action) => inputs.extend(self.snapshot(id, &action)),
                    Output::Persist(_) | Output::Apply { .. } => {}
                }
            }
        }
        if fresh
            && self
                .core(id)
                .is_some_and(|core| core.change_in_flight().is_some())
        {
            self.taken_on.push((before, id));
        }
        refused
    }

    /// What the snapshot task does for `id`'s core, and what it tells it at once.
    fn snapshot(&mut self, id: ServerId, action: &SnapshotAction) -> Option<Input> {
        let range = self.config.range;
        let server = self.servers.get_mut(&id).expect("a server");
        let core = server.core.as_ref().expect("a core that asks");
        match *action {
            SnapshotAction::Take | SnapshotAction::Record => {
                let index = core.applied();
                let Some(term) = core.term_at(index).filter(|_| index > 0) else {
                    return Some(Input::SnapshotFailed {
                        to: id,
                        retake: true,
                    });
                };
                let config = core.applied_membership();
                server.record = Some((index, term, config.clone()));
                server.checkpoint = (*action == SnapshotAction::Take).then(|| Checkpoint {
                    index,
                    term,
                    config,
                    generation: server.generation,
                    voters: server.voters.clone(),
                });
                self.record(
                    id,
                    TraceEvent::RaftSnapshot {
                        server: id.0,
                        range,
                        last_index: index,
                        last_term: term,
                        taken: true,
                    },
                );
                Some(Input::SnapshotTaken { index, term })
            }
            SnapshotAction::Install { to, index, .. } => match &server.checkpoint {
                Some(checkpoint) if checkpoint.index == index => {
                    let term = core.term();
                    server.streams.insert(to, (term, index));
                    let stream = Carried::Checkpoint(term, checkpoint.clone());
                    self.wire.push((id, to, stream));
                    None
                }
                _ => Some(Input::SnapshotFailed { to, retake: true }),
            },
        }
    }

    /// `leader` answers `asker`'s question from what it has applied.
    fn answer(&mut self, leader: ServerId, asker: ServerId, number: u64, lease: bool) {
        let server = &self.servers[&leader];
        let applied = server.core.as_ref().map_or(0, Raft::applied);
        let (generation, voters) = (server.generation, server.voters.clone());
        let answered = TraceEvent::RangeCollectionAnswered {
            server: leader.0,
            range: self.config.range,
            asker: asker.0,
            seq: number,
            index: applied,
            lease,
            applied,
            generation: Some(generation),
            voters: voters.iter().map(|voter| voter.0).collect(),
        };
        self.record(leader, answered);
        let answer = Carried::Answer(number, generation, voters);
        self.wire.push((leader, asker, answer));
    }

    /// `id` applies its next committed entry, if it holds one.
    fn apply(&mut self, id: ServerId) {
        let server = self.servers.get_mut(&id).expect("a server");
        let Some(core) = &server.core else { return };
        let index = core.applied() + 1;
        let Some(entry) = core.entry(index).filter(|_| index <= core.commit()) else {
            return;
        };
        let Entry { term, payload, .. } = entry.clone();
        let effect = match &payload {
            Payload::Command(_) => ApplyEffect::Applied,
            _ => ApplyEffect::None,
        };
        // The end of a change is the descriptor's next generation, as it is on a node.
        if let Payload::Config(config) = &payload
            && config.new_voters.is_none()
        {
            server.generation += 1;
            server.voters.clone_from(&config.voters);
        }
        let applied = TraceEvent::RaftApply {
            server: id.0,
            range: self.config.range,
            index,
            entry_term: term,
            hash: payload.hash(),
            key: None,
            effect,
        };
        self.record(id, applied);
        self.step(id, Input::Applied(index));
    }

    /// `id` applies everything that it has committed.
    fn catch_up(&mut self, id: ServerId) {
        loop {
            let applied = self.core(id).map(Raft::applied);
            self.apply(id);
            if self.core(id).map(Raft::applied) == applied {
                return;
            }
        }
    }

    fn deliver(&mut self, from: ServerId, to: ServerId, carried: Carried) {
        let now = self.clock(to);
        if matches!(
            carried,
            Carried::Checkpoint(..)
                | Carried::Core(Message::AppendEntries { .. } | Message::TimeoutNow { .. })
        ) {
            self.server(to).contact += 1;
        }
        match carried {
            Carried::Core(message) if self.core(to).is_some() => {
                self.step(to, Input::Message { from, message, now });
            }
            // A placeholder answers as a refused server does, and asks for a checkpoint.
            Carried::Core(Message::AppendEntries {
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
                self.wire.push((to, from, Carried::Core(answer)));
            }
            Carried::Core(_) => {}
            Carried::Checkpoint(term, checkpoint) => self.receive(from, to, term, checkpoint),
            Carried::Received(term, index, generation, made) => {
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
            Carried::Question(number) => self.question(from, to, number),
            Carried::Answer(number, generation, voters) => {
                self.collect(to, number, generation, &voters);
            }
        }
    }

    /// A whole checkpoint reaches `to`: it goes over the replica there, or makes one.
    fn receive(&mut self, from: ServerId, to: ServerId, term: Term, checkpoint: Checkpoint) {
        let (index, generation) = (checkpoint.index, checkpoint.generation);
        let made = if let Some(core) = self.core(to) {
            if term < core.term() || core.role() == Role::Leader {
                return;
            }
            if index > core.applied() {
                self.install_over(to, term, checkpoint);
            }
            Some(self.servers[&to].incarnation)
        } else {
            self.make(to, term, checkpoint)
        };
        let received = Carried::Received(term, index, generation, made);
        self.wire.push((to, from, received));
    }

    /// An install over the replica that `to` holds. Its term and vote stay, and what its log
    /// holds past the checkpoint.
    fn install_over(&mut self, to: ServerId, term: Term, checkpoint: Checkpoint) {
        let (index, last_term) = (checkpoint.index, checkpoint.term);
        let (seed, raft, range) = (self.draw.any(), self.config.clone(), self.config.range);
        let server = self.server(to);
        let core = server.core.as_ref().expect("a replica");
        let vote = core.vote().filter(|_| term == core.term());
        let mut tail: Vec<Entry> = Vec::new();
        if core.term_at(index) == Some(last_term) {
            let log = core.log().iter();
            tail.extend(log.filter(|entry| entry.index > index).cloned());
        }
        let cut = tail.is_empty() && core.last_index() > index;
        let lifted = term > core.term();
        let config = checkpoint.config;
        server.record = Some((index, last_term, config.clone()));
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
        server.generation = checkpoint.generation;
        server.voters = checkpoint.voters;
        server.checkpoint = None;
        let server = to.0;
        if lifted {
            let at_a_later_term = TraceEvent::RaftTerm {
                server,
                range,
                term,
                role: "follower",
                received: None,
            };
            self.record(to, at_a_later_term);
        }
        if cut {
            let from_index = index + 1;
            let truncated = TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            };
            self.record(to, truncated);
        }
        let installed = TraceEvent::RaftSnapshot {
            server,
            range,
            last_index: index,
            last_term,
            taken: false,
        };
        self.record(to, installed);
    }

    /// A checkpoint reaches a node with no replica. It asks its mark first. Then it makes the
    /// replica, which starts from the mark's term and vote where the rules keep them. The new
    /// replica's incarnation, or `None` where the mark refuses the checkpoint.
    fn make(&mut self, to: ServerId, term: Term, checkpoint: Checkpoint) -> Option<u64> {
        let (index, last_term, generation) =
            (checkpoint.index, checkpoint.term, checkpoint.generation);
        let (rules, raft, range) = (self.rules, self.config.clone(), self.config.range);
        let (left, kept_term, kept_vote) = self.servers[&to].mark.unwrap_or_default();
        if rules.generation && generation < left {
            self.counted.refused += 1;
            return None;
        }
        let (own_term, vote) = if rules.term && kept_term >= term {
            (kept_term, kept_vote.filter(|_| rules.vote))
        } else {
            (term, None)
        };
        self.numbers += 1;
        let (incarnation, seed) = (self.numbers, self.draw.any());
        let server = self.server(to);
        server.record = Some((index, last_term, checkpoint.config.clone()));
        server.core = Some(Raft::restore_compacted(
            to,
            Configuration::default(),
            raft,
            seed,
            own_term,
            vote,
            index,
            last_term,
            Some(checkpoint.config),
            vec![],
            false,
        ));
        server.generation = generation;
        server.voters.clone_from(&checkpoint.voters);
        server.incarnation = incarnation;
        server.checkpoint = None;
        self.counted.above += u64::from(own_term > term);
        self.counted.returned += u64::from(left > 0);
        self.counted.older += u64::from(generation < left);
        self.back = Some(to);
        let floor = (index, last_term);
        let (cause, voters) = (RangeCause::Snapshot, checkpoint.voters);
        self.created(to, cause, generation, &voters, floor, incarnation);
        let recovered = TraceEvent::RaftRecovered {
            server: to.0,
            range,
            term: own_term,
            applied: index,
            last_index: index,
            incarnation,
            state: RecoveredAs::Neither,
        };
        self.record(to, recovered);
        let at_its_term = TraceEvent::RaftTerm {
            server: to.0,
            range,
            term: own_term,
            role: "follower",
            received: None,
        };
        self.record(to, at_its_term);
        Some(incarnation)
    }

    /// A collector's question reaches `leader`, which refuses a node that its configuration in
    /// force or its change in flight names (D-166).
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
        self.numbers += 1;
        let (id, now, by_lease) = (self.numbers, self.clock(leader), self.rules.by_lease);
        self.server(leader).asked.insert(id, (asker, number));
        if self.step(leader, Input::Read { id, now, by_lease }) {
            self.server(leader).asked.remove(&id);
        }
    }

    /// `id` asks every other server whether it is out. Its question's number.
    fn asks(&mut self, id: ServerId) -> u64 {
        self.numbers += 1;
        let number = self.numbers;
        let server = self.server(id);
        server.question = Some((number, server.contact));
        number
    }

    /// An answer reaches the collector of `id`, which deletes its replica if that is proof. The
    /// mark is durable first. A process that ends in between leaves the mark and the replica.
    fn collect(&mut self, id: ServerId, number: u64, generation: u64, voters: &[ServerId]) {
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
        let (term, vote) = (core.term(), core.vote());
        // What the replica had promised is past everything an earlier mark says, unless the
        // rules let it start below that mark.
        let before = server.mark.map_or(0, |(left, ..)| left);
        server.mark = Some((generation.max(before), term, vote));
        if self.draw.below(4) == 0 {
            self.counted.between += 1;
            self.crash(id);
            return;
        }
        let range = self.config.range;
        let server = self.server(id);
        let removed = TraceEvent::RangeRemoved {
            range,
            generation: server.generation,
            incarnation: server.incarnation,
            cause: RangeRemovedCause::Collected,
            kept: Some(RemovalKept {
                seq: number,
                excluded_at: generation,
                term,
                vote: vote.map(|vote| vote.0),
            }),
        };
        server.core = None;
        server.record = None;
        server.checkpoint = None;
        server.question = None;
        server.asked.clear();
        server.streams.clear();
        self.record(id, removed);
        self.counted.collected += 1;
    }

    /// The process ends and starts again. What the disk holds comes back, and nothing else.
    fn crash(&mut self, id: ServerId) {
        self.counted.crashed += 1;
        let (seed, raft, range) = (self.draw.any(), self.config.clone(), self.config.range);
        let first = Configuration::of(&self.first);
        let server = self.server(id);
        server.question = None;
        server.asked.clear();
        server.streams.clear();
        let mut applied = None;
        if let Some(core) = &server.core {
            let (index, term, config) = match &server.record {
                Some((index, term, config)) => (*index, *term, Some(config.clone())),
                None => (0, 0, None),
            };
            let log = core.log().iter();
            let tail: Vec<Entry> = log.filter(|entry| entry.index > index).cloned().collect();
            applied = Some(core.applied());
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
        }
        let departed = server.mark.iter().map(|mark| (range, mark.0)).collect();
        let crashed = TraceEvent::NodeCrashed {
            node: NodeId::new(u32::try_from(id.0).expect("few servers")),
        };
        self.record(id, crashed);
        if let Some(applied) = applied {
            self.restated(id, applied);
        }
        let started = TraceEvent::RangesRestated {
            ranges: applied.iter().map(|_| range).collect(),
            run: 0,
            departed,
        };
        self.record(id, started);
        if let Some(applied) = applied {
            self.step(id, Input::Applied(applied));
        }
    }

    /// What a node's start says of a replica, in the node's order.
    fn restated(&mut self, id: ServerId, applied: Index) {
        let range = self.config.range;
        let held = &self.servers[&id];
        let core = held.core.as_ref().expect("a replica");
        let server = id.0;
        let mut says = vec![TraceEvent::RaftTruncate {
            server,
            range,
            from_index: core.last_index() + 1,
        }];
        if let Some((last_index, last_term, _)) = &held.record {
            says.push(TraceEvent::RaftSnapshot {
                server,
                range,
                last_index: *last_index,
                last_term: *last_term,
                taken: held.checkpoint.is_some(),
            });
        }
        says.extend(core.log().iter().map(|entry| TraceEvent::RaftAppend {
            server,
            range,
            index: entry.index,
            entry_term: entry.term,
            hash: entry.payload.hash(),
        }));
        let membership = core.membership();
        let ids = |of: &[ServerId]| of.iter().map(|voter| voter.0).collect::<Vec<u64>>();
        says.push(TraceEvent::RaftConfig {
            server,
            range,
            index: core.membership_index(),
            old: ids(&membership.voters),
            new: membership
                .new_voters
                .as_deref()
                .map(ids)
                .unwrap_or_default(),
            joint: membership.new_voters.is_some(),
            learners: ids(&membership.learners),
        });
        says.push(TraceEvent::RaftRecovered {
            server,
            range,
            term: core.term(),
            applied,
            last_index: core.last_index(),
            incarnation: held.incarnation,
            state: RecoveredAs::Neither,
        });
        says.push(TraceEvent::RaftTerm {
            server,
            range,
            term: core.term(),
            role: "follower",
            received: None,
        });
        for event in says {
            self.record(id, event);
        }
    }

    /// Every stream that is under way is given up.
    fn give_up_streams(&mut self, id: ServerId) {
        for to in std::mem::take(&mut self.server(id).streams).into_keys() {
            self.step(id, Input::SnapshotFailed { to, retake: false });
        }
    }

    /// Everybody is up, nothing sent from here on is lost, and what was sent before is. The
    /// group has to elect a leader, commit, and take back every server that ever left it.
    ///
    /// # Errors
    ///
    /// The state of every server, where the group does not come back.
    fn heal(&mut self) -> Result<(), String> {
        let everyone = self.everyone();
        self.wire.clear();
        for id in &everyone {
            self.side.insert(*id, 0);
            self.awake.insert(*id);
        }
        let left = everyone.iter().copied();
        let left: Vec<ServerId> = left.filter(|id| self.servers[id].mark.is_some()).collect();
        let commits = everyone.iter().filter_map(|id| self.core(*id));
        let floor = commits.map(Raft::commit).max();
        let mut proposed = false;
        for round in 0..HEALING {
            for id in &everyone {
                // Whatever is not answered when the wire is empty never will be.
                self.give_up_streams(*id);
                self.step(*id, Input::Tick);
            }
            for _ in 0..4_000 {
                if self.wire.is_empty() {
                    break;
                }
                self.now += 1;
                let (from, to, carried) = self.wire.remove(0);
                self.deliver(from, to, carried);
            }
            self.back = None;
            for id in &everyone {
                self.catch_up(*id);
            }
            let leaders = everyone.iter().copied().filter(|id| self.leads(*id));
            let Some(leader) = leaders.max_by_key(|id| self.core(*id).map(Raft::term)) else {
                continue;
            };
            let core = self.core(leader).expect("a leader");
            let names = core.membership().voters.clone();
            let settled = !core.changing()
                && core.membership().new_voters.is_none()
                && core.applied() == core.commit();
            let commit = core.commit();
            let well = |id: &ServerId| {
                names.contains(id) && self.core(*id).is_some_and(|core| core.commit() >= commit)
            };
            if settled && left.iter().all(well) && Some(commit) > floor && proposed {
                self.counted.healed += 1;
                return Ok(());
            }
            if round % 40 == 39 {
                proposed |= !self.step(leader, Input::Propose(Bytes::from_static(b"well")));
                if settled && let Some(back) = left.iter().find(|id| !names.contains(id)) {
                    let mut next = names.clone();
                    next.push(*back);
                    next.sort_unstable();
                    self.step(leader, Input::Change(next));
                }
            }
        }
        let state = everyone.iter().map(|id| {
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
                None => format!("{}: nothing, mark {:?}", id.0, server.mark),
            }
        });
        Err(state.collect::<Vec<_>>().join("; "))
    }

    /// #349: nobody that may campaign can win, and a server could that its own latest
    /// configuration leaves out.
    fn left_out(&self) -> bool {
        let last = |core: &Raft| (core.last_term(), core.last_index());
        let could = |id: ServerId, core: &Raft| {
            let grant = |voter: &ServerId| {
                *voter == id || self.core(*voter).is_some_and(|it| last(it) <= last(core))
            };
            let votes: Vec<ServerId> = self.everyone().into_iter().filter(grant).collect();
            core.membership().has_majority(&votes)
        };
        let cores = self.servers.iter().filter_map(|(id, server)| {
            let core = server.core.as_ref()?;
            could(*id, core).then(|| core.membership().is_voter(*id))
        });
        let winners: Vec<bool> = cores.collect();
        !winners.is_empty() && !winners.contains(&true)
    }

    /// The first of Raft's checks that the trace breaks.
    fn broken(&self) -> Option<String> {
        invariants::all(crate::traced(&self.trace)).err()
    }

    /// What the schedule came to.
    fn ended(self, stuck: Option<String>) -> Ended {
        let folded = ananke_shard::invariants::folded(&self.trace);
        Ended {
            counted: self.counted,
            broken: self.broken(),
            returned_wrongly: folded.verdict_of(Fold::ReturnAfterRemoval).err(),
            stuck,
            thirteen: Thirteen::default(),
            held: self.held(),
        }
    }

    /// Check 13 on this schedule, beside the replicas themselves.
    fn held(&self) -> Held {
        #[derive(Clone, Copy, Default)]
        struct State {
            term: Term,
            last: Index,
            there: bool,
        }
        let mut checker = invariants::Checker::for_membership(
            usize::try_from(SERVERS).expect("few servers"),
            self.config.election_ticks.0,
        );
        let mut out = Held::default();
        let mut states: BTreeMap<u64, Vec<(usize, State)>> = BTreeMap::new();
        let mut leads: BTreeMap<u64, Term> = BTreeMap::new();
        let mut rounds: BTreeMap<(u64, Term, u64), Index> = BTreeMap::new();
        for (at, (record, traced)) in self
            .trace
            .iter()
            .zip(crate::traced(&self.trace))
            .enumerate()
        {
            checker.extend([traced]);
            let Some(node) = record.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            let known = states.entry(node).or_default();
            let mut now = known.last().map(|(_, state)| *state).unwrap_or_default();
            match &record.event {
                TraceEvent::RaftTerm { term, role, .. } => {
                    now.term = *term;
                    if *role == "leader" {
                        leads.insert(node, *term);
                    } else {
                        leads.remove(&node);
                    }
                }
                TraceEvent::RaftLeader { term, .. } => {
                    leads.insert(node, *term);
                }
                TraceEvent::RaftRecovered { term, .. } => {
                    now.term = *term;
                    now.there = true;
                }
                TraceEvent::RaftAppend { index, .. } => now.last = *index,
                TraceEvent::RaftTruncate { from_index, .. } => now.last = from_index - 1,
                TraceEvent::RaftSnapshot {
                    last_index,
                    taken: false,
                    ..
                } => now.last = now.last.max(*last_index),
                TraceEvent::RangeCreated { floor_index, .. } => {
                    now = State {
                        term: 0,
                        last: *floor_index,
                        there: true,
                    };
                }
                TraceEvent::RangeRemoved { .. } => {
                    now = State::default();
                    leads.remove(&node);
                }
                TraceEvent::NodeCrashed { .. } => {
                    leads.remove(&node);
                }
                TraceEvent::RaftLearnerRound {
                    learner,
                    to_index,
                    caught_up: true,
                    ..
                } => {
                    if let Some(term) = leads.get(&node) {
                        rounds.insert((node, *term, *learner), *to_index);
                    }
                }
                TraceEvent::RaftConfig {
                    old,
                    new,
                    joint: true,
                    ..
                } => {
                    let Some(&term) = leads.get(&node) else {
                        continue;
                    };
                    let since = self
                        .taken_on
                        .iter()
                        .rfind(|(from, leader)| leader.0 == node && *from <= at)
                        .map_or(0, |(from, _)| *from);
                    let mut untrue_here = false;
                    for learner in new.iter().filter(|voter| !old.contains(voter)) {
                        out.joined += 1;
                        let target = rounds.get(&(node, term, *learner)).copied();
                        let of: &[(usize, State)] = states.get(learner).map_or(&[], Vec::as_slice);
                        let holds = |state: &State| {
                            state.there
                                && state.term == term
                                && target.is_some_and(|target| state.last >= target)
                        };
                        let true_answer = of.iter().enumerate().any(|(k, (_, state))| {
                            let until = of.get(k + 1).map_or(usize::MAX, |(next, _)| *next);
                            until > since && holds(state)
                        });
                        if true_answer {
                            continue;
                        }
                        untrue_here = true;
                        out.untrue += 1;
                        out.first.get_or_insert(at);
                        if of.last().is_some_and(|(_, state)| state.there) {
                            out.short += 1;
                            if out.first_short.is_none() {
                                out.first_short = Some(at);
                                if out.failed.is_none() {
                                    out.history =
                                        self.between_records(since, at, &[node, *learner]);
                                }
                            }
                        } else {
                            out.without += 1;
                        }
                    }
                    if out.failed.is_none() && checker.incoming_voters().is_err() {
                        out.failed = Some((at, untrue_here));
                        if !untrue_here {
                            let all: Vec<u64> = (1..=SERVERS).collect();
                            out.history = self.between_records(since, at, &all);
                        }
                    }
                    continue;
                }
                _ => {}
            }
            let known = states.entry(node).or_default();
            let last = known.last().map(|(_, state)| *state).unwrap_or_default();
            if (last.term, last.last, last.there) != (now.term, now.last, now.there) {
                known.push((at, now));
            }
        }
        out
    }

    /// Check 13 on this schedule, beside a reading of the schedule that shares nothing with it.
    fn thirteen(&self) -> Thirteen {
        let mut checker = invariants::Checker::for_membership(
            usize::try_from(SERVERS).expect("few servers"),
            self.config.election_ticks.0,
        );
        let mut out = Thirteen::default();
        let mut all: BTreeMap<u64, Followed> = BTreeMap::new();
        let mut rounds: BTreeMap<(u64, Term, u64), Index> = BTreeMap::new();
        for (at, (record, traced)) in self
            .trace
            .iter()
            .zip(crate::traced(&self.trace))
            .enumerate()
        {
            checker.extend([traced]);
            let Some(node) = record.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            let one = all.entry(node).or_default();
            match &record.event {
                TraceEvent::RaftTerm { term, role, .. } => {
                    one.term = *term;
                    one.leads = (*role == "leader").then_some(*term);
                }
                TraceEvent::RaftLeader { term, .. } => one.leads = Some(*term),
                TraceEvent::RaftRecovered { term, .. } => one.term = *term,
                TraceEvent::RaftAppend { index, .. } => one.last = *index,
                TraceEvent::RaftTruncate { from_index, .. } => one.last = from_index - 1,
                TraceEvent::RaftSnapshot {
                    last_index,
                    taken: false,
                    ..
                } => one.last = one.last.max(*last_index),
                TraceEvent::RangeCreated { floor_index, .. } => {
                    one.last = *floor_index;
                    one.term = 0;
                    one.created.push(at);
                }
                TraceEvent::RangeRemoved { .. } => {
                    one.last = 0;
                    one.leads = None;
                    one.deleted.push(at);
                }
                TraceEvent::NodeCrashed { .. } => one.leads = None,
                TraceEvent::RaftLearnerRound {
                    learner,
                    to_index,
                    caught_up: true,
                    ..
                } => {
                    if let Some(term) = one.leads {
                        rounds.insert((node, term, *learner), *to_index);
                    }
                }
                TraceEvent::RaftConfig {
                    old,
                    new,
                    joint: true,
                    ..
                } => {
                    let Some(term) = one.leads else { continue };
                    for learner in new.iter().filter(|voter| !old.contains(voter)) {
                        let target = rounds.get(&(node, term, *learner)).copied();
                        out.joined += 1;
                        let Some(it) = all.get(learner) else {
                            out.never += 1;
                            continue;
                        };
                        out.gone_on += usize::from(it.term > term);
                        let reached = target.and_then(|target| {
                            let there = it.held.get(&term)?;
                            there.range(target..).map(|(_, at)| *at).min()
                        });
                        let deleted = reached.and_then(|reached| {
                            it.deleted
                                .iter()
                                .copied()
                                .find(|deleted| *deleted > reached)
                        });
                        let again =
                            deleted.is_some_and(|gone| it.created.iter().any(|made| *made > gone));
                        out.never += usize::from(reached.is_none());
                        out.let_go += usize::from(
                            reached.is_none()
                                && out.why.is_none()
                                && checker.incoming_voters().is_ok(),
                        );
                        out.deleted += usize::from(deleted.is_some());
                        out.again += usize::from(again);
                        if out.why.is_none()
                            && let Err(why) = checker.incoming_voters()
                            && why.contains(&format!(" added {learner} to "))
                        {
                            out.held = reached.is_some();
                            out.gone = deleted.is_some();
                            let from = reached.unwrap_or(0);
                            out.history = self.between_records(from, at, &[node, *learner]);
                            out.history.insert(0, format!("{why}: {term} {target:?}"));
                            out.why = Some(why);
                        }
                    }
                    continue;
                }
                _ => {}
            }
            let one = all.entry(node).or_default();
            let (term, last) = (one.term, one.last);
            one.held.entry(term).or_default().entry(last).or_insert(at);
        }
        if out.why.is_none() {
            out.why = checker.incoming_voters().err();
        }
        out
    }

    /// The records from `from` to `to` that say something of `servers`' terms and replicas.
    fn between_records(&self, from: usize, to: usize, servers: &[u64]) -> Vec<String> {
        let says = |record: &TraceRecord| {
            let node = record.node.map_or(0, |node| u64::from(node.get()));
            match &record.event {
                TraceEvent::RaftLeader { .. } => true,
                TraceEvent::RaftTerm { .. }
                | TraceEvent::RaftRecovered { .. }
                | TraceEvent::RangeCreated { .. }
                | TraceEvent::RangeRemoved { .. }
                | TraceEvent::RaftTruncate { .. }
                | TraceEvent::RaftLearnerRound { .. }
                | TraceEvent::RaftConfig { .. }
                | TraceEvent::RaftProgressReset { .. }
                | TraceEvent::RaftMatchStarted { .. }
                | TraceEvent::RaftChangeAccepted { .. }
                | TraceEvent::RangesRestated { .. } => servers.contains(&node),
                _ => false,
            }
        };
        self.trace[from..=to]
            .iter()
            .zip(from..)
            .filter(|(record, at)| says(record) || *at == from)
            .map(|(record, at)| {
                let node = record.node.map_or(0, |node| node.get());
                let event = format!("{:?}", record.event);
                format!("#{at} server {node}: {}", &event[..event.len().min(230)])
            })
            .collect()
    }

    // --- The random schedule ---

    /// `leader` is asked to add or remove one or two servers.
    fn change(&mut self, leader: ServerId) {
        let voters = self.core(leader).map(|core| &core.membership().voters);
        let mut next: BTreeSet<ServerId> = voters.into_iter().flatten().copied().collect();
        let everyone = self.everyone();
        for _ in 0..=self.draw.below(2) {
            let one = self.draw.one_of(&everyone).expect("there are servers");
            if !next.remove(&one) {
                next.insert(one);
            }
        }
        if next.len() >= 2 && !self.step(leader, Input::Change(next.into_iter().collect())) {
            // A change takes back the collectors' reads that it finds waiting.
            self.server(leader).asked.clear();
        }
    }

    /// Delivers the message at `at`, and now and then leaves a copy to arrive again.
    fn take(&mut self, at: usize) {
        let again = self.draw.below(8) == 0;
        let (from, to, carried) = if again {
            self.wire[at].clone()
        } else {
            self.wire.remove(at)
        };
        self.deliver(from, to, carried);
    }

    /// Delivers what a few servers have just sent each other, oldest first, and applies.
    fn settle(&mut self, among: &[ServerId]) {
        for _ in 0..80 {
            let from = self.wire.len().saturating_sub(40);
            let theirs =
                |(a, b, _): &(ServerId, ServerId, Carried)| among.contains(a) && among.contains(b);
            let Some(at) = self.wire[from..].iter().position(theirs) else {
                break;
            };
            self.now += 1;
            self.take(from + at);
            if self.back.is_some() {
                return;
            }
        }
        for id in among {
            for _ in 0..self.draw.below(12) {
                self.apply(*id);
            }
        }
    }

    /// Some of the awake servers on one side of the partition.
    fn some(&mut self) -> Vec<ServerId> {
        let awake: Vec<ServerId> = self.awake.iter().copied().collect();
        let Some(one) = self.draw.one_of(&awake) else {
            return vec![];
        };
        let side = self.side[&one];
        let few = self.draw.below(3) == 0;
        let mut some = Vec::new();
        for id in awake {
            if self.side[&id] == side && (id == one || !few || self.draw.below(2) == 0) {
                some.push(id);
            }
        }
        some
    }

    /// The moment that matters: a server that has just come back is cut off with a few others,
    /// and one of them stands. Half the time they are whoever the draw says, and half the time
    /// those that hold the configuration it came back with.
    fn cut_with(&mut self, back: ServerId) {
        let mut with = vec![back];
        let alike = self.draw.below(2) == 0;
        let came_with = self.core(back).map(|core| core.membership().clone());
        for id in self.everyone() {
            let holds = self.core(id).map(|core| core.membership().clone()) == came_with;
            let drawn = self.draw.below(2) == 0;
            if id != back && if alike { holds } else { drawn } {
                with.push(id);
            }
        }
        for id in self.everyone() {
            self.side.insert(id, u64::from(!with.contains(&id)));
            self.awake.insert(id);
        }
        for _ in 0..4 {
            let stands = self.draw.one_of(&with).expect("one came back");
            for _ in 0..25 {
                self.step(stands, Input::Tick);
            }
            if self.draw.below(2) == 0 {
                self.late_votes(stands);
            }
            self.settle(&with);
        }
    }

    /// Every vote and pre-vote on the wire for `to`, however old, reaches it.
    fn late_votes(&mut self, to: ServerId) {
        let votes = self.wire.iter().filter(|(_, at, carried)| {
            *at == to
                && matches!(
                    carried,
                    Carried::Core(
                        Message::PreVoteResponse { .. } | Message::RequestVoteResponse { .. }
                    )
                )
        });
        let votes: Vec<_> = votes.map(|(from, _, vote)| (*from, vote.clone())).collect();
        for (from, vote) in votes {
            self.deliver(from, to, vote);
        }
    }

    /// One draw of the walk, or the sleep or the waking of a leader.
    fn walk(&mut self) {
        if self.sleepy && self.sleeps_or_wakes() {
            return;
        }
        self.draw_one();
        if let Some((_, _, leader, _)) = &self.asleep {
            let leader = *leader;
            if self.leads(leader) {
                self.awake.remove(&leader);
            } else {
                self.asleep = None;
            }
        }
    }

    /// A leader with a learner's true answer on the wire goes to sleep with it, or wakes and
    /// hears it before anything else.
    fn sleeps_or_wakes(&mut self) -> bool {
        if let Some((left, from, leader, carried)) = self.asleep.take() {
            if left > 0 {
                self.asleep = Some((left - 1, from, leader, carried));
                return false;
            }
            self.awake.insert(leader);
            self.now += 1;
            self.deliver(from, leader, carried);
            return true;
        }
        if self.draw.below(3) != 0 {
            return false;
        }
        let found = self.wire.iter().rposition(|(from, to, carried)| {
            let Carried::Core(Message::AppendEntriesResponse {
                term,
                success: true,
                match_index,
                incarnation,
                ..
            }) = carried
            else {
                return false;
            };
            self.awake.contains(to)
                && self.servers[from].incarnation == *incarnation
                && self.core(*from).is_some()
                && self.core(*to).is_some_and(|core| {
                    core.role() == Role::Leader
                        && core.term() == *term
                        && *match_index + 2 >= core.last_index()
                        && core
                            .change_in_flight()
                            .is_some_and(|change| change.learners.contains(from))
                })
        });
        let Some(at) = found else { return false };
        let (from, leader, carried) = self.wire.remove(at);
        let long = [40, 150, 400][self.draw.below(3) as usize];
        self.awake.remove(&leader);
        self.asleep = Some((long, from, leader, carried));
        true
    }

    /// One draw of the walk.
    fn draw_one(&mut self) {
        self.now += 1;
        if let Some(back) = self.back.take()
            && self.draw.below(3) == 0
        {
            return self.cut_with(back);
        }
        let everyone = self.everyone();
        if self.draw.below(50) == 0 {
            let id = self.draw.one_of(&everyone).expect("there are servers");
            return self.crash(id);
        }
        let awake: Vec<ServerId> = self.awake.iter().copied().collect();
        let leaders: Vec<ServerId> = awake.iter().copied().filter(|id| self.leads(*id)).collect();
        if self.draw.below(40) == 0
            && let Some(leader) = self.draw.one_of(&leaders)
        {
            let core = self.core(leader).expect("it leads");
            let voters = core.membership().voters.clone();
            let to = self.draw.one_of(&voters).expect("there are voters");
            self.step(leader, Input::Transfer(to));
            return;
        }
        match self.draw.below(100) {
            0..30 => {
                let some = self.some();
                self.settle(&some);
            }
            // Any message that was ever sent, however old.
            30..45 if !self.wire.is_empty() => {
                let at = self.draw.below(self.wire.len() as u64) as usize;
                if self.awake.contains(&self.wire[at].1) {
                    self.take(at);
                }
            }
            45..68 => {
                if let Some(id) = self.draw.one_of(&awake) {
                    for _ in 0..[1, 1, 2, 3, 12, 25][self.draw.below(6) as usize] {
                        self.step(id, Input::Tick);
                    }
                    if self.draw.below(10) == 0 {
                        self.give_up_streams(id);
                    }
                }
            }
            68..74 => {
                if let Some(id) = self.draw.one_of(&awake) {
                    self.apply(id);
                }
            }
            74..80 => {
                if let Some(id) = self.draw.one_of(&leaders) {
                    let command = Bytes::from(self.now.to_be_bytes().to_vec());
                    self.step(id, Input::Propose(command));
                }
            }
            80..88 => {
                if let Some(id) = self.draw.one_of(&leaders) {
                    self.change(id);
                }
            }
            88..96 => self.someone_asks(&leaders),
            // Another partition, and other servers that stand still.
            96..99 => {
                let sides = 1 + self.draw.below(3);
                for id in everyone {
                    let side = self.draw.below(sides);
                    self.side.insert(id, side);
                    if self.draw.below(5) == 0 {
                        self.awake.remove(&id);
                    } else {
                        self.awake.insert(id);
                    }
                }
            }
            99 => {
                for id in everyone {
                    self.side.insert(id, 0);
                    self.awake.insert(id);
                }
            }
            _ => {}
        }
        while self.wire.len() > 1_500 {
            // Something has to be lost: any one of them.
            let at = self.draw.below(self.wire.len() as u64) as usize;
            self.wire.remove(at);
        }
    }

    /// A server that one of `leaders` leaves out asks everybody else.
    fn someone_asks(&mut self, leaders: &[ServerId]) {
        let left_out = |id: &ServerId| {
            let by = |leader: &ServerId| {
                let core = self.core(*leader).expect("it leads");
                !core.membership().is_voter(*id)
            };
            self.core(*id).is_some() && !self.leads(*id) && leaders.iter().any(by)
        };
        let everyone = self.everyone();
        let out: Vec<ServerId> = everyone.iter().copied().filter(left_out).collect();
        let Some(id) = self.draw.one_of(&out) else {
            return;
        };
        let number = self.asks(id);
        for to in everyone {
            if to != id {
                self.wire.push((id, to, Carried::Question(number)));
            }
        }
        let some = self.some();
        self.settle(&some);
    }

    // --- The directed schedules ---

    /// Delivers every message that `may` lets through, oldest first, until none is left or a
    /// replica was just made again. Whoever gets one applies what it has committed.
    fn run(&mut self, may: impl Fn(ServerId, ServerId, &Carried) -> bool) {
        for _ in 0..10_000 {
            let found = self
                .wire
                .iter()
                .position(|(from, to, it)| may(*from, *to, it));
            let Some(at) = found else { return };
            self.now += 1;
            let (from, to, carried) = self.wire.remove(at);
            self.deliver(from, to, carried);
            self.catch_up(to);
            if self.back.is_some() {
                return;
            }
        }
    }

    fn tick(&mut self, id: ServerId) {
        self.now += self.config.tick_nanos;
        self.step(id, Input::Tick);
    }

    /// `id` stands before anybody else of `among` does. Whether it leads.
    fn elect(&mut self, id: ServerId, among: &[ServerId]) -> bool {
        for other in among.iter().filter(|other| **other != id) {
            for _ in 0..self.config.election_ticks.0 {
                self.tick(*other);
            }
        }
        for _ in 0..self.config.election_ticks.1 * 2 {
            let before = self.wire.len();
            self.tick(id);
            let stands = |(from, _, carried): &(ServerId, ServerId, Carried)| {
                *from == id && matches!(carried, Carried::Core(Message::PreVote { .. }))
            };
            if self.wire[before..].iter().any(stands) {
                break;
            }
        }
        self.run(between(among));
        self.leads(id)
    }

    /// The configuration in force at `id`.
    fn config_of(&self, id: ServerId) -> Option<&Configuration> {
        self.core(id).map(Raft::membership)
    }

    /// `id` asks `leader`, at most ten times, and deletes its replica where it is told to. The
    /// round that a question starts goes back and forth between the servers of `among`. Whether
    /// `id` deleted it.
    fn told_out_by(&mut self, id: ServerId, leader: ServerId, among: &[ServerId]) -> bool {
        for _ in 0..10 {
            let number = self.asks(id);
            self.deliver(id, leader, Carried::Question(number));
            self.run(between(among));
            if self.core(id).is_none() {
                return true;
            }
        }
        false
    }

    /// The servers of `stands` stand in turn, among those of `among`. Whether one of these led
    /// in a term past the one of the committed entry `end` and did not hold it.
    fn lead_without(
        &mut self,
        stands: &[ServerId],
        among: &[ServerId],
        end: (Index, Term),
    ) -> bool {
        let without = |core: &Raft| {
            core.role() == Role::Leader
                && core.term() > end.1
                && core.snapshot().0 <= end.0
                && core.term_at(end.0) != Some(end.1)
        };
        for round in 0..6 {
            self.elect(stands[round % stands.len()], among);
            self.run(between(among));
            if among.iter().filter_map(|id| self.core(*id)).any(without) {
                return true;
            }
        }
        false
    }
}

/// Lets through what the servers of `among` send each other.
fn between(among: &[ServerId]) -> impl Fn(ServerId, ServerId, &Carried) -> bool {
    move |from, to, _| among.contains(&from) && among.contains(&to)
}

/// Whether `entry` puts a joint configuration in force.
fn is_joint(entry: &Entry) -> bool {
    matches!(&entry.payload, Payload::Config(config) if config.new_voters.is_some())
}

/// One random schedule under `rules`. One in five is healed at its end.
#[must_use]
pub fn walk(seed: u64, rules: Rules) -> Ended {
    walked(seed, rules, false)
}

/// The same, where leaders sleep on a learner's true answer.
#[must_use]
pub fn walk_asleep(seed: u64, rules: Rules) -> Ended {
    walked(seed, rules, true)
}

fn walked(seed: u64, rules: Rules, sleepy: bool) -> Ended {
    let mut draw = Draw::new(seed);
    let first = 3 + draw.below(3);
    // Some leaders take a checkpoint at every turn, and some keep an old one for long.
    let upto = [8, 80][draw.below(2) as usize];
    let threshold = 2 + draw.below(upto);
    let mut group = Group::new(draw, rules, SERVERS, first, threshold);
    group.sleepy = sleepy;
    for _ in 0..STEPS {
        group.walk();
    }
    let mut stuck = None;
    if seed.is_multiple_of(5) && group.broken().is_none() {
        match group.heal() {
            Err(_) if group.left_out() => group.counted.left_out += 1,
            healed => stuck = healed.err(),
        }
    }
    group.ended(stuck)
}

/// How a server comes back to a state from before its removal, in [`claimed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// The operator adds it back, and its leader feeds it the checkpoint that it had before
    /// the move.
    AddedBack,
    /// The same, and the move itself made the leader take that checkpoint, just below the joint
    /// entry. That is what the default threshold does.
    TakenInTheMove,
    /// Nobody adds it back. A checkpoint that it was fed before the move was sent twice, and
    /// the second copy arrives after its removal.
    Late,
}

/// How [`claimed`] goes on once server 3 is back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// Servers 2 and 3 are cut off from the others.
    Cut,
    /// Server 1 stops, and everybody else is up.
    Crash,
    /// A control: the leader's log reaches server 3 first, and then the cut falls.
    Fed,
    /// A control: server 3 never asked, and keeps its replica. The cut falls after the move.
    Kept,
}

/// What a directed schedule came to.
#[derive(Clone, Debug)]
pub struct Claimed {
    /// Whether server 3 deleted its replica.
    pub deleted: bool,
    /// Whether a server led in a later term without a committed entry.
    pub led_without: bool,
    /// The checks' verdicts, and how the group was healed where nobody led without the entry.
    pub ended: Ended,
}

/// The claim of #346: the module's documentation has its steps.
///
/// # Errors
///
/// What the draw did not reach.
pub fn claimed(
    seed: u64,
    rules: Rules,
    claim: Claim,
    ending: Ending,
) -> Result<Claimed, &'static str> {
    let [one, two, three, four] = [1, 2, 3, 4].map(ServerId);
    // The default threshold asks for no checkpoint of so short a log. The move takes the first.
    let (threshold, before) = match claim {
        Claim::TakenInTheMove => (RaftConfig::default().snapshot_threshold, 3),
        Claim::AddedBack | Claim::Late => (8, 8),
    };
    let mut group = Group::new(Draw::new(seed), rules, 4, 3, threshold);
    if !group.elect(one, &[one, two, three]) {
        return Err("1 does not lead");
    }
    // Server 1 takes its checkpoint. For a late one, server 3 misses this and is fed by it.
    let mut among = vec![one, two];
    among.extend((claim != Claim::Late).then_some(three));
    group.wire.clear();
    for _ in 0..before + seed % 4 {
        group.step(one, Input::Propose(Bytes::from_static(b"before")));
        group.run(between(&among));
    }
    // A new leader waits for a while before it takes one (D-030).
    for _ in 0..40 {
        if claim == Claim::TakenInTheMove || group.servers[&one].checkpoint.is_some() {
            break;
        }
        group.tick(one);
        group.run(between(&among));
    }
    let mut late = None;
    if claim == Claim::Late {
        group.wire.clear();
        let stream = |carried: &Carried| matches!(carried, Carried::Checkpoint(..));
        for _ in 0..60 {
            group.tick(one);
            group.run(|from, to, it| between(&[one, three])(from, to, it) && !stream(it));
            let sent = group.wire.iter().find(|(_, _, it)| stream(it));
            late = sent.map(|(_, _, it)| it.clone());
            if late.is_some() {
                break;
            }
        }
        if late.is_none() {
            return Err("1 does not stream its checkpoint to 3");
        }
        group.run(between(&[one, three]));
    }
    // Server 2 is cut off, and the range moves from 3 to 4.
    let up = [one, three, four];
    group.wire.clear();
    if group.step(one, Input::Change(vec![one, two, four])) {
        return Err("1 refuses the move");
    }
    for _ in 0..150 {
        group.tick(one);
        group.run(between(&up));
        group.back = None;
    }
    let moved = Configuration::of(&[one, two, four]);
    if group.config_of(one) != Some(&moved) || group.servers[&one].generation != 2 {
        return Err("the move is not over");
    }
    // The committed entry that servers 2 and 3 are to be without.
    let log = group.core(one).expect("1 holds a replica").log();
    let joint = log
        .iter()
        .rfind(|entry| is_joint(entry))
        .map(|entry| (entry.index, entry.term));
    let end = joint.ok_or("1 has compacted the joint entry")?;
    let kept = group.servers[&one].checkpoint.as_ref();
    let taken_at = kept
        .filter(|kept| kept.generation == 1)
        .map(|kept| kept.index);
    let wanted = match claim {
        Claim::TakenInTheMove => taken_at == Some(end.0 - 1),
        _ => taken_at.is_some_and(|index| index < end.0 - 1),
    };
    if !wanted {
        return Err("1 holds another checkpoint than the claim's");
    }
    group.wire.clear();
    let deleted = ending != Ending::Kept && group.told_out_by(three, one, &up);
    if ending != Ending::Kept && !deleted {
        return Err("3 is not told that it is out");
    }
    group.wire.clear();
    if let Some(late) = late.filter(|_| deleted) {
        // Refused, it is not fed again: nobody added it back.
        group.deliver(one, three, late);
    } else if deleted {
        if group.step(one, Input::Change(vec![one, two, three])) {
            return Err("1 refuses to take 3 back");
        }
        for _ in 0..60 {
            // Server 3 asks for a checkpoint before anything of this change commits, which
            // would make the leader take another one.
            group.run(between(&[one, three]));
            group.run(between(&up));
            if group.back.is_some() {
                break;
            }
            group.tick(one);
        }
        if group.back.is_none() {
            return Err("3 does not come back");
        }
    }
    group.back = None;
    if ending == Ending::Fed {
        for _ in 0..60 {
            group.tick(one);
            group.run(between(&[one, three]));
        }
        if group
            .core(three)
            .is_none_or(|core| core.last_index() < end.0)
        {
            return Err("the leader's log does not reach 3");
        }
    }
    group.wire.clear();
    let mut rest = vec![three, two];
    rest.extend((ending == Ending::Crash).then_some(four));
    let led_without = group.lead_without(&[three, two], &rest, end);
    let stuck = if led_without {
        None
    } else {
        group.heal().err()
    };
    Ok(Claimed {
        deleted,
        led_without,
        ended: group.ended(stuck),
    })
}

/// A leader that stood still, and what it tells server 3 when it wakes: the module's
/// documentation has the steps. D-211's mark alone does not help here. The answer is of the
/// generation that server 2's own checkpoint has.
///
/// # Errors
///
/// What the draw did not reach.
pub fn suspended(seed: u64, rules: Rules) -> Result<Claimed, &'static str> {
    let [one, two, three, four] = [1, 2, 3, 4].map(ServerId);
    let mut group = Group::new(Draw::new(seed), rules, 4, 3, 2);
    // Server 1 leads and moves the range from 3 to 4. Server 3 hears nothing of it.
    if !group.elect(one, &[one, two, three]) {
        return Err("1 does not lead");
    }
    group.wire.clear();
    if group.step(one, Input::Change(vec![one, two, four])) {
        return Err("1 refuses the move");
    }
    for _ in 0..150 {
        group.tick(one);
        group.run(between(&[one, two, four]));
        group.back = None;
    }
    let moved = Configuration::of(&[one, two, four]);
    for id in [one, two, four] {
        if group.config_of(id) != Some(&moved) || group.servers[&id].generation != 2 {
            return Err("the move is not over");
        }
    }
    // Its machine is suspended here. Server 2 leads, and takes 3 back in place of 4.
    let asleep = group.now;
    group.wire.clear();
    if !group.elect(two, &[two, four]) {
        return Err("2 does not lead");
    }
    if group.step(two, Input::Change(vec![one, two, three])) {
        return Err("2 refuses to take 3 back");
    }
    // Where the checkpoint falls depends on how many entries there are.
    for _ in 0..seed % 4 {
        group.step(two, Input::Propose(Bytes::from_static(b"more")));
    }
    // The entry that ends the change stays on the wire, and server 2's checkpoint is from before
    // it, of the generation that the sleeping leader holds.
    let back = Configuration::of(&[one, two, three]);
    let is_end = |entry: &Entry| entry.payload == Payload::Config(back.clone());
    let ends = |carried: &Carried| {
        matches!(carried, Carried::Core(Message::AppendEntries { entries, .. })
            if entries.iter().any(is_end))
    };
    let old = |group: &Group| {
        let kept = group.servers[&two].checkpoint.as_ref();
        kept.is_some_and(|kept| kept.generation == 2)
    };
    for _ in 0..60 {
        group.tick(two);
        group.run(|from, to, carried| {
            between(&[two, three, four])(from, to, carried) && !ends(carried)
        });
        group.back = None;
        if group.config_of(two) == Some(&back) && old(&group) {
            break;
        }
    }
    if group.config_of(two) != Some(&back) {
        return Err("the end of the change is not appended");
    }
    if !old(&group) {
        return Err("2 holds no checkpoint from below the end of the change");
    }
    let mut log = group.core(two).expect("2 leads").log().iter();
    let end = log
        .rfind(|entry| is_end(entry))
        .map(|entry| (entry.index, entry.term));
    let end = end.ok_or("2 has compacted the end of the change")?;
    // It reaches server 3, whose word commits it, and nothing reaches server 3 after that.
    let sent = group
        .wire
        .iter()
        .find(|(_, to, it)| *to == three && ends(it));
    let (from, to, carried) = sent.cloned().ok_or("3 is not sent the end of the change")?;
    group.wire.clear();
    group.deliver(from, to, carried);
    group.catch_up(three);
    group.run(|from, to, _| (from, to) == (three, two));
    let commit = |group: &Group, id| group.core(id).map_or(0, Raft::commit);
    if commit(&group, two) < end.0 {
        return Err("3's word does not commit the end of the change");
    }
    if commit(&group, three) >= end.0 {
        return Err("3 has heard that the change is over");
    }
    group.wire.clear();
    // Ten seconds later server 1 wakes, and server 3, silent for that long, asks it.
    group.now += 10_000_000_000;
    group.slept.insert(one, group.now - asleep);
    let deleted = group.told_out_by(three, one, &[one, two, three, four]);
    group.wire.clear();
    if deleted {
        // Server 2 still leads and still counts server 3 as a voter. Its next heartbeat finds a
        // placeholder, and it streams its last checkpoint there.
        for _ in 0..group.config.heartbeat_ticks {
            group.tick(two);
        }
        group.run(between(&[two, three]));
        if group.back.take().is_none() {
            return Err("3 does not come back");
        }
        group.wire.clear();
    }
    // Server 2 is cut off from the rest, and they elect whom they can.
    let led_without = group.lead_without(&[four], &[one, three, four], end);
    let stuck = if led_without {
        None
    } else {
        group.heal().err()
    };
    Ok(Claimed {
        deleted,
        led_without,
        ended: group.ended(stuck),
    })
}

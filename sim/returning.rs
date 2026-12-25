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
//!
//! **What the trace has to say.** Every schedule asks Raft's checks, and check 13 of SHARD.md §8
//! with them (D-216). That one judges a new voter by what its stores took into their logs, and by
//! which of them its leader has heard. So the harness records what a node's trace says of it: a
//! crash, all that a start states, and what an install states of the replica that it fills. These
//! are records and no steps. No schedule goes another way for them.
//!
//! Check 13 asks for the voter's own log too, which is its strict question. The walks whose
//! leaders stand still leave that one out ([`walk_with_leaders_that_stand_still`]), because a
//! correct learner can lose its log there. Every other schedule asks it.
// D-211

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{
    ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RecoveredAs, RemovalKept,
    TraceEvent,
};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction};
use ananke_raft::invariants::{self, Checker, IncomingJudged};
use ananke_raft::message::Message;
use ananke_raft::revs2::{is, tells};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_shard::invariants::Fold;
use bytes::Bytes;

/// The servers of a walk.
const SERVERS: u64 = 6;
/// How many draws a walk makes.
pub const STEPS: u64 = 2_000;
/// The rounds a healing may take: far past the 1,082 of the slowest one seen.
const HEALING: u64 = 4_000;

/// What a node keeps of a replica that it deletes, who may tell it that it is out, and what its
/// leader asks of it when it comes back.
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
    /// The first round of a server that a change adds runs to a no-op of that change (D-196), so
    /// no answer from before the change ends it.
    // D-216
    pub noop: bool,
}

impl Rules {
    /// D-211's, and D-196's no-op.
    pub const CORRECT: Self = Self {
        generation: true,
        term: true,
        vote: true,
        by_lease: false,
        noop: true,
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
    /// The snapshot record: a restart's log begins after it. Whether the server took it itself.
    record: Option<(Index, Term, Configuration, bool)>,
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
    /// Leaders that stood still on a learner's answer, and still led when they heard it.
    // D-216
    pub stood_still: u64,
    /// The new voters whose logs check 13 compared.
    // D-216
    pub judged: IncomingJudged,
}

impl Counted {
    /// Adds another walk's.
    pub fn add(&mut self, other: Self) {
        let Self {
            collected,
            returned,
            older,
            refused,
            above,
            crashed,
            between,
            healed,
            stood_still,
            judged,
        } = other;
        self.collected += collected;
        self.returned += returned;
        self.older += older;
        self.refused += refused;
        self.above += above;
        self.crashed += crashed;
        self.between += between;
        self.healed += healed;
        self.stood_still += stood_still;
        self.judged += judged;
    }
}

/// How one schedule ended.
#[derive(Clone, Debug, Default)]
pub struct Ended {
    /// What it did.
    pub counted: Counted,
    /// The first of Raft's checks that it broke. Check 13 is the last of them (D-216).
    pub broken: Option<String>,
    /// Check 23's violation (SHARD.md §8), which names the cause where there is one.
    pub returned_wrongly: Option<String>,
    /// The state of a healed group that did not come back.
    pub stuck: Option<String>,
}

/// A schedule's draws, one after another from its seed.
struct Draw(u64);

impl Draw {
    fn new(seed: u64) -> Self {
        let seed = seed ^ u64::from(is(112));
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

/// A leader that stands still, with the answer that it hears first when it goes on.
// D-216
#[derive(Clone, Debug)]
struct Still {
    leader: ServerId,
    /// How many draws are left of it.
    left: u64,
    learner: ServerId,
    answer: Carried,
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
    /// Whether leaders stand still in this schedule on a learner's answer. Check 13 then leaves
    /// out its strict question.
    // D-216
    leaders_stand_still: bool,
    /// The leader that stands still, where one does.
    still: Option<Still>,
    trace: Vec<TraceRecord>,
    counted: Counted,
    /// Where a leader was made to stand still, who, on whose answer, and how that ended.
    made_still: Vec<(usize, u64, u64, String)>,
    heard: Vec<Heard>,
    named: Vec<Named>,
    rounds: BTreeMap<(u64, u64), (Term, Index)>,
    accepted: BTreeMap<u64, (Term, Vec<u64>, usize)>,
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
                round_before_the_noop: !rules.noop,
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
            leaders_stand_still: is(101),
            still: None,
            trace: Vec::new(),
            counted: Counted::default(),
            made_still: Vec::new(),
            heard: Vec::new(),
            named: Vec::new(),
            rounds: BTreeMap::new(),
            accepted: BTreeMap::new(),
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
        self.revs2_note(id, &event);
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

    /// What a node states of a replica that an install or a start has given it: the configuration
    /// in force there, and then which incarnation it is, in which term, and how far it applied.
    /// Check 13 has the term of the store from it, and whether the store is the one from before.
    // D-216
    fn recovered(&mut self, id: ServerId, applied: Index) {
        let (range, server) = (self.config.range, id.0);
        let held = &self.servers[&id];
        let core = held.core.as_ref().expect("a replica");
        let ids = |of: &[ServerId]| of.iter().map(|one| one.0).collect::<Vec<u64>>();
        let membership = core.membership();
        let config = TraceEvent::RaftConfig {
            server,
            range,
            index: core.membership_index(),
            old: ids(&membership.voters),
            new: ids(membership.new_voters.as_deref().unwrap_or_default()),
            joint: membership.new_voters.is_some(),
            learners: ids(&membership.learners),
        };
        let recovered = TraceEvent::RaftRecovered {
            server,
            range,
            term: core.term(),
            applied,
            last_index: core.last_index(),
            incarnation: held.incarnation,
            state: RecoveredAs::Neither,
        };
        self.record(id, config);
        self.record(id, recovered);
    }

    /// What a node states next of a replica that is new or that a start has brought back: it
    /// follows. The checks go on taking a server for the leader that it was until something says
    /// otherwise. It would then append a joint entry that another leader sent it, and check 13
    /// would judge that as its own.
    // D-216
    fn follows(&mut self, id: ServerId) {
        let term = self.core(id).expect("a replica").term();
        let follows = TraceEvent::RaftTerm {
            server: id.0,
            range: self.config.range,
            term,
            role: "follower",
            received: None,
        };
        self.record(id, follows);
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
                server.record = Some((index, term, config.clone(), true));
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
        self.revs2_heard(from, to, &carried);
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
                    // No server of a walk loses its store.
                    reseeded: false,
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
        let config = checkpoint.config;
        server.record = Some((index, last_term, config.clone(), false));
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
        // The stream can be of a later term than the replica was in, and no step of the core says
        // so. What follows comes under that term, and not from the leader that check 13 may ask
        // about.
        self.recovered(to, index);
    }

    /// A checkpoint reaches a node with no replica. It asks its mark first. Then it makes the
    /// replica, which starts from the mark's term and vote where the rules keep them. The new
    /// replica's incarnation, or `None` where the mark refuses the checkpoint.
    fn make(&mut self, to: ServerId, term: Term, checkpoint: Checkpoint) -> Option<u64> {
        let (index, last_term, generation) =
            (checkpoint.index, checkpoint.term, checkpoint.generation);
        let (rules, raft) = (self.rules, self.config.clone());
        let (left, kept_term, kept_vote) = self.servers[&to].mark.unwrap_or_default();
        if (rules.generation || is(113)) && generation < left {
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
        server.record = Some((index, last_term, checkpoint.config.clone(), false));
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
        self.recovered(to, index);
        self.follows(to);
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
                Some((index, term, config, _)) => (*index, *term, Some(config.clone())),
                None => (0, 0, None),
            };
            let log = core.log().iter();
            let mut tail: Vec<Entry> = log.filter(|entry| entry.index > index).cloned().collect();
            if is(9)
                && tail
                    .last()
                    .is_some_and(|entry| entry.index > core.applied())
            {
                tail.pop();
            }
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
        let started = TraceEvent::RangesRestated {
            ranges: applied.iter().map(|_| range).collect(),
            run: 0,
            departed: server.mark.iter().map(|mark| (range, mark.0)).collect(),
        };
        // The simulator traces a crash, and the start after it states what the disk holds. The two
        // belong together. A start states the replica's configuration, and a joint one is no new
        // entry of a leader: the crash says that the server leads no more. A crash alone leaves
        // the store's log open, since what is on the disk may not be in the trace.
        let crashed = TraceEvent::NodeCrashed {
            node: NodeId::new(u32::try_from(id.0).expect("few servers")),
        };
        self.record(id, crashed);
        if let Some(applied) = applied {
            self.state(id, applied);
        }
        self.record(id, started);
        if let Some(applied) = applied {
            self.step(id, Input::Applied(applied));
        }
    }

    /// What a node's start states of the replica that `id` has, record for record and in the
    /// node's order (`restate` in `crates/ananke-shard/src/server.rs`): where its log ends and
    /// begins, and the entries between with their terms. From there on check 13 goes by that.
    // D-216
    fn state(&mut self, id: ServerId, applied: Index) {
        let (range, server) = (self.config.range, id.0);
        let held = &self.servers[&id];
        let core = held.core.as_ref().expect("a replica");
        let mut stated = vec![TraceEvent::RaftTruncate {
            server,
            range,
            from_index: core.last_index() + 1,
        }];
        if let Some((last_index, last_term, _, taken)) = held.record {
            stated.push(TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                taken,
            });
        }
        stated.extend(core.log().iter().map(|entry| TraceEvent::RaftAppend {
            server,
            range,
            index: entry.index,
            entry_term: entry.term,
            hash: entry.payload.hash(),
        }));
        for event in stated {
            self.record(id, event);
        }
        self.recovered(id, applied);
        self.follows(id);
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

    /// The first of Raft's checks that the trace breaks.
    fn broken(&self) -> Option<String> {
        invariants::all(crate::traced(&self.trace)).err()
    }

    /// Check 13 over the trace: its violation, and how often it had a log to compare. Every
    /// schedule of this file is judged here.
    // D-216
    fn thirteen(&self) -> (Option<String>, IncomingJudged) {
        let mut checker = Checker::for_membership(self.first.len(), self.config.election_ticks.0);
        if (self.leaders_stand_still || is(106)) && !is(107) {
            // The true answer of a learner is on its way while its leader stands still. A later
            // leader leads meanwhile. The learner's node hears that it is out and removes the
            // replica, and that leader's checkpoint makes it another one, whose log begins below
            // the target. The first leader goes on, hears the answer and names the learner. That
            // is right, and the strict question fails it: 6 of 450,000 such walks, of which the
            // tests below have one.
            checker = checker.learners_can_lose_their_logs();
        }
        checker.extend(crate::traced(&self.trace));
        (checker.incoming_voters().err(), checker.incoming_judged())
    }

    /// What the schedule came to.
    fn ended(mut self, stuck: Option<String>) -> Ended {
        let folded = ananke_shard::invariants::folded(&self.trace);
        let (thirteen, judged) = self.thirteen();
        self.counted.judged += judged;
        Ended {
            counted: self.counted,
            broken: self.broken().or(thirteen.filter(|_| !is(108))),
            returned_wrongly: folded.verdict_of(Fold::ReturnAfterRemoval).err(),
            stuck,
        }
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
        if self.still.is_some() {
            self.revs2_still("woken by a cut with one that came back");
        }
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

    /// A leader stands still, or goes on. Whether that was this draw.
    ///
    /// It stands still with an answer on its way that says a learner of its change holds its
    /// log, or all but the last entry. So it hears what is true when it goes on, and that can be long
    /// after the others have elected the next leader, and after the learner's node has deleted
    /// the replica and made another one. Its joint entry is right all the same.
    // D-216
    fn stands_still(&mut self) -> bool {
        if let Some(mut still) = self.still.take() {
            if still.left > 0 {
                still.left -= 1;
                self.still = Some(still);
                return false;
            }
            self.awake.insert(still.leader);
            self.now += 1;
            self.revs2_still("goes on");
            self.deliver(still.learner, still.leader, still.answer);
            self.counted.stood_still += 1;
            return true;
        }
        if self.draw.below(3) != 0 {
            return false;
        }
        let answers = |(from, to, carried): &(ServerId, ServerId, Carried)| {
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
            let there = self.core(*from).is_some();
            let waits = |core: &Raft| {
                let change = core.change_in_flight();
                core.role() == Role::Leader
                    && core.term() == *term
                    && *match_index + 2 >= core.last_index()
                    && change.is_some_and(|change| change.learners.contains(from))
            };
            there
                && self.servers[from].incarnation == *incarnation
                && self.awake.contains(to)
                && self.core(*to).is_some_and(waits)
        };
        let Some(at) = self.wire.iter().rposition(answers) else {
            return false;
        };
        let (learner, leader, answer) = self.wire.remove(at);
        let left = [40, 150, 400][self.draw.below(3) as usize];
        self.awake.remove(&leader);
        let at = self.trace.len();
        self.made_still
            .push((at, leader.0, learner.0, String::new()));
        if tells() {
            println!(
                "T|{at}|{}|MADE STILL on an answer of {}: {answer:?}, for {left} draws",
                leader.0, learner.0
            );
        }
        self.still = Some(Still {
            leader,
            left,
            learner,
            answer,
        });
        true
    }

    /// The leader that stands still does so through a draw that wakes everybody. One that a crash
    /// has deposed is a server like the others.
    // D-216
    fn keeps_still(&mut self) {
        let Some(leader) = self.still.as_ref().map(|still| still.leader) else {
            return;
        };
        if self.leads(leader) {
            self.awake.remove(&leader);
        } else {
            self.revs2_still("leads no more, and never hears that answer");
            self.still = None;
        }
    }

    /// One draw of the walk.
    fn walk(&mut self) {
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
                if tells() {
                    let sleep: Vec<u64> = (1..=SERVERS)
                        .filter(|id| !self.awake.contains(&ServerId(*id)))
                        .collect();
                    println!(
                        "T|{}|0|a draw: these sleep now: {sleep:?}, sides {:?}",
                        self.trace.len(),
                        self.side.values().collect::<Vec<_>>()
                    );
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

/// Trial only: an answer that a leader heard of a learner.
#[allow(dead_code)]
#[derive(Clone, Debug)]
struct Heard {
    at: usize,
    leader: u64,
    learner: u64,
    term: Term,
    success: bool,
    matched: Index,
    incarnation: u64,
    refused: bool,
    installed: bool,
}

/// Trial only: a voter that a leader's joint entry names, and what the servers really held.
#[allow(dead_code)]
#[derive(Clone, Debug)]
struct Named {
    at: usize,
    since: usize,
    leader: u64,
    learner: u64,
    term: Term,
    target: Option<Index>,
    holds: bool,
    last: Option<Index>,
    floor: Option<Index>,
    their_term: Option<Term>,
    incarnation: u64,
}

/// Trial only: what one walk comes to under each form of check 13.
#[allow(missing_docs, dead_code)]
#[derive(Clone, Debug, Default)]
pub struct Judged2 {
    pub walk: u64,
    pub mains: Option<String>,
    pub both: Option<String>,
    pub alone: Option<String>,
    pub others: Option<String>,
    pub check_23: Option<String>,
    pub stood_still: u64,
    pub made_still: usize,
    pub judged: IncomingJudged,
    pub class: String,
}

impl Group {
    fn revs2_note(&mut self, id: ServerId, event: &TraceEvent) {
        let at = self.trace.len();
        if tells() {
            let said = format!("{event:?}");
            println!(
                "T|{at}|{}|{}",
                id.0,
                said.chars().take(330).collect::<String>()
            );
        }
        match event {
            TraceEvent::RaftChangeAccepted { voters, term, .. } => {
                let last = self.accepted.get(&id.0);
                if !last.is_some_and(|(of, to, _)| of == term && to == voters) {
                    self.accepted.insert(id.0, (*term, voters.clone(), at));
                }
            }
            TraceEvent::RaftLearnerRound {
                learner,
                to_index,
                caught_up: true,
                ..
            } => {
                let term = self.core(id).map_or(0, Raft::term);
                self.rounds.insert((id.0, *learner), (term, *to_index));
            }
            TraceEvent::RaftConfig { joint: false, .. } => {
                self.accepted.remove(&id.0);
            }
            TraceEvent::RaftConfig {
                joint: true,
                old,
                new,
                ..
            } if self.leads(id) => {
                let term = self.core(id).map_or(0, Raft::term);
                let since = self.accepted.get(&id.0).filter(|(of, ..)| *of == term);
                let since = since.map_or(0, |(_, _, since)| *since);
                for learner in new.iter().filter(|one| !old.contains(one)) {
                    let round = self.rounds.get(&(id.0, *learner));
                    let target = round.filter(|(of, _)| *of == term).map(|(_, to)| *to);
                    let there = &self.servers[&ServerId(*learner)];
                    let core = there.core.as_ref();
                    let holds = target.is_some_and(|target| {
                        core.is_some_and(|core| {
                            core.snapshot().0 >= target || core.term_at(target) == Some(term)
                        })
                    });
                    let named = Named {
                        at,
                        since,
                        leader: id.0,
                        learner: *learner,
                        term,
                        target,
                        holds,
                        last: core.map(Raft::last_index),
                        floor: core.map(|core| core.snapshot().0),
                        their_term: core.map(Raft::term),
                        incarnation: there.incarnation,
                    };
                    if tells() {
                        println!("T|{at}|{}|{named:?}", id.0);
                    }
                    self.named.push(named);
                }
            }
            _ => {}
        }
    }

    fn revs2_still(&mut self, how: &str) {
        let at = self.trace.len();
        if let Some(last) = self.made_still.last_mut() {
            last.3 += &format!("{how} at {at}; ");
        }
        if tells() {
            println!("T|{at}|0|the still leader {how}");
        }
    }

    fn revs2_heard(&mut self, from: ServerId, to: ServerId, carried: &Carried) {
        let Some(core) = self.core(to) else { return };
        if core.role() != Role::Leader {
            return;
        }
        let term = core.term();
        let (success, matched, incarnation, refused, installed) = match carried {
            Carried::Core(message) => {
                if message.answers_an_earlier_term() {
                    return;
                }
                let Message::AppendEntriesResponse {
                    term: of,
                    success,
                    match_index,
                    incarnation,
                    refused,
                    ..
                } = message
                else {
                    return;
                };
                if *of != term {
                    return;
                }
                (*success, *match_index, *incarnation, *refused, false)
            }
            Carried::Received(of, index, _, Some(incarnation)) => {
                if self.servers[&to].streams.get(&from) != Some(&(*of, *index)) {
                    return;
                }
                (true, *index, *incarnation, false, true)
            }
            _ => return,
        };
        let heard = Heard {
            at: self.trace.len(),
            leader: to.0,
            learner: from.0,
            term,
            success,
            matched,
            incarnation,
            refused,
            installed,
        };
        if tells() {
            println!("T|{}|{}|{heard:?}", self.trace.len(), to.0);
        }
        self.heard.push(heard);
    }

    /// Whether the joint entry that the strict question alone names is a fault: what its leader
    /// had really heard, and what the learner's core really held.
    fn revs2_class(&self, why: &str) -> String {
        let numbers = why.split(|c: char| !c.is_ascii_digit());
        let numbers: Vec<u64> = numbers.filter_map(|one| one.parse().ok()).collect();
        let &[leader, learner, _, term, target] = numbers.as_slice() else {
            return format!("unread|{why}");
        };
        let is_it = |one: &&Named| {
            (one.leader, one.learner, one.term, one.target) == (leader, learner, term, Some(target))
        };
        let Some(named) = self.named.iter().find(is_it) else {
            return "no record".to_owned();
        };
        let ours = |one: &&Heard| {
            (one.leader, one.learner, one.term) == (leader, learner, term)
                && one.at > named.since
                && one.at <= named.at
        };
        let said: Vec<&Heard> = self.heard.iter().filter(ours).collect();
        let good = said
            .iter()
            .rposition(|one| one.success && one.matched >= target);
        let kind = match good {
            _ if named.holds => "VIEW: the learner's log holds the target",
            None => "FAULT: no answer through the target",
            Some(at) => {
                let store = said[at].incarnation;
                let first = said.iter().position(|one| one.incarnation == store);
                let rest = &said[first.unwrap_or(0)..];
                if rest
                    .iter()
                    .any(|one| one.incarnation > store || one.incarnation == 0)
                {
                    "FAULT: it had heard another store, or that there is none"
                } else if named.incarnation != store {
                    "RIGHT: a true answer, and the store is gone unheard"
                } else {
                    "RIGHT: a true answer, and a later leader cut the log"
                }
            }
        };
        let last: Vec<_> = said.iter().rev().take(2).rev().collect();
        let whom = |one: &&(usize, u64, u64, String)| {
            one.1 == leader && one.0 > named.since && one.0 <= named.at
        };
        let still: Vec<_> = self.made_still.iter().filter(whom).collect();
        let kind = format!(
            "{kind}; the leader was made to stand still {} times in this change, {} in the walk",
            still.len(),
            self.made_still.len()
        );
        let last = (last, still);
        format!("{kind}|{named:?}|{} answers, the last {last:?}", said.len())
    }
}

/// Trial only: one walk, healed as the tier heals it, and each form of check 13 on its trace.
#[must_use]
pub fn revs2(walk: u64, rules: Rules, stand_still: bool, whole: bool) -> Judged2 {
    let mut group = played(walk, rules, stand_still);
    if walk.is_multiple_of(5) && group.broken().is_none() {
        let _ = group.heal();
    }
    let ask = |strict: bool| {
        let mut checker = Checker::for_membership(group.first.len(), group.config.election_ticks.0);
        if !strict {
            checker = checker.learners_can_lose_their_logs();
        }
        checker.extend(crate::traced(&group.trace));
        checker
    };
    let (both, alone) = (ask(true), ask(false));
    let strict = both.incoming_voters().err();
    let new = alone.incoming_voters().err();
    let class = match (&strict, &new) {
        (Some(why), None) => group.revs2_class(why),
        _ => String::new(),
    };
    let whole = whole || strict.is_some();
    let folded = whole.then(|| ananke_shard::invariants::folded(&group.trace));
    Judged2 {
        walk,
        mains: both.mains_form().err(),
        judged: both.incoming_judged(),
        both: strict,
        alone: new,
        others: if whole { group.broken() } else { None },
        check_23: folded.and_then(|folded| folded.verdict_of(Fold::ReturnAfterRemoval).err()),
        stood_still: group.counted.stood_still,
        made_still: group.made_still.len(),
        class,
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
    walked(seed, rules, is(104))
}

/// The same, where a leader stands still now and then as a learner's answer is on its way to it.
/// It hears the answer first when it goes on, and may have been deposed for long by then. The
/// learner can have lost its log since, so check 13 leaves out its strict question here.
// D-216
#[must_use]
pub fn walk_with_leaders_that_stand_still(seed: u64, rules: Rules) -> Ended {
    walked(seed, rules, !is(105))
}

fn walked(seed: u64, rules: Rules, stand_still: bool) -> Ended {
    let mut group = played(seed, rules, stand_still);
    if is(103) {
        group.leaders_stand_still = true;
    }
    let mut stuck = None;
    if seed.is_multiple_of(5) && group.broken().is_none() {
        stuck = group.heal().err();
    }
    group.ended(stuck)
}

/// The group of a walk after its last draw.
fn played(seed: u64, rules: Rules, stand_still: bool) -> Group {
    let mut draw = Draw::new(seed);
    let first = 3 + draw.below(3);
    // Some leaders take a checkpoint at every turn, and some keep an old one for long.
    let upto = [8, 80][draw.below(2) as usize];
    let threshold = 2 + draw.below(upto);
    let mut group = Group::new(draw, rules, SERVERS, first, threshold);
    if !is(102) {
        group.leaders_stand_still = stand_still;
    }
    for _ in 0..STEPS {
        if stand_still && group.stands_still() {
            continue;
        }
        group.walk();
        group.keeps_still();
    }
    group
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

#[cfg(test)]
mod tests {
    //! Which walks leave out the strict question of check 13, by one that has to, and which ask it
    //! (D-216).

    use super::*;

    /// The first record after `after` that is a `what`. How a walk goes is a chain of these.
    fn next(
        trace: &[TraceRecord],
        what: &str,
        after: usize,
        is: impl Fn(u64, &TraceEvent) -> bool,
    ) -> usize {
        let rest = trace.iter().enumerate().skip(after + 1);
        rest.filter_map(|(at, record)| Some((at, u64::from(record.node?.get()), &record.event)))
            .find(|(_, node, event)| is(*node, event))
            .unwrap_or_else(|| panic!("no {what} after record {after}"))
            .0
    }

    /// Walk 44 239 with leaders that stand still, and it is right. Leader 5 of term 16 takes
    /// server 3 on and feeds it a checkpoint through 51, the target of its round. It stands still
    /// while 3's true answer is on its way. Server 4 leads term 17 meanwhile and tells 3 that it is
    /// out, so node 3 removes the replica. A checkpoint makes it another one, whose log begins at
    /// 46. Leader 5 goes on, hears the answer of the first replica and names 3.
    ///
    /// The strict question of check 13 alone fails that joint entry, and this kind of walk does not
    /// ask it.
    // D-216
    #[test]
    fn a_learner_that_lost_its_log_while_its_leader_stood_still_fails_the_strict_question_alone() {
        const WALK: u64 = 44_239;
        let own = walk_with_leaders_that_stand_still(WALK, Rules::CORRECT);
        assert_eq!(own.broken, None);
        assert_eq!(own.returned_wrongly, None);

        // The same trace, judged as a walk whose leaders do not stand still.
        let mut group = played(WALK, Rules::CORRECT, true);
        group.leaders_stand_still = false;
        let named = "incoming voters: leader 5 added 3 to group 2 in term 16 when the learner's \
                     own log no longer held its round target 51";
        assert_eq!(group.thirteen().0.as_deref(), Some(named));

        // How it goes. Each record is the first of its kind after the one before.
        let trace = &group.trace;
        let next = |what: &str, after: usize, is: &dyn Fn(u64, &TraceEvent) -> bool| {
            next(trace, what, after, is)
        };
        let accepted = next("change", 0, &|node, event| {
            let TraceEvent::RaftChangeAccepted { voters, term, .. } = event else {
                return false;
            };
            (node, *term) == (5, 16) && voters.contains(&3)
        });
        // What node 3 has of the group begins at a checkpoint: its last entry, and the replica.
        let replica = |floor: Index, number: u64| {
            move |node: u64, event: &TraceEvent| {
                let TraceEvent::RangeCreated {
                    floor_index,
                    incarnation,
                    ..
                } = event
                else {
                    return false;
                };
                (node, *floor_index, *incarnation) == (3, floor, number)
            }
        };
        let took = next("replica at the target", accepted, &replica(51, 30));
        let removed = next("removal", took, &|node, event| {
            let TraceEvent::RangeRemoved {
                cause, incarnation, ..
            } = event
            else {
                return false;
            };
            (node, *incarnation) == (3, 30) && *cause == RangeRemovedCause::Collected
        });
        let made = next("replica below the target", removed, &replica(46, 34));
        // The answer names the replica that gave it, which is gone. So it was sent before.
        let heard = next("answer of the first replica", made, &|node, event| {
            let TraceEvent::RaftMatchStarted {
                follower,
                incarnation,
                matched,
                ..
            } = event
            else {
                return false;
            };
            (node, *follower, *incarnation, *matched) == (5, 3, 30, 51)
        });
        let ended = next("round", heard, &|node, event| {
            let TraceEvent::RaftLearnerRound {
                learner,
                to_index,
                caught_up,
                ..
            } = event
            else {
                return false;
            };
            (node, *learner, *to_index, *caught_up) == (5, 3, 51, true)
        });
        next("joint entry", ended, &|node, event| {
            let TraceEvent::RaftConfig {
                index,
                joint,
                old,
                new,
                ..
            } = event
            else {
                return false;
            };
            (node, *index, *joint) == (5, 52, true) && !old.contains(&3) && new.contains(&3)
        });
        // Leader 5 stood still all the while.
        let by_5 = |record: &TraceRecord| record.node == Some(NodeId::new(5));
        assert!(!trace[took..=made].iter().any(by_5));
    }

    /// Walk 885 718 with any checkpoint let in. Its leaders do not stand still, and of Raft's
    /// checks the strict question of check 13 alone fails it. So a walk of this kind asks that
    /// question.
    ///
    /// Leader 1 of term 4 takes servers 2 and 3 on. Server 3 ends its round at 17, and the joint
    /// entry waits for 2. Server 4 leads term 5 meanwhile and tells 3 that it is out, so node 3
    /// removes the replica. A checkpoint from before that removal makes it another one, whose log
    /// ends at 7. Then 2 ends its round too, and leader 1 names both.
    // D-216
    #[test]
    fn a_walk_whose_leaders_do_not_stand_still_asks_the_strict_question() {
        const WALK: u64 = 885_718;
        let any_checkpoint = Rules {
            generation: false,
            ..Rules::CORRECT
        };
        let mut group = played(WALK, any_checkpoint, false);
        let named = "incoming voters: leader 1 added 3 to group 2 in term 4 when the learner's \
                     own log no longer held its round target 17";
        assert_eq!(group.thirteen().0.as_deref(), Some(named));
        // The new question passes the same trace, and so do Raft's other checks.
        group.leaders_stand_still = true;
        assert_eq!(group.thirteen().0, None);
        assert_eq!(group.broken(), None);

        let trace = &group.trace;
        let next = |what: &str, after: usize, is: &dyn Fn(u64, &TraceEvent) -> bool| {
            next(trace, what, after, is)
        };
        let accepted = next("change", 0, &|node, event| {
            let TraceEvent::RaftChangeAccepted { voters, term, .. } = event else {
                return false;
            };
            (node, *term) == (1, 4) && voters.contains(&2) && voters.contains(&3)
        });
        let took = next("target in the learner's log", accepted, &|_, event| {
            let TraceEvent::RaftAppend {
                server,
                index,
                entry_term,
                ..
            } = event
            else {
                return false;
            };
            (*server, *index, *entry_term) == (3, 17, 4)
        });
        let round = |of: u64| {
            move |node: u64, event: &TraceEvent| {
                let TraceEvent::RaftLearnerRound {
                    learner,
                    to_index,
                    caught_up,
                    ..
                } = event
                else {
                    return false;
                };
                (node, *learner, *to_index, *caught_up) == (1, of, 17, true)
            }
        };
        let ended = next("round of the learner", took, &round(3));
        let removed = next("removal", ended, &|node, event| {
            let TraceEvent::RangeRemoved {
                kept: Some(kept), ..
            } = event
            else {
                return false;
            };
            (node, kept.excluded_at) == (3, 3)
        });
        let made = next("replica from before it", removed, &|node, event| {
            let TraceEvent::RangeCreated {
                generation,
                floor_index,
                ..
            } = event
            else {
                return false;
            };
            (node, *generation, *floor_index) == (3, 2, 7)
        });
        let other = next("round of the other learner", made, &round(2));
        let joint = next("joint entry", other, &|node, event| {
            let TraceEvent::RaftConfig {
                index,
                joint,
                old,
                new,
                ..
            } = event
            else {
                return false;
            };
            (node, *index, *joint) == (1, 18, true) && !old.contains(&3) && new.contains(&3)
        });
        // The learner's log still ends at 7 by then, so it does not hold the target.
        for record in &trace[made + 1..=joint] {
            let fills = matches!(
                record.event,
                TraceEvent::RaftAppend { .. }
                    | TraceEvent::RaftSnapshot { .. }
                    | TraceEvent::RangeCreated { .. }
            );
            assert!(!fills || record.node != Some(NodeId::new(3)), "{record:?}");
        }
    }

    /// Trial only.
    #[test]
    fn revs2_mutations() {
        use ananke_raft::revs2::PLANT;
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::atomic::Ordering::SeqCst;
        for plant in [
            0, 101, 102, 103, 104, 105, 106, 107, 108, 111, 112, 113, 115,
        ] {
            PLANT.store(plant, SeqCst);
            let any_checkpoint = Rules {
                generation: false,
                ..Rules::CORRECT
            };
            println!(
                "M|{plant}|walk(885718) reports {:?}|still walk(44239) reports {:?}",
                walk(885_718, any_checkpoint).broken,
                walk_with_leaders_that_stand_still(44_239, Rules::CORRECT).broken
            );
            let tests: [(&str, fn()); 2] = [
                (
                    "test of 44,239",
                    a_learner_that_lost_its_log_while_its_leader_stood_still_fails_the_strict_question_alone,
                ),
                (
                    "test of 885,718",
                    a_walk_whose_leaders_do_not_stand_still_asks_the_strict_question,
                ),
            ];
            for (name, test) in tests {
                let said = catch_unwind(AssertUnwindSafe(test)).err().map(|why| {
                    let text = why.downcast_ref::<String>().cloned();
                    let text =
                        text.or_else(|| why.downcast_ref::<&str>().map(|one| (*one).to_owned()));
                    text.unwrap_or_default().replace('\n', " ")
                });
                match said {
                    None => println!("M|{plant}|{name}|passes"),
                    Some(why) => println!(
                        "M|{plant}|{name}|FAILS|{}",
                        why.chars().take(230).collect::<String>()
                    ),
                }
            }
        }
        PLANT.store(0, SeqCst);
    }
}

//! Issue 348 on the real Raft core: a leader that another election deposed, and that has
//! not heard of it, commits through a voter that lost its store.
//!
//! D-035 quarantines the store a re-seed builds, so the voter casts no new vote. Nothing
//! brings back what the lost store had promised: the new leader's term, the vote for it and
//! the entry acknowledged to it. A leader of an older term that reaches the voter first
//! re-seeds it in its own term, sends it its own entry and counts the answer. Two leaders
//! have then committed two entries at one index.
//!
//! The cores are the real `Raft`, stepped by hand, and the checks are the group's own
//! (`ananke_raft::invariants`). What stands around a core is this file's, and names the part
//! of the server it follows:
//!
//! - `World::send`: `node.rs`, `send_message` (the stamps and the incarnation).
//! - `World::up`: `node.rs`, `incarnation`, and `ananke-shard`'s `server.rs`, `restate` (the
//!   core from the disk, the order of the restatement, the first tick one tick later).
//! - `World::refused`: `node.rs`, `reseed`: the one-group server's refused loop, which has no
//!   core. It answers an AppendEntries of any term in that term: rejected, hint 1, echo 0,
//!   incarnation 0, refused.
//! - `World::chunk` and `World::installed`: `snapshot.rs`, `Assembler::on_chunk`, and
//!   `node.rs`, `reseed`: the store the stream built has the stream's term, no vote, no tail,
//!   the quarantine and a fresh incarnation.
//! - `World::restart` on the node: `server.rs`, `reseed`: an empty store, marked quarantined
//!   with a fresh incarnation, and a real core over it at once.
//! - `World::open_stream`, `World::answered`: `node.rs`, `snapshot_task`: one chunk out, half
//!   an election timeout to answer it, the progress check quorum asks of a refused follower.
//! - `World::ticked`: `node.rs`, the `raft` loop: that progress is stepped before the tick.
//!
//! World time is in microseconds. A tick is 10 ms, a heartbeat 2 ticks, an election timeout
//! 10 to 19 ticks: `RaftConfig::default()`.
//!
//! The first half asserts that the violation happens on the leader as it was built, which is
//! the variant `ReseededCountsAtOnce` now. The second half puts the correct leader through the
//! same schedules and through drawn ones, and measures what its fence costs.

mod support;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{ApplyEffect, NodeId, RecoveredAs, TraceEvent};
use ananke_raft::Command;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
};
use ananke_raft::invariants::{self, Checker, Traced};
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::snapshot::{self, Assembler, Feed};
use ananke_raft::store::KeyPrefix;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

const GROUP: u64 = SINGLE_GROUP;
const MS: u64 = 1_000;
const SECOND: u64 = 1_000 * MS;
const TICK: u64 = 10 * MS;
/// Check quorum looks once per this many leader ticks.
const WINDOW: u64 = 10;
/// `snapshot_task`: a chunk's answer is awaited half the minimum election timeout.
const CHUNK_TIMEOUT: u64 = 50 * MS;
const CHUNK_RESENDS: u32 = 8;
const STREAM_RESTARTS: u32 = 2;
/// A server's clock at world time 0, in nanoseconds: far from 0, so a skew cannot reach it.
const EPOCH: u64 = 10_000_000_000_000_000;
const KEY: &[u8] = b"balance";
/// A checkpoint of a store this small: `Sender::open` streams the format record first and the
/// rest in directory order, one chunk each.
const FILES: [(&str, u64); 4] = [
    ("FORMAT", 16),
    ("000001.sst", 64),
    ("CURRENT", 20),
    ("MANIFEST-000001", 48),
];

/// The server around the core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// `ananke-raft`'s own server: a refused store leaves no core, and only a stream brings
    /// the voter back.
    OneGroup,
    /// The sharded node: a refused store is replaced at once by an empty one and a core over
    /// it, which takes plain appends from index 1 of a leader that compacted nothing.
    Node,
}

/// What a run is made of.
#[derive(Clone, Debug)]
struct Plan {
    kind: Kind,
    voters: Vec<u64>,
    /// Servers that run and are no voters at the start.
    spares: Vec<u64>,
    /// One way, on every link.
    delay: u64,
    /// But on the links of this server, if one is farther away.
    far: Option<(u64, u64)>,
    /// One synced batch of the store.
    disk: u64,
    /// A checkpoint.
    take: u64,
    /// From a stream's last chunk to `Installed`: verification, repair, `CURRENT`.
    finish: u64,
    /// From `Installed` to the adopted store's restatement.
    adopt: u64,
    variants: Variants,
    seed: u64,
    /// When each server's timer starts.
    phases: BTreeMap<u64, u64>,
    /// Added to a server's clock reading, in nanoseconds.
    skews: BTreeMap<u64, i64>,
    /// World time between two ticks of a server whose clock runs wrong.
    periods: BTreeMap<u64, u64>,
}

/// The leader as it was built before issue 348 was repaired.
const BUILT: &[Variant] = &[Variant::ReseededCountsAtOnce];
/// The leader that commits a fence before it counts a re-seeded follower.
const MENDED: &[Variant] = &[];

/// `leader` with one more variant.
fn plus(leader: &[Variant], one: Variant) -> Variants {
    let mut all = leader.to_vec();
    all.push(one);
    Variants::of(&all)
}

impl Plan {
    /// Three voters, half a millisecond apart, on disks that cost nothing.
    fn lan(kind: Kind) -> Self {
        Self {
            kind,
            voters: vec![1, 2, 3],
            spares: Vec::new(),
            delay: 500,
            far: None,
            disk: 0,
            take: 0,
            finish: 0,
            adopt: 0,
            variants: Variants::from(Variant::ReseededCountsAtOnce),
            seed: 1,
            phases: [(1, 0), (2, 3 * MS), (3, 7 * MS), (4, 2 * MS), (5, 5 * MS)].into(),
            skews: BTreeMap::new(),
            periods: BTreeMap::new(),
        }
    }

    /// Links and disks near the simulator's: 5 ms one way (it draws 1 to 10), 2 ms a batch, an
    /// install and an adoption at D-049's medians, a checkpoint assumed at 20 ms.
    fn sweep(kind: Kind) -> Self {
        Self {
            delay: 5 * MS,
            disk: 2 * MS,
            take: 20 * MS,
            finish: 58 * MS,
            adopt: 7 * MS,
            ..Self::lan(kind)
        }
    }
}

#[derive(Clone, Debug)]
struct Record {
    index: Index,
    term: Term,
    config: Configuration,
    /// Whether a take wrote it, so a checkpoint stands under it.
    taken: bool,
    data: BTreeMap<Index, String>,
}

/// What a store keeps: `RaftStore::persist`, the snapshot record, the applied index.
#[derive(Clone, Debug)]
struct Disk {
    term: Term,
    vote: Option<ServerId>,
    record: Option<Record>,
    log: Vec<Entry>,
    applied: Index,
    /// What the applied commands wrote, by index: the state machine.
    data: BTreeMap<Index, String>,
    quarantined: bool,
    incarnation: u64,
}

impl Disk {
    fn empty(quarantined: bool, incarnation: u64) -> Self {
        Self {
            term: 0,
            vote: None,
            record: None,
            log: Vec::new(),
            applied: 0,
            data: BTreeMap::new(),
            quarantined,
            incarnation,
        }
    }

    fn persist(&mut self, persist: &Persist) {
        self.term = persist.term;
        self.vote = persist.vote;
        if let Some(to) = persist.compact_to {
            self.log.retain(|entry| entry.index > to);
        }
        if let Some(from) = persist.truncate_from {
            self.log.retain(|entry| entry.index < from);
        }
        self.log.extend(persist.append.iter().cloned());
    }
}

#[derive(Clone)]
enum Mode {
    Down,
    /// The one-group server without a store.
    Refused,
    /// Between `Installed` and the adopted store's first incarnation: the inbox waits.
    Adopting,
    Up(Box<Raft>),
}

/// A process or a machine that does not run for a while.
#[derive(Clone, Debug)]
struct Frozen {
    since: u64,
    /// Whether its clock stands still with it, as a suspended machine's monotonic clock does,
    /// and not only its process, as a stopped one's.
    clock_stands: bool,
    missed: u64,
}

/// One outbound stream (`node.rs`, `Outbound`).
#[derive(Clone, Debug)]
struct Stream {
    term: Term,
    index: Index,
    last_term: Term,
    config: Configuration,
    data: BTreeMap<Index, String>,
    file: usize,
    furthest: usize,
    resends: u32,
    restarts: u32,
    serial: u64,
}

/// One inbound stream (`snapshot.rs`, `Stream`): its identity is the sender, the sender's
/// term, and the snapshot's last index and term.
#[derive(Clone, Debug)]
struct Assembling {
    identity: (u64, Term, Index, Term),
    files: Vec<Bytes>,
    config: Configuration,
    data: BTreeMap<Index, String>,
}

#[derive(Clone, Debug)]
enum Work {
    Message { from: u64, message: Message },
    Tick,
    Step(Input),
    Propose(Bytes),
}

#[derive(Clone, Debug)]
enum Event {
    Tick {
        server: u64,
        serial: u64,
    },
    Arrive {
        from: u64,
        to: u64,
        life: u64,
        message: Message,
    },
    /// The step's batch is durable: its messages and its trace follow.
    Durable {
        server: u64,
        life: u64,
        outputs: Vec<Output>,
    },
    Taken {
        server: u64,
        life: u64,
    },
    ChunkDue {
        server: u64,
        life: u64,
        to: u64,
        serial: u64,
    },
    Installed {
        server: u64,
        life: u64,
    },
    Adopted {
        server: u64,
        life: u64,
    },
    Restart {
        server: u64,
        lost: bool,
    },
}

#[derive(Clone)]
struct Server {
    mode: Mode,
    disk: Disk,
    /// Counts the process's starts and ends: what belongs to an earlier one is void.
    life: u64,
    ticks: u64,
    next_tick: u64,
    /// Voids a scheduled tick.
    serial: u64,
    period: u64,
    skew: i64,
    /// How long its clock has stood still.
    stood: u64,
    frozen: Option<Frozen>,
    /// The loop awaits the disk.
    busy: bool,
    inbox: VecDeque<Work>,
    /// Commands proposed here, by index, with the term they were proposed in.
    pending: BTreeMap<Index, Term>,
    streams: BTreeMap<u64, Stream>,
    stream_acks: BTreeSet<u64>,
    assembling: Option<Assembling>,
    /// How far its commits were compared with everyone's.
    noted: Index,
}

/// The first frame of a kind on a link arrives this much later.
#[derive(Clone, Debug)]
struct Late {
    from: u64,
    to: u64,
    kind: &'static str,
    extra: u64,
}

#[derive(Clone, Debug)]
struct Office {
    server: u64,
    until: Option<u64>,
    /// The server's tick count when it took office.
    ticks: u64,
}

#[derive(Clone, Debug)]
struct Committed {
    entry: Entry,
    server: u64,
    at: u64,
}

/// A client that was answered `Done`.
#[derive(Clone, Debug)]
struct Told {
    at: u64,
    server: u64,
    index: Index,
    term: Term,
    value: String,
}

/// What the runs are asked about, kept as it happens.
#[derive(Clone, Debug, Default)]
struct Facts {
    /// The first entry committed at each index.
    committed: BTreeMap<Index, Committed>,
    /// The first other entry committed there.
    twice: BTreeMap<Index, Committed>,
    offices: Vec<Office>,
    told: Vec<Told>,
    /// The last success each link carried, as the term and the match it names.
    acked: BTreeMap<(u64, u64), (Term, Index)>,
    /// When each AppendEntries left, by its stamp.
    asked: BTreeMap<u64, u64>,
    /// The last answer a leader took that echoed its request: when it arrived, and when the
    /// request had left.
    heard: BTreeMap<u64, (u64, u64)>,
    reads_served: u64,
    reads_dropped: u64,
    /// Streams offered to a live server that would need them: not modelled, so never asked.
    unmodelled: u64,
    /// How often a server outside its own latest configuration stood for election, and won.
    left_stood: u64,
    left_led: u64,
}

#[derive(Clone)]
struct World {
    plan: Plan,
    now: u64,
    order: u64,
    queue: BTreeMap<(u64, u64), Event>,
    servers: BTreeMap<u64, Server>,
    /// The links that take no frame, by direction. A frame already on its way arrives.
    cut: BTreeSet<(u64, u64)>,
    /// When the last frame on each link arrives: a link keeps its order, as a connection does.
    last: BTreeMap<(u64, u64), u64>,
    late: Vec<Late>,
    dice: Dice,
    trace: Vec<(u64, u64, TraceEvent)>,
    story: Option<Vec<(u64, String)>>,
    facts: Facts,
}

/// SplitMix64: unrelated to the xorshift the cores draw their timeouts from.
#[derive(Clone, Debug)]
struct Dice(u64);

impl Dice {
    fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.draw() % bound
    }
}

impl World {
    fn new(plan: Plan) -> Self {
        let mut world = Self {
            now: 0,
            order: 0,
            queue: BTreeMap::new(),
            servers: BTreeMap::new(),
            cut: BTreeSet::new(),
            last: BTreeMap::new(),
            late: Vec::new(),
            dice: Dice(plan.seed),
            trace: Vec::new(),
            story: None,
            facts: Facts::default(),
            plan,
        };
        let ids: Vec<u64> = world
            .plan
            .voters
            .iter()
            .chain(&world.plan.spares)
            .copied()
            .collect();
        for id in ids {
            let phase = world.plan.phases.get(&id).copied().unwrap_or(0);
            world.servers.insert(
                id,
                Server {
                    mode: Mode::Down,
                    disk: Disk::empty(false, 1),
                    life: 0,
                    ticks: 0,
                    next_tick: 0,
                    serial: 0,
                    period: world.plan.periods.get(&id).copied().unwrap_or(TICK),
                    skew: world.plan.skews.get(&id).copied().unwrap_or(0),
                    stood: 0,
                    frozen: None,
                    busy: false,
                    inbox: VecDeque::new(),
                    pending: BTreeMap::new(),
                    streams: BTreeMap::new(),
                    stream_acks: BTreeSet::new(),
                    assembling: None,
                    noted: 0,
                },
            );
            world.up(id, phase + TICK);
        }
        world
    }

    fn server(&mut self, id: u64) -> &mut Server {
        self.servers.get_mut(&id).expect("a server")
    }

    fn core(&self, id: u64) -> Option<&Raft> {
        match &self.servers[&id].mode {
            Mode::Up(core) => Some(core),
            _ => None,
        }
    }

    fn leads(&self, id: u64) -> bool {
        self.core(id)
            .is_some_and(|core| core.role() == Role::Leader)
    }

    /// The leader of the highest term above `term`.
    fn leader_above(&self, term: Term) -> Option<u64> {
        self.servers
            .keys()
            .copied()
            .filter(|&id| self.leads(id))
            .filter_map(|id| self.core(id).map(|core| (core.term(), id)))
            .filter(|&(led, _)| led > term)
            .max()
            .map(|(_, id)| id)
    }

    fn at(&mut self, time: u64, event: Event) {
        self.order += 1;
        self.queue.insert((time, self.order), event);
    }

    /// Runs until `done`, or for `limit`; says whether `done` was reached.
    fn run_while(&mut self, limit: u64, mut done: impl FnMut(&World) -> bool) -> bool {
        let deadline = self.now + limit;
        loop {
            if done(self) {
                return true;
            }
            let next = self.queue.first_key_value().map(|(&(at, _), _)| at);
            if next.is_none_or(|at| at > deadline) {
                self.now = deadline;
                return false;
            }
            let ((at, _), event) = self.queue.pop_first().expect("an event");
            self.now = at;
            self.handle(event);
        }
    }

    fn run_for(&mut self, time: u64) {
        self.run_while(time, |_| false);
    }

    /// Ticks since `id` took the office it holds; check quorum looks at every tenth.
    fn leader_ticks(&self, id: u64) -> u64 {
        let office = self
            .facts
            .offices
            .iter()
            .rev()
            .find(|office| office.server == id && office.until.is_none());
        office.map_or(0, |office| self.servers[&id].ticks - office.ticks)
    }

    /// Runs through the next tick of `id` at which check quorum looks.
    fn run_to_check(&mut self, id: u64) {
        let next = (self.leader_ticks(id) / WINDOW + 1) * WINDOW;
        assert!(
            self.run_while(SECOND, |w| w.leader_ticks(id) >= next),
            "server {id} reaches its next check"
        );
    }

    /// Only servers of one group hear each other.
    fn partition(&mut self, groups: &[&[u64]]) {
        self.tell(|| format!("NETWORK: only {groups:?} hear each other"));
        self.cut.clear();
        for (at, one) in groups.iter().enumerate() {
            for (other_at, other) in groups.iter().enumerate() {
                if at == other_at {
                    continue;
                }
                for &a in *one {
                    for &b in *other {
                        self.cut.insert((a, b));
                    }
                }
            }
        }
    }

    /// Every link works but these, both ways.
    fn only_cut(&mut self, links: &[(u64, u64)]) {
        self.tell(|| format!("NETWORK: every link works but {links:?}"));
        self.cut.clear();
        for &(a, b) in links {
            self.cut.insert((a, b));
            self.cut.insert((b, a));
        }
    }

    /// A server's clock, in nanoseconds.
    fn clock(&self, id: u64) -> u64 {
        let server = &self.servers[&id];
        let standing = server
            .frozen
            .as_ref()
            .filter(|frozen| frozen.clock_stands)
            .map_or(0, |frozen| self.now - frozen.since);
        let ran = (self.now - server.stood - standing) * TICK / server.period;
        (EPOCH + ran * 1_000).saturating_add_signed(server.skew)
    }

    fn tell(&mut self, text: impl FnOnce() -> String) {
        if let Some(story) = &mut self.story {
            story.push((self.now, text()));
        }
    }

    fn trace(&mut self, node: u64, event: TraceEvent) {
        match &event {
            TraceEvent::RaftLeader { server, .. } => {
                let ticks = self.servers[server].ticks;
                self.facts.offices.push(Office {
                    server: *server,
                    until: None,
                    ticks,
                });
            }
            TraceEvent::RaftTerm { server, role, .. } if *role != "leader" => {
                self.leave_office(*server);
            }
            TraceEvent::RaftCommit { server, index, .. } => self.note_commit(*server, *index),
            _ => {}
        }
        if let Some(text) = described(&event) {
            self.tell(|| text);
        }
        self.trace.push((self.now, node, event));
    }

    fn leave_office(&mut self, id: u64) {
        let now = self.now;
        for office in &mut self.facts.offices {
            if office.server == id && office.until.is_none() {
                office.until = Some(now);
            }
        }
    }

    /// Compares what `id` just learned is committed with what was committed before.
    fn note_commit(&mut self, id: u64, through: Index) {
        let now = self.now;
        let server = self.server(id);
        let from = server.noted + 1;
        server.noted = server.noted.max(through);
        let entries: Vec<Entry> = match &server.mode {
            Mode::Up(core) => (from..=through)
                .filter_map(|index| core.entry(index).cloned())
                .collect(),
            _ => Vec::new(),
        };
        for entry in entries {
            let index = entry.index;
            let commit = Committed {
                entry,
                server: id,
                at: now,
            };
            match self.facts.committed.get(&index) {
                None => {
                    self.facts.committed.insert(index, commit);
                }
                Some(first) if first.entry != commit.entry => {
                    self.facts.twice.entry(index).or_insert(commit);
                }
                Some(_) => {}
            }
        }
    }

    // ---- the server around the core ----

    /// `node.rs`, `incarnation`, and `server.rs`, `restate`: a core over the disk, restated in
    /// the server's order.
    fn up(&mut self, id: u64, first_tick: u64) {
        let seed = self.dice.draw();
        let voters: Vec<ServerId> = self.plan.voters.iter().copied().map(ServerId).collect();
        let config = RaftConfig {
            variants: self.plan.variants,
            ..RaftConfig::default()
        };
        let disk = self.servers[&id].disk.clone();
        let (snap_index, snap_term) = disk.record.as_ref().map_or((0, 0), |r| (r.index, r.term));
        let log: Vec<Entry> = disk
            .log
            .iter()
            .filter(|entry| entry.index > snap_index)
            .cloned()
            .collect();
        let mut core = Raft::restore_compacted(
            ServerId(id),
            Configuration::of(&voters),
            config,
            seed,
            disk.term,
            disk.vote,
            snap_index,
            snap_term,
            disk.record.as_ref().map(|r| r.config.clone()),
            log,
            disk.quarantined,
        );
        core.step(Input::Applied(disk.applied));
        let mut events = vec![TraceEvent::RaftTruncate {
            server: id,
            range: GROUP,
            from_index: core.last_index() + 1,
        }];
        if let Some(record) = &disk.record {
            events.push(TraceEvent::RaftSnapshot {
                server: id,
                range: GROUP,
                last_index: record.index,
                last_term: record.term,
                taken: record.taken,
            });
        }
        if disk.quarantined {
            events.push(TraceEvent::RaftReseeded {
                server: id,
                range: GROUP,
            });
        }
        for entry in core.log() {
            events.push(TraceEvent::RaftAppend {
                server: id,
                range: GROUP,
                index: entry.index,
                entry_term: entry.term,
                hash: entry.payload.hash(),
            });
        }
        let ids = |set: &[ServerId]| -> Vec<u64> { set.iter().map(|s| s.0).collect() };
        let membership = core.membership();
        events.push(TraceEvent::RaftConfig {
            server: id,
            range: GROUP,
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
        events.push(TraceEvent::RaftRecovered {
            server: id,
            range: GROUP,
            term: core.term(),
            applied: disk.applied,
            last_index: core.last_index(),
            incarnation: disk.incarnation,
            state: match (disk.quarantined, snap_index) {
                (false, _) => RecoveredAs::Neither,
                (true, 0) => RecoveredAs::Refused,
                (true, _) => RecoveredAs::Quarantined,
            },
        });
        events.push(TraceEvent::RaftTerm {
            server: id,
            range: GROUP,
            term: core.term(),
            role: "follower",
            received: None,
        });
        self.tell(|| {
            format!(
                "s{id} runs: term {}, vote {:?}, log ends at {}, applied {}, quarantined {}",
                disk.term,
                disk.vote.map(|vote| vote.0),
                core.last_index(),
                disk.applied,
                disk.quarantined
            )
        });
        let story = self.story.take();
        for event in events {
            self.trace(id, event);
        }
        self.story = story;
        let server = self.server(id);
        server.mode = Mode::Up(Box::new(core));
        server.next_tick = first_tick;
        server.serial += 1;
        let serial = server.serial;
        self.at(first_tick, Event::Tick { server: id, serial });
    }

    fn crash(&mut self, id: u64) {
        self.trace(
            id,
            TraceEvent::NodeCrashed {
                node: NodeId::new(u32::try_from(id).expect("a small number")),
            },
        );
        self.leave_office(id);
        self.last.retain(|&(from, to), _| from != id && to != id);
        let server = self.server(id);
        server.mode = Mode::Down;
        server.life += 1;
        server.serial += 1;
        server.busy = false;
        server.frozen = None;
        server.inbox.clear();
        server.pending.clear();
        server.streams.clear();
        server.stream_acks.clear();
        server.assembling = None;
        server.noted = 0;
    }

    /// The process starts again: on its store, or on a store that lost state, which it refuses.
    fn restart(&mut self, id: u64, lost: bool) {
        self.server(id).life += 1;
        let next = self.now + TICK;
        if !lost {
            self.up(id, next);
            return;
        }
        self.trace(
            id,
            TraceEvent::RaftRefused {
                server: id,
                reason: "the store lost its state".to_owned(),
            },
        );
        self.trace(
            id,
            TraceEvent::RaftReplicaRefused {
                server: id,
                range: GROUP,
            },
        );
        self.server(id).disk = Disk::empty(false, 0);
        match self.plan.kind {
            Kind::OneGroup => self.server(id).mode = Mode::Refused,
            Kind::Node => {
                let incarnation = self.dice.draw().max(2);
                self.server(id).disk = Disk::empty(true, incarnation);
                self.up(id, next);
            }
        }
    }

    /// Stops the whole machine, or its process alone.
    fn freeze(&mut self, id: u64, clock_stands: bool) {
        self.tell(|| format!("s{id} STANDS STILL, its clock with it: {clock_stands}"));
        let now = self.now;
        let server = self.server(id);
        assert!(!server.busy && server.streams.is_empty(), "between steps");
        server.frozen = Some(Frozen {
            since: now,
            clock_stands,
            missed: 0,
        });
        if clock_stands {
            server.serial += 1;
        }
    }

    /// It runs again. A clock that stood still resumes the tick it was in; a clock that ran
    /// left every tick since due at once (`next_tick += tick`).
    fn thaw(&mut self, id: u64) {
        self.tell(|| format!("s{id} RUNS AGAIN"));
        let now = self.now;
        let server = self.server(id);
        let frozen = server.frozen.take().expect("a server that stands still");
        if frozen.clock_stands {
            let slept = now - frozen.since;
            server.stood += slept;
            server.next_tick += slept;
            server.serial += 1;
            let (next, serial) = (server.next_tick, server.serial);
            self.at(next, Event::Tick { server: id, serial });
        } else {
            for _ in 0..frozen.missed {
                server.inbox.push_front(Work::Tick);
            }
        }
        self.pump(id);
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Tick { server: id, serial } => {
                let server = self.server(id);
                if server.serial != serial {
                    return;
                }
                match &mut server.frozen {
                    Some(frozen) => frozen.missed += 1,
                    None => server.inbox.push_back(Work::Tick),
                }
                server.next_tick += server.period;
                let next = server.next_tick;
                self.at(next, Event::Tick { server: id, serial });
                self.pump(id);
            }
            Event::Arrive {
                from,
                to,
                life,
                message,
            } => {
                let server = self.server(to);
                if server.life != life || matches!(server.mode, Mode::Down) {
                    return;
                }
                server.inbox.push_back(Work::Message { from, message });
                self.pump(to);
            }
            Event::Durable {
                server: id,
                life,
                outputs,
            } => {
                let server = self.server(id);
                if server.life != life {
                    return;
                }
                server.busy = false;
                self.execute(id, outputs);
                self.pump(id);
            }
            Event::Taken { server: id, life } => self.taken(id, life),
            Event::ChunkDue {
                server: id,
                life,
                to,
                serial,
            } => {
                let server = self.server(id);
                if server.life != life {
                    return;
                }
                let Some(stream) = server.streams.get_mut(&to) else {
                    return;
                };
                if stream.serial != serial {
                    return;
                }
                stream.resends += 1;
                if stream.resends > CHUNK_RESENDS {
                    server.streams.remove(&to);
                    self.input(
                        id,
                        Input::SnapshotFailed {
                            to: ServerId(to),
                            retake: false,
                        },
                    );
                } else {
                    self.send_chunk(id, to);
                }
            }
            Event::Installed { server: id, life } => self.installed(id, life),
            Event::Adopted { server: id, life } => {
                if self.server(id).life != life {
                    return;
                }
                self.trace(id, TraceEvent::RaftAdopted { server: id });
                let next = self.now + TICK;
                self.up(id, next);
                self.pump(id);
            }
            Event::Restart { server: id, lost } => self.restart(id, lost),
        }
    }

    /// The loop of one server: one thing at a time, and none while the disk works.
    fn pump(&mut self, id: u64) {
        loop {
            let server = self.server(id);
            if server.busy
                || server.frozen.is_some()
                || matches!(server.mode, Mode::Down | Mode::Adopting)
            {
                return;
            }
            let Some(work) = server.inbox.pop_front() else {
                return;
            };
            match work {
                Work::Tick => self.ticked(id),
                Work::Step(input) => self.step(id, input),
                Work::Propose(command) => {
                    if let Mode::Up(core) = &server.mode
                        && core.role() == Role::Leader
                    {
                        server.pending.insert(core.last_index() + 1, core.term());
                    }
                    self.step(id, Input::Propose(command));
                }
                Work::Message { from, message } => self.heard(id, from, message),
            }
        }
    }

    fn input(&mut self, id: u64, input: Input) {
        self.server(id).inbox.push_back(Work::Step(input));
        self.pump(id);
    }

    /// A client asks `id` to write `value`.
    fn propose(&mut self, id: u64, value: &str) {
        self.tell(|| format!("a client asks s{id} to write {value:?}"));
        let command = Command::Put {
            key: Bytes::from_static(KEY),
            value: Bytes::copy_from_slice(value.as_bytes()),
        };
        self.server(id)
            .inbox
            .push_back(Work::Propose(command.encode()));
        self.pump(id);
    }

    /// `node.rs`, the `raft` loop: the re-seed progress since the last tick, then the tick.
    fn ticked(&mut self, id: u64) {
        let server = self.server(id);
        server.ticks += 1;
        for to in std::mem::take(&mut server.stream_acks) {
            self.step(id, Input::SnapshotAcked { to: ServerId(to) });
        }
        let led = self.leads(id);
        self.step(id, Input::Tick);
        if led && self.leads(id) && self.leader_ticks(id).is_multiple_of(WINDOW) {
            self.tell(|| format!("s{id} passes check quorum"));
        }
    }

    fn step(&mut self, id: u64, input: Input) {
        let disk = self.plan.disk;
        let server = self.server(id);
        let Mode::Up(core) = &mut server.mode else {
            return;
        };
        let was = core.role();
        let outputs = core.step(input);
        let is = core.role();
        let left_out = is != was && !core.membership().is_voter(core.id());
        let stood = left_out && matches!(is, Role::PreCandidate | Role::Candidate);
        let led = left_out && is == Role::Leader;
        let durable = outputs
            .iter()
            .any(|output| matches!(output, Output::Persist(_)));
        let life = server.life;
        if durable && disk > 0 {
            server.busy = true;
        }
        self.facts.left_stood += u64::from(stood);
        self.facts.left_led += u64::from(led);
        if durable && disk > 0 {
            self.at(
                self.now + disk,
                Event::Durable {
                    server: id,
                    life,
                    outputs,
                },
            );
        } else {
            self.execute(id, outputs);
        }
    }

    /// `node.rs`, `execute`: the outputs in order, the persist first.
    fn execute(&mut self, id: u64, outputs: Vec<Output>) {
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    let server = self.server(id);
                    server.disk.persist(&persist);
                    if let Some(from) = persist.truncate_from {
                        server.pending.retain(|&index, _| index < from);
                    }
                }
                Output::Send { to, message } => {
                    let incarnation = self.servers[&id].disk.incarnation;
                    self.send(id, to.0, message, incarnation);
                }
                Output::Apply { through } => self.apply(id, through),
                Output::Rejected { .. } => {}
                Output::ReadReady { .. } => self.facts.reads_served += 1,
                Output::ReadDropped { .. } => self.facts.reads_dropped += 1,
                Output::Trace(event) => self.trace(id, event),
                Output::Snapshot(SnapshotAction::Take) => {
                    let life = self.servers[&id].life;
                    let at = self.now + self.plan.take;
                    self.at(at, Event::Taken { server: id, life });
                }
                Output::Snapshot(SnapshotAction::Record) => {
                    unreachable!("no log here outgrows the threshold")
                }
                Output::Snapshot(SnapshotAction::Install { to, index, term }) => {
                    self.open_stream(id, to.0, index, term);
                }
            }
        }
    }

    /// `node.rs`, `spawn_apply`: each entry once and in order. The client of a command
    /// proposed here is answered if the entry is still of the term it was proposed in.
    fn apply(&mut self, id: u64, through: Index) {
        while self.servers[&id].disk.applied < through {
            let index = self.servers[&id].disk.applied + 1;
            let entry = self
                .core(id)
                .and_then(|core| core.entry(index).cloned())
                .expect("a committed entry is in the log");
            let now = self.now;
            let server = self.server(id);
            server.disk.applied = index;
            let waited = server.pending.remove(&index);
            server
                .inbox
                .push_back(Work::Step(Input::Applied(entry.index)));
            let value = written(&entry);
            if let Some(value) = &value {
                server.disk.data.insert(index, value.clone());
            }
            let (key, effect) = match &value {
                Some(_) => (Some(Bytes::from_static(KEY)), ApplyEffect::Applied),
                None => (None, ApplyEffect::None),
            };
            self.trace(
                id,
                TraceEvent::RaftApply {
                    server: id,
                    range: GROUP,
                    index,
                    entry_term: entry.term,
                    hash: entry.payload.hash(),
                    key,
                    effect,
                },
            );
            if waited == Some(entry.term)
                && let Some(value) = value
            {
                self.tell(|| format!("s{id} ANSWERS the client that wrote {value:?}: done"));
                self.facts.told.push(Told {
                    at: now,
                    server: id,
                    index,
                    term: entry.term,
                    value,
                });
            }
        }
    }

    /// `node.rs`, `send_message`: the stamps and the incarnation go on here.
    fn send(&mut self, from: u64, to: u64, mut message: Message, incarnation: u64) {
        let clock = self.clock(from);
        match &mut message {
            Message::AppendEntries { sent, .. } => {
                *sent = clock;
                self.facts.asked.insert(clock, self.now);
            }
            Message::AppendEntriesResponse {
                local,
                incarnation: mine,
                ..
            } => {
                *local = clock;
                *mine = incarnation;
            }
            Message::InstallSnapshotResponse {
                incarnation: mine, ..
            } => *mine = incarnation,
            _ => {}
        }
        if let Message::AppendEntriesResponse {
            success: true,
            term,
            match_index,
            ..
        } = &message
        {
            self.facts.acked.insert((from, to), (*term, *match_index));
        }
        if self.cut.contains(&(from, to)) {
            self.tell(|| format!("s{from} -> s{to} is cut: {}", line(&message)));
            return;
        }
        let kind = message.kind();
        let slow = self
            .late
            .iter()
            .position(|late| (late.from, late.to, late.kind) == (from, to, kind));
        let extra = slow.map_or(0, |at| self.late.remove(at).extra);
        let earliest = self.last.get(&(from, to)).copied().unwrap_or(0);
        let delay = match self.plan.far {
            Some((id, delay)) if id == from || id == to => delay,
            _ => self.plan.delay,
        };
        let arrives = (self.now + delay + extra).max(earliest);
        self.last.insert((from, to), arrives);
        let life = self.servers[&to].life;
        self.at(
            arrives,
            Event::Arrive {
                from,
                to,
                life,
                message,
            },
        );
    }

    fn heard(&mut self, id: u64, from: u64, message: Message) {
        self.tell(|| format!("s{id} hears s{from}: {}", line(&message)));
        if matches!(self.servers[&id].mode, Mode::Refused) {
            self.refused(id, from, message);
            return;
        }
        match message {
            Message::InstallSnapshot {
                term,
                last_index,
                last_term,
                ..
            } => {
                // `snapshot_task`: an older leader's stream is left to time out, and one that
                // brings nothing new is answered as installed.
                let disk = &self.servers[&id].disk;
                if term < disk.term {
                    return;
                }
                if disk.applied < last_index {
                    self.facts.unmodelled += 1;
                    return;
                }
                let answer = snapshot::installed(disk.term, (last_index, last_term));
                let incarnation = disk.incarnation;
                self.send(id, from, answer, incarnation);
            }
            Message::InstallSnapshotResponse {
                last_index,
                last_term,
                file,
                status,
                incarnation,
                ..
            } => self.answered(
                id,
                from,
                (last_index, last_term),
                &file,
                status,
                incarnation,
            ),
            message => {
                let now = self.now;
                if let Message::AppendEntriesResponse { echo, term, .. } = &message
                    && self
                        .core(id)
                        .is_some_and(|c| c.role() == Role::Leader && c.term() == *term)
                    && let Some(&asked) = self.facts.asked.get(echo)
                {
                    self.facts.heard.insert(id, (now, asked));
                }
                let clock = self.clock(id);
                self.step(
                    id,
                    Input::Message {
                        from: ServerId(from),
                        message,
                        now: clock,
                    },
                );
            }
        }
    }

    /// `node.rs`, `reseed`: what a one-group server without a store answers.
    fn refused(&mut self, id: u64, from: u64, message: Message) {
        match message {
            Message::AppendEntries {
                term, prev_index, ..
            } => {
                let answer = Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: true,
                    reseeded: true,
                };
                self.send(id, from, answer, 0);
            }
            Message::InstallSnapshot {
                term,
                last_index,
                last_term,
                file,
                total,
                done,
                ..
            } => self.chunk(id, (from, term, last_index, last_term), &file, total, done),
            _ => {}
        }
    }

    /// `snapshot.rs`, `Assembler::on_chunk`: a chunk of another identity starts the staging
    /// over, whatever its term.
    fn chunk(
        &mut self,
        id: u64,
        identity: (u64, Term, Index, Term),
        file: &Bytes,
        total: u64,
        done: bool,
    ) {
        let (from, term, index, last_term) = identity;
        let (config, data) = self.servers[&from]
            .streams
            .get(&id)
            .map(|stream| (stream.config.clone(), stream.data.clone()))
            .unwrap_or_default();
        let finish = self.now + self.plan.finish;
        let server = self.server(id);
        if server
            .assembling
            .as_ref()
            .is_none_or(|stream| stream.identity != identity)
        {
            server.assembling = Some(Assembling {
                identity,
                files: Vec::new(),
                config,
                data,
            });
        }
        let stream = server.assembling.as_mut().expect("a stream");
        let taken = !stream.files.contains(file);
        if taken {
            stream.files.push(file.clone());
        }
        if done && taken {
            if stream.files.len() == FILES.len() {
                server.busy = true;
                let life = server.life;
                self.at(finish, Event::Installed { server: id, life });
            } else {
                // `verify`: the manifest names files this stream never brought.
                server.assembling = None;
                self.send(id, from, snapshot::start_over(term, (index, last_term)), 0);
            }
            return;
        }
        let last = stream.files.last().cloned().unwrap_or_default();
        let answer = snapshot::ack(term, (index, last_term), last, total);
        self.send(id, from, answer, 0);
    }

    /// `node.rs`, `reseed`, at `Feed::Staged`: the repaired store, the answer, the adoption.
    fn installed(&mut self, id: u64, life: u64) {
        let incarnation = self.dice.draw().max(2);
        let adopted = self.now + self.plan.adopt;
        let server = self.server(id);
        if server.life != life {
            return;
        }
        let stream = server.assembling.take().expect("a staged stream");
        let (from, term, index, last_term) = stream.identity;
        server.disk = Disk {
            term,
            record: Some(Record {
                index,
                term: last_term,
                config: stream.config,
                taken: false,
                data: stream.data.clone(),
            }),
            applied: index,
            data: stream.data,
            ..Disk::empty(true, incarnation)
        };
        server.busy = false;
        server.mode = Mode::Adopting;
        self.trace(
            id,
            TraceEvent::RaftSnapshot {
                server: id,
                range: GROUP,
                last_index: index,
                last_term,
                taken: false,
            },
        );
        self.send(
            id,
            from,
            snapshot::installed(term, (index, last_term)),
            incarnation,
        );
        self.at(adopted, Event::Adopted { server: id, life });
    }

    /// `node.rs`, `spawn_apply`, at `Job::Take`: the record and the checkpoint at the applied
    /// index.
    fn taken(&mut self, id: u64, life: u64) {
        let server = self.server(id);
        if server.life != life {
            return;
        }
        let index = server.disk.applied;
        let Mode::Up(core) = &server.mode else {
            return;
        };
        let term = core.term_at(index).expect("the applied entry's term");
        let config = core.applied_membership();
        server.disk.record = Some(Record {
            index,
            term,
            config,
            taken: true,
            data: server.disk.data.clone(),
        });
        self.trace(
            id,
            TraceEvent::RaftSnapshot {
                server: id,
                range: GROUP,
                last_index: index,
                last_term: term,
                taken: true,
            },
        );
        self.input(id, Input::SnapshotTaken { index, term });
    }

    /// `node.rs`, `start_stream`.
    fn open_stream(&mut self, id: u64, to: u64, index: Index, last_term: Term) {
        let server = self.server(id);
        if server.streams.contains_key(&to) {
            return;
        }
        let term = server.disk.term;
        let version = server
            .disk
            .record
            .as_ref()
            .filter(|record| record.taken && record.index == index);
        let Some((config, data)) =
            version.map(|record| (record.config.clone(), record.data.clone()))
        else {
            server.inbox.push_back(Work::Step(Input::SnapshotFailed {
                to: ServerId(to),
                retake: true,
            }));
            return;
        };
        server.streams.insert(
            to,
            Stream {
                term,
                index,
                last_term,
                config,
                data,
                file: 0,
                furthest: 0,
                resends: 0,
                restarts: 0,
                serial: 0,
            },
        );
        self.send_chunk(id, to);
    }

    fn send_chunk(&mut self, id: u64, to: u64) {
        let due = self.now + CHUNK_TIMEOUT;
        let server = self.server(id);
        let life = server.life;
        let stream = server.streams.get_mut(&to).expect("a stream");
        stream.serial += 1;
        let serial = stream.serial;
        let at = stream.file.min(FILES.len() - 1);
        let (name, total) = FILES[at];
        let message = Message::InstallSnapshot {
            term: stream.term,
            last_index: stream.index,
            last_term: stream.last_term,
            file: Bytes::from_static(name.as_bytes()),
            offset: 0,
            total,
            done: at + 1 == FILES.len(),
            data: Bytes::from(vec![0u8; total as usize]),
        };
        self.send(id, to, message, 0);
        self.at(
            due,
            Event::ChunkDue {
                server: id,
                life,
                to,
                serial,
            },
        );
    }

    /// `node.rs`, `snapshot_task`, at `Snap::Ack`.
    fn answered(
        &mut self,
        id: u64,
        from: u64,
        snapshot: (Index, Term),
        file: &Bytes,
        status: SnapshotStatus,
        incarnation: u64,
    ) {
        let to = ServerId(from);
        let server = self.server(id);
        let Some(stream) = server.streams.get_mut(&from) else {
            return;
        };
        if (stream.index, stream.last_term) != snapshot {
            return;
        }
        match status {
            SnapshotStatus::Installed => {
                server.streams.remove(&from);
                self.input(
                    id,
                    Input::SnapshotInstalled {
                        to,
                        index: snapshot.0,
                        incarnation,
                    },
                );
            }
            SnapshotStatus::Restart => {
                stream.restarts += 1;
                if stream.restarts > STREAM_RESTARTS {
                    server.streams.remove(&from);
                    self.input(id, Input::SnapshotFailed { to, retake: true });
                } else {
                    stream.file = 0;
                    stream.resends = 0;
                    self.send_chunk(id, from);
                }
            }
            SnapshotStatus::More => {
                let reached = FILES
                    .iter()
                    .position(|(name, _)| name.as_bytes() == &file[..])
                    .map_or(0, |at| at + 1);
                stream.file = reached;
                stream.resends = 0;
                if reached > stream.furthest {
                    stream.furthest = reached;
                    server.stream_acks.insert(from);
                }
                if reached < FILES.len() {
                    self.send_chunk(id, from);
                }
            }
            SnapshotStatus::Waiting | SnapshotStatus::Overlaps => {}
        }
    }

    // ---- what a run shows ----

    /// Every check of the group over the trace so far, printed; the names of those that fail.
    fn checks(&self, title: &str) -> Vec<(&'static str, String)> {
        println!("  checks, {title}:");
        let mut failed = Vec::new();
        for (name, verdict) in self.verdicts() {
            match verdict {
                Ok(()) => println!("    {name:<26} holds"),
                Err(why) => {
                    println!("    {name:<26} FAILS: {why}");
                    failed.push((name, why));
                }
            }
        }
        failed
    }

    /// What each check says of the trace so far.
    fn verdicts(&self) -> [(&'static str, Result<(), String>); 8] {
        let events: Vec<Traced<'_>> = self
            .trace
            .iter()
            .map(|(_, node, event)| Traced::new(Some(*node), event))
            .collect();
        let voters = self.plan.voters.len();
        let mut membership = Checker::for_membership(voters, WINDOW);
        membership.extend(events.iter().copied());
        [
            (
                "election_safety",
                invariants::election_safety(events.iter().copied()),
            ),
            (
                "log_matching",
                invariants::log_matching(events.iter().copied()),
            ),
            (
                "leader_completeness",
                invariants::leader_completeness(events.iter().copied()),
            ),
            (
                "commit_by_current_term",
                invariants::commit_by_current_term(events.iter().copied()),
            ),
            (
                "committed_never_truncated",
                invariants::committed_never_truncated(events.iter().copied()),
            ),
            (
                "state_machine_safety",
                invariants::state_machine_safety(events.iter().copied()),
            ),
            (
                "commit_majority",
                invariants::commit_majority(events.iter().copied(), voters),
            ),
            ("Checker::for_membership", membership.verdict()),
        ]
    }

    /// The checks that fail for another reason than a re-seeded follower counted too early.
    /// The leader as built does that whenever it commits through one, and `commit_majority`
    /// says so, whether or not the run has a deposed leader to make it harmful.
    fn harmed(&self) -> Vec<(&'static str, String)> {
        self.verdicts()
            .into_iter()
            .filter_map(|(name, verdict)| verdict.err().map(|why| (name, why)))
            .filter(|(_, why)| !why.starts_with("commit majority"))
            .collect()
    }

    /// The first moment the group's whole checker objects, and what it says.
    fn first_violation(&self) -> Option<(u64, String)> {
        let mut checker = Checker::for_membership(self.plan.voters.len(), WINDOW);
        for (at, node, event) in &self.trace {
            checker.push(Traced::new(Some(*node), event));
            if let Err(why) = checker.verdict() {
                return Some((*at, why));
            }
        }
        None
    }

    fn print_story(&self, zero: u64) {
        for (at, text) in self.story.iter().flatten() {
            println!("  {} {text}", when(*at, zero));
        }
    }

    /// What clients were told is done and `id`'s data does not have.
    fn broken_promises(&self, id: u64) -> Vec<String> {
        let data = &self.servers[&id].disk.data;
        let held: BTreeSet<&String> = data.values().collect();
        self.facts
            .told
            .iter()
            .filter(|told| !held.contains(&told.value))
            .map(|told| {
                format!(
                    "{:?}, answered by s{} at index {} of term {}",
                    told.value, told.server, told.index, told.term
                )
            })
            .collect()
    }

    /// The indices at which two servers' data differ, both having applied them.
    fn diverged(&self) -> usize {
        let mut wrote: BTreeMap<Index, BTreeSet<&String>> = BTreeMap::new();
        for server in self.servers.values() {
            for (index, value) in &server.disk.data {
                wrote.entry(*index).or_default().insert(value);
            }
        }
        wrote.values().filter(|values| values.len() > 1).count()
    }

    /// The two entries of the lowest index committed twice, on one line.
    fn double(&self, zero: u64) -> String {
        let (index, second) = self.facts.twice.first_key_value().expect("two commits");
        let first = &self.facts.committed[index];
        let side = |commit: &Committed| {
            format!(
                "{} of term {} by s{} at {}",
                written(&commit.entry).unwrap_or_else(|| kind_of(&commit.entry).to_owned()),
                commit.entry.term,
                commit.server,
                when(commit.at, zero)
            )
        };
        format!("index {index}: {}; {}", side(first), side(second))
    }
}

fn kind_of(entry: &Entry) -> &'static str {
    match entry.payload {
        Payload::Noop => "a no-op",
        Payload::Command(_) => "a command",
        Payload::Config(_) => "a configuration",
    }
}

/// The value a client's command writes.
fn written(entry: &Entry) -> Option<String> {
    let Payload::Command(bytes) = &entry.payload else {
        return None;
    };
    match Command::decode(bytes.clone()) {
        Ok(Command::Put { value, .. }) => Some(String::from_utf8_lossy(&value).into_owned()),
        _ => None,
    }
}

fn when(at: u64, zero: u64) -> String {
    let ms = (at as f64 - zero as f64) / 1_000.0;
    format!("{ms:>8.1} ms ({:>5.2} ticks)", ms / 10.0)
}

fn line(message: &Message) -> String {
    match message {
        Message::AppendEntries {
            term,
            prev_index,
            entries,
            commit,
            ..
        } => {
            let carried: Vec<String> = entries
                .iter()
                .map(|entry| format!("{}@{}", entry.index, entry.term))
                .collect();
            format!(
                "append, term {term}, after {prev_index}, entries [{}], commit {commit}",
                carried.join(" ")
            )
        }
        Message::AppendEntriesResponse {
            term,
            success,
            prev_index,
            match_index,
            hint,
            echo,
            incarnation,
            refused,
            ..
        } => {
            let store = match incarnation {
                0 => "no store",
                1 => "first store",
                _ => "a re-seeded store",
            };
            format!(
                "answer, term {term}, {}, after {prev_index}, match {match_index}, hint {hint}, \
                 echo {}, {store}{}",
                if *success { "stored" } else { "rejected" },
                if *echo == 0 { "0" } else { "set" },
                if *refused { ", REFUSED" } else { "" }
            )
        }
        Message::InstallSnapshot {
            term, file, done, ..
        } => format!(
            "chunk {}, term {term}{}",
            String::from_utf8_lossy(file),
            if *done { ", the last" } else { "" }
        ),
        Message::InstallSnapshotResponse { term, status, .. } => {
            format!("chunk answer, term {term}, {}", status.name())
        }
        Message::PreVoteResponse { term, granted } => {
            format!("pre-vote answer, term {term}, granted {granted}")
        }
        Message::RequestVoteResponse { term, granted } => {
            format!("vote answer, term {term}, granted {granted}")
        }
        other => format!("{}, term {}", other.kind(), other.term()),
    }
}

fn described(event: &TraceEvent) -> Option<String> {
    Some(match event {
        TraceEvent::NodeCrashed { node } => format!("s{} CRASHES", node.get()),
        TraceEvent::RaftRefused { server, .. } => {
            format!("s{server} STARTS on a store that lost its state, and refuses it")
        }
        TraceEvent::RaftAdopted { server } => format!("s{server} adopts the installed store"),
        TraceEvent::RaftTerm {
            server, term, role, ..
        } => format!("s{server} is {role} in term {term}"),
        TraceEvent::RaftVote {
            server,
            term,
            candidate,
            granted,
            pre,
            ..
        } => format!(
            "s{server} {} s{candidate} a {} for term {term}",
            if *granted { "GRANTS" } else { "refuses" },
            if *pre { "pre-vote" } else { "vote" }
        ),
        TraceEvent::RaftLeader { server, term, .. } => format!("s{server} LEADS term {term}"),
        TraceEvent::RaftAppend {
            server,
            index,
            entry_term,
            ..
        } => format!("s{server} stores entry {index} of term {entry_term}"),
        TraceEvent::RaftTruncate {
            server, from_index, ..
        } => format!("s{server} TRUNCATES its log from {from_index}"),
        TraceEvent::RaftCommit {
            server,
            term,
            index,
            ..
        } => format!("s{server} COMMITS through {index} in term {term}"),
        TraceEvent::RaftApply {
            server,
            index,
            entry_term,
            ..
        } => format!("s{server} applies entry {index} of term {entry_term}"),
        TraceEvent::RaftSnapshot {
            server,
            last_index,
            taken,
            ..
        } => format!(
            "s{server} {} a snapshot at {last_index}",
            if *taken { "takes" } else { "installs" }
        ),
        TraceEvent::RaftCompacted {
            server, through, ..
        } => format!("s{server} compacts its log through {through}"),
        TraceEvent::RaftProgressReset {
            server, follower, ..
        } => format!("s{server} forgets what it knew of s{follower}'s log"),
        TraceEvent::RaftFenced {
            server,
            follower,
            index,
            ..
        } => format!("s{server} FENCES s{follower}, whose store was lost, with entry {index}"),
        TraceEvent::RaftQuorumLost {
            server,
            term,
            uncounted,
            ..
        } => format!(
            "s{server} LOSES ITS QUORUM in term {term}; refused answers it did not count: \
             {uncounted:?}"
        ),
        TraceEvent::RaftConfig {
            server,
            index,
            old,
            new,
            joint,
            ..
        } => {
            if *joint {
                format!("s{server} is in the joint configuration {old:?}, {new:?} of entry {index}")
            } else {
                format!("s{server} is in the configuration {old:?} of entry {index}")
            }
        }
        TraceEvent::RaftTransfer { server, to, .. } => {
            format!("s{server} hands its leadership to s{to}")
        }
        TraceEvent::RaftReadsConfirmable {
            server,
            confirmable,
            ..
        } => format!("s{server} can confirm a read: {confirmable}"),
        TraceEvent::RaftReadRefused { server, .. } => format!("s{server} refuses a read"),
        _ => return None,
    })
}

// ---- the schedule ----

/// How the new leader comes to office.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    /// Its election timer and a pre-vote, once the old leader has been silent.
    Silence,
    /// The old leader hands its office over (`TimeoutNow`), and hears nothing back.
    Transfer,
}

/// Which links work from the loss on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Links {
    /// The old leader and the voter hear each other, and nobody hears the new leader.
    OldSide,
    /// All but the one between the two leaders.
    Race,
    /// All.
    Healed,
}

/// One run of the issue's schedule.
#[derive(Clone, Debug)]
struct Shot {
    plan: Plan,
    way: Way,
    /// How long after a check of the old leader's quorum it is cut off.
    after: u64,
    /// How much later server 2's answers from that check on arrive.
    late: u64,
    /// The links once the voter is back.
    links: Links,
    /// How much longer than usual server 1 leads undisturbed first.
    steady: u64,
}

/// Who plays what: the old leader is server 1.
#[derive(Clone, Copy, Debug)]
struct Cast {
    new: u64,
    voter: u64,
    /// When the old leader was cut off.
    cut: u64,
    elected: u64,
}

impl Shot {
    fn new(plan: Plan) -> Self {
        let after = 2 * plan.delay + 100;
        Self {
            plan,
            way: Way::Silence,
            after,
            late: 0,
            links: Links::OldSide,
            steady: 0,
        }
    }

    /// The timers that suit the schedule best: the followers' ticks fall right after the old
    /// leader's heartbeat reaches them, and the cut right after its answers to the heartbeat
    /// it sent at a check.
    fn suited(mut self, seed: u64) -> Self {
        let tick = (self.plan.delay + 100) % TICK;
        self.plan.seed = seed;
        for id in [2, 3, 4, 5] {
            self.plan.phases.insert(id, tick);
        }
        self.after = 2 * self.plan.delay + 100;
        self
    }

    /// Everything drawn: the timeouts, the timers against each other, the moment of the cut.
    fn drawn(mut self, sample: u64) -> Self {
        let mut dice = Dice(sample);
        self.plan.seed = dice.draw();
        for id in [2, 3, 4, 5] {
            self.plan.phases.insert(id, dice.below(TICK));
        }
        self.after = 2 * self.plan.delay + 1 + dice.below(WINDOW * TICK);
        self
    }

    /// Up to the moment the voter's acknowledgement of the new leader's entry 2 has left.
    /// Server 1 is in office in term 1 with an entry 2 of its own that nobody got.
    fn depose(&self, told: bool) -> Option<(World, Cast)> {
        let mut world = settled(self.plan.clone());
        world.run_for(self.steady);
        world.run_to_check(1);
        if told {
            world.story = Some(Vec::new());
        }
        if self.late > 0 {
            world.late.push(Late {
                from: 2,
                to: 1,
                kind: "append-entries-response",
                extra: self.late,
            });
        }
        world.run_for(self.after);
        if self.way == Way::Transfer {
            // The hand-over is on its way when the cut comes, and arrives; the vote request that
            // would tell server 1 is sent after the cut.
            world.input(1, Input::Transfer(ServerId(2)));
        }
        let cut = world.now;
        world.partition(&[&[1], &[2, 3]]);
        world.propose(1, "from server 1");
        if !world.run_while(2 * SECOND, |w| w.leader_above(1).is_some()) {
            return None;
        }
        let new = world.leader_above(1).expect("a new leader");
        let voter = 5 - new;
        let elected = world.now;
        let acked = world.run_while(SECOND, |w| {
            w.facts
                .acked
                .get(&(voter, new))
                .is_some_and(|&(term, index)| term > 1 && index >= 2)
        });
        acked.then_some((
            world,
            Cast {
                new,
                voter,
                cut,
                elected,
            },
        ))
    }

    /// The voter loses its store now, is back `down` later and hears server 1. The world at
    /// the second commit, if there is one before server 1 leaves office.
    fn lose(&self, world: World, cast: Cast, down: u64) -> Option<World> {
        let world = self.after_the_loss(world, cast, down);
        (!world.facts.twice.is_empty()).then_some(world)
    }

    /// The same, and the world at the second commit or at the end of server 1's office.
    fn after_the_loss(&self, mut world: World, cast: Cast, down: u64) -> World {
        match self.links {
            Links::OldSide => world.partition(&[&[1, cast.voter], &[cast.new]]),
            Links::Race => world.only_cut(&[(1, cast.new)]),
            Links::Healed => world.only_cut(&[]),
        }
        world.crash(cast.voter);
        let back = world.now + down;
        world.at(
            back,
            Event::Restart {
                server: cast.voter,
                lost: true,
            },
        );
        world.run_while(2 * SECOND, |w| !w.facts.twice.is_empty() || !w.leads(1));
        world
    }
}

/// Server 1 leads term 1, its no-op is applied everywhere, and check quorum has passed twice.
fn settled(plan: Plan) -> World {
    let mut world = World::new(plan);
    world.run_for(15 * MS);
    world.input(1, Input::Campaign);
    let voters = world.plan.voters.clone();
    let steady = world.run_while(2 * SECOND, |w| {
        voters.iter().all(|id| w.servers[id].disk.applied >= 1)
    });
    assert!(
        steady && world.leads(1),
        "server 1 leads and its no-op is everywhere"
    );
    world.run_for(200 * MS);
    assert!(world.leads(1), "and stays");
    world
}

/// The longest time the voter may be away and the second commit still come: from its crash to
/// the first moment it can answer. `succeeds` runs one such time, and `so_far` is the longest
/// that other timers gave. Everything longer is searched in steps of 5 ms, then of 1 ms: a
/// longer time may succeed where a shorter one fails, so this is what the search found and no
/// bound.
fn longest(so_far: Option<u64>, succeeds: impl Fn(u64) -> bool) -> Option<u64> {
    let next = so_far.map_or(0, |down| down + MS);
    let found = (0..=50)
        .rev()
        .map(|n| n * 5 * MS)
        .take_while(|&down| down > next)
        .chain([next])
        .find(|&down| succeeds(down));
    let Some(found) = found else {
        return so_far;
    };
    let finer = (1..5)
        .rev()
        .map(|n| found + n * MS)
        .find(|&down| succeeds(down));
    Some(finer.unwrap_or(found))
}

/// The seed whose timers give the schedule of the issue: server 2 elected, and soon.
fn as_in_the_issue(plan: &Plan) -> Shot {
    (1..500)
        .map(|seed| Shot::new(plan.clone()).suited(seed))
        .find(|shot| {
            shot.depose(false)
                .is_some_and(|(_, cast)| cast.new == 2 && cast.elected - cast.cut < 100 * MS)
        })
        .expect("some seed elects server 2 at the shortest timeout")
}

fn check_names(failed: &[(&'static str, String)]) -> Vec<&'static str> {
    failed.iter().map(|(name, _)| *name).collect()
}

// ---- the tests ----

/// The issue's schedule, step by step, on both servers: a client of each leader is answered.
#[test]
fn a_deposed_leader_commits_through_a_reseeded_voter() {
    for kind in [Kind::Node, Kind::OneGroup] {
        println!(
            "== {kind:?}: the schedule of the issue; time 0 is server 1's last heartbeat that anyone answers"
        );
        let shot = as_in_the_issue(&Plan::lan(kind));
        let (mut world, cast) = shot.depose(true).expect("the schedule");
        let zero = world.facts.heard[&1].1;
        // Server 2 commits its no-op and answers a client of its own.
        assert!(world.run_while(SECOND, |w| w.facts.committed.contains_key(&2)));
        world.propose(2, "from server 2");
        assert!(world.run_while(SECOND, |w| !w.facts.told.is_empty()));
        assert!(world.leads(1), "server 1 is still in office");
        // Server 3 loses its store and is back after 20 ms, on server 1's side.
        let mut world = shot
            .lose(world, cast, 20 * MS)
            .expect("server 1 commits a second entry 2");
        println!("  -- the second commit is made --");
        assert_eq!(world.core(1).map(Raft::term), Some(1));
        assert_eq!(world.core(2).map(Raft::term), Some(2));
        world.run_for(MS);
        world.print_story(zero);
        world.story = None;
        println!("  committed twice: {}", world.double(zero));
        for told in &world.facts.told {
            println!(
                "  answered done: {:?} by s{} at index {} of term {}, {}",
                told.value,
                told.server,
                told.index,
                told.term,
                when(told.at, zero)
            );
        }
        assert_eq!(
            world.facts.told.len(),
            2,
            "a client of each leader was answered"
        );
        let failed = world.checks("at the second commit");
        assert_eq!(
            check_names(&failed),
            [
                "state_machine_safety",
                "commit_majority",
                "Checker::for_membership"
            ]
        );
        let (at, why) = world.first_violation().expect("a violation");
        println!("  the first violation, {}: {why}", when(at, zero));
        assert_eq!(at, world.facts.twice[&2].at, "it is the second commit");
        assert_eq!(
            why,
            "commit majority: leader 1 committed index 2 of group 2 (term 1) in term 1 with it \
             durable on [1] of voters [1, 2, 3], and on [3] only in a store built after its \
             first was lost"
        );

        // Server 1 and the voter are a majority that nothing ends while the cut lasts.
        let checks = world.leader_ticks(1);
        for n in 0..40 {
            world.propose(1, &format!("s1 write {n}"));
            world.propose(2, &format!("s2 write {n}"));
            world.run_for(50 * MS);
        }
        assert!(world.leads(1), "server 1 stays in office");
        println!(
            "  2 s later s1 still leads term 1, {} ticks on; indices committed twice: {}; s2 leads: {}",
            world.leader_ticks(1) - checks,
            world.facts.twice.len(),
            world.leads(2)
        );
        // The cut heals.
        world.only_cut(&[]);
        world.run_for(SECOND);
        let leader = world.leader_above(1).expect("one leader");
        println!(
            "  healed: s{leader} leads term {}",
            world.core(leader).map_or(0, Raft::term)
        );
        let broken = world.broken_promises(leader);
        println!("  answered done and not in its data: {}", broken.len());
        for promise in broken.iter().take(2) {
            println!("    {promise}");
        }
        println!(
            "  indices at which two servers' data differ, for good: {}",
            world.diverged()
        );
        assert!(!broken.is_empty(), "a client's answered write is lost");
        let failed = world.checks("after the cut healed");
        let truncated = failed
            .iter()
            .find(|(name, _)| *name == "committed_never_truncated")
            .expect("a committed entry was truncated");
        assert!(
            truncated
                .1
                .starts_with("committed entries stay: server 1 truncated group 2 from index 2")
        );
        assert_eq!(world.facts.unmodelled, 0);
    }
}

/// The same schedule with the one thing changed that should matter: the voter keeps its store,
/// or the new leader re-seeds it first.
#[test]
fn the_same_schedule_is_safe_when_the_voter_keeps_its_store_or_hears_the_new_leader_first() {
    for kind in [Kind::Node, Kind::OneGroup] {
        let shot = as_in_the_issue(&Plan::lan(kind));
        for control in ["store kept", "re-seeded by server 2 first"] {
            println!("== {kind:?}, control: {control}");
            let (mut world, cast) = shot.depose(true).expect("the schedule");
            let zero = world.facts.heard[&1].1;
            assert!(world.run_while(SECOND, |w| w.facts.committed.contains_key(&2)));
            let lost = control != "store kept";
            world.crash(cast.voter);
            let now = world.now;
            world.at(
                now + 5 * MS,
                Event::Restart {
                    server: cast.voter,
                    lost,
                },
            );
            if lost {
                assert!(world.run_while(100 * MS, |w| {
                    w.core(3)
                        .is_some_and(|core| core.quarantined() && core.term() == 2)
                }));
            }
            world.partition(&[&[1, cast.voter], &[cast.new]]);
            let left = world.run_while(SECOND, |w| !w.leads(1));
            world.run_for(200 * MS);
            println!(
                "  s1 left office: {left}, {}; committed twice: {}",
                when(world.facts.offices[0].until.unwrap_or(0), zero),
                world.facts.twice.len()
            );
            if kind == Kind::Node {
                world.print_story(zero);
            }
            world.story = None;
            assert!(left && world.facts.twice.is_empty());
            world.only_cut(&[]);
            world.run_for(SECOND);
            world.checks("after the cut healed");
            assert!(world.harmed().is_empty());
        }
    }
}

/// How long server 1 leads after its last answered heartbeat, when nothing but its own check
/// quorum can tell it: in ticks, over every moment of the cut and many timeouts.
#[test]
fn how_long_a_deposed_leader_stays_in_office() {
    println!("== the deposed leader's office, in ticks of 10 ms (smallest to largest)");
    println!(
        "  {:<44} {:>13} {:>13} {:>13} {:>13}",
        "", "from the last", "from the last", "from the new", "from the new"
    );
    println!(
        "  {:<44} {:>13} {:>13} {:>13} {:>13}",
        "", "asked, sent", "answer", "election", "commit of 2"
    );
    let cases: [(&str, u64, Way, u64, u64); 7] = [
        ("silence, 0.5 ms one way", 500, Way::Silence, 0, TICK),
        ("silence, 5 ms one way", 5 * MS, Way::Silence, 0, TICK),
        ("hand-over, 0.5 ms one way", 500, Way::Transfer, 0, TICK),
        ("hand-over, 5 ms one way", 5 * MS, Way::Transfer, 0, TICK),
        (
            "silence, one answer 150 ms late",
            500,
            Way::Silence,
            150 * MS,
            TICK,
        ),
        (
            "silence, s1's clock 0.1 % slow",
            500,
            Way::Silence,
            0,
            TICK + 10,
        ),
        (
            "silence, s1's clock at half speed",
            500,
            Way::Silence,
            0,
            2 * TICK,
        ),
    ];
    for (name, delay, way, late, period) in cases {
        let mut spans: [Option<(u64, u64)>; 4] = [None; 4];
        for seed in 1..=25 {
            for cut in 0..20 {
                let mut plan = Plan::lan(Kind::Node);
                plan.delay = delay;
                plan.periods.insert(1, period);
                let mut shot = Shot::new(plan).suited(seed);
                shot.way = way;
                shot.late = late;
                shot.after = 2 * delay + 100 + cut * 5 * MS * period / TICK;
                let Some((mut world, cast)) = shot.depose(false) else {
                    continue;
                };
                if !world.leads(1) {
                    continue;
                }
                world.run_while(SECOND, |w| {
                    w.facts.committed.contains_key(&2) || !w.leads(1)
                });
                let committed = world.facts.committed.get(&2).map(|c| c.at);
                assert!(world.run_while(SECOND, |w| !w.leads(1)));
                let (answered, asked) = world.facts.heard[&1];
                for (at, since) in [Some(asked), Some(answered), Some(cast.elected), committed]
                    .into_iter()
                    .enumerate()
                {
                    let Some(since) = since else { continue };
                    let span = world.now - since;
                    let (low, high) = spans[at].unwrap_or((span, span));
                    spans[at] = Some((low.min(span), high.max(span)));
                }
            }
        }
        let shown: Vec<String> = spans
            .iter()
            .map(|span| {
                span.map_or("-".to_owned(), |(low, high)| {
                    format!("{:.1} - {:.1}", low as f64 / 1e4, high as f64 / 1e4)
                })
            })
            .collect();
        println!(
            "  {name:<44} {:>13} {:>13} {:>13} {:>13}",
            shown[0], shown[1], shown[2], shown[3]
        );
    }
}

/// How often and how long the schedule works, protection by protection. The longest time is
/// searched over the drawn timers and over forty that suit the schedule.
fn table(kind: Kind, rows: &[(&str, Shot)]) {
    const DOWNS: [u64; 11] = [0, 10, 20, 30, 40, 60, 80, 100, 150, 200, 300];
    const SAMPLES: u64 = 200;
    println!(
        "== {kind:?}: share of {SAMPLES} drawn schedules with a second commit, by how long the voter is away (ms)"
    );
    let head: Vec<String> = DOWNS.iter().map(|down| format!("{down:>4}")).collect();
    println!("  {:<46} {}   draws   longest found", "", head.join(" "));
    for (name, shot) in rows {
        let mut twice = [0u64; DOWNS.len()];
        let mut ran = 0;
        let mut most = None;
        for sample in 1..=SAMPLES {
            let shot = shot.clone().drawn(sample);
            let Some((world, cast)) = shot.depose(false) else {
                continue;
            };
            ran += 1;
            if !world.leads(1) {
                continue;
            }
            for (at, &down) in DOWNS.iter().enumerate() {
                if shot.lose(world.clone(), cast, down * MS).is_some() {
                    twice[at] += 1;
                }
            }
            most = longest(most, |down| shot.lose(world.clone(), cast, down).is_some());
        }
        for seed in 1..=40 {
            let shot = shot.clone().suited(seed);
            if let Some((world, cast)) = shot.depose(false)
                && world.leads(1)
            {
                most = longest(most, |down| shot.lose(world.clone(), cast, down).is_some());
            }
        }
        let shares: Vec<String> = twice
            .iter()
            .map(|&hits| format!("{:>3}%", hits * 100 / ran.max(1)))
            .collect();
        println!(
            "  {name:<46} {}   {ran:>5}   {}",
            shares.join(" "),
            most.map_or("never".to_owned(), |down| format!("{} ms", down / MS))
        );
    }
}

/// The shots every table shares.
fn rows(kind: Kind, leader: &[Variant]) -> Vec<(&'static str, Shot)> {
    let base = Shot::new(Plan {
        variants: Variants::of(leader),
        ..Plan::lan(kind)
    });
    let with = |change: &dyn Fn(&mut Shot)| {
        let mut shot = base.clone();
        change(&mut shot);
        shot
    };
    vec![
        ("as built, 0.5 ms one way, free disk", base.clone()),
        (
            "the new leader still reaches the voter",
            with(&|shot| shot.links = Links::Race),
        ),
        (
            "every link works again from the loss on",
            with(&|shot| shot.links = Links::Healed),
        ),
        (
            "  and server 2 is 10 ms from the others",
            with(&|shot| {
                shot.links = Links::Healed;
                shot.plan.far = Some((2, 10 * MS));
            }),
        ),
        (
            "no pre-vote (NoPreVote)",
            with(&|shot| shot.plan.variants = plus(leader, Variant::NoPreVote)),
        ),
        (
            "leadership handed over",
            with(&|shot| shot.way = Way::Transfer),
        ),
        (
            "  and every link works again from the loss on",
            with(&|shot| {
                shot.way = Way::Transfer;
                shot.links = Links::Healed;
            }),
        ),
        (
            "  and server 2 is 10 ms from the others",
            with(&|shot| {
                shot.way = Way::Transfer;
                shot.links = Links::Healed;
                shot.plan.far = Some((2, 10 * MS));
            }),
        ),
        ("one answer 150 ms late", with(&|shot| shot.late = 150 * MS)),
        (
            "server 1's clock 0.1 % slow",
            with(&|shot| {
                shot.plan.periods.insert(1, TICK + 10);
            }),
        ),
        (
            "refused never counts (RefusedNeverCounts)",
            with(&|shot| shot.plan.variants = plus(leader, Variant::RefusedNeverCounts)),
        ),
        (
            "refused always counts (RefusedCountsForQuorum)",
            with(&|shot| shot.plan.variants = plus(leader, Variant::RefusedCountsForQuorum)),
        ),
        ("5 ms one way, the sweep's disk", {
            let mut shot = Shot::new(Plan::sweep(kind));
            shot.plan.variants = Variants::of(leader);
            shot
        }),
        ("  and leadership handed over", {
            let mut shot = Shot::new(Plan::sweep(kind));
            shot.plan.variants = Variants::of(leader);
            shot.way = Way::Transfer;
            shot
        }),
    ]
}

#[test]
fn what_each_protection_does_on_the_node() {
    table(Kind::Node, &rows(Kind::Node, BUILT));
}

#[test]
fn what_each_protection_does_on_the_one_group_server() {
    table(Kind::OneGroup, &rows(Kind::OneGroup, BUILT));
}

/// Leases and stamps: neither is asked by a commit. The lease is over before the new leader
/// takes office, and a read at the deposed leader waits for a round that never confirms.
#[test]
fn a_lease_and_the_stamps_do_not_stop_the_second_commit() {
    let hour: i64 = 3_600_000_000_000;
    let mut commits = Vec::new();
    for skew in [0, -hour, hour] {
        let mut shot = as_in_the_issue(&Plan::lan(Kind::Node));
        shot.steady = SECOND;
        shot.plan.skews.insert(1, skew);
        let (world, cast) = shot.depose(false).expect("the schedule");
        let zero = world.facts.heard[&1].1;
        let end = |w: &World| w.core(1).map_or(0, Raft::lease_end);
        let left = end(&world);
        let mut world = shot.lose(world, cast, 20 * MS).expect("a second commit");
        let clock = world.clock(1);
        let holds = world.core(1).is_some_and(|core| core.lease_holds(clock));
        // Its clock reads the same as the world's here, but for the skew.
        let ended = world.now as f64 - (clock as f64 - left as f64) / 1e3;
        println!(
            "== s1's clock off by {} s: its lease ended {}; the new leader took office {}; the second commit, {}, its lease holding: {holds}",
            skew / 1_000_000_000,
            when(ended as u64, zero),
            when(cast.elected, zero),
            when(world.now, zero),
        );
        assert!(left > EPOCH / 2, "a lease was in force");
        assert!(!holds, "it ended with the last answers");
        commits.push(world.now - zero);
        // A read, and a second for it to be served in.
        world.input(1, Input::Read { id: 7, now: clock });
        world.run_for(SECOND);
        println!(
            "  a read asked then: served {}, dropped {}; s1 still leads: {}",
            world.facts.reads_served,
            world.facts.reads_dropped,
            world.leads(1)
        );
        assert_eq!(world.facts.reads_served, 0);
    }
    assert!(commits.windows(2).all(|pair| pair[0] == pair[1]));
}

/// The loss falls between the voter's vote and its first acknowledgement: server 1 commits
/// first, as a legal leader would, and the elected leader commits over it when the voter
/// reaches it again.
#[test]
fn the_voter_is_lost_between_its_vote_and_its_first_acknowledgement() {
    for kind in [Kind::Node, Kind::OneGroup] {
        println!("== {kind:?}: the voter votes for server 2 and loses its store at once");
        let shot = as_in_the_issue(&Plan::lan(kind));
        let mut world = settled(shot.plan.clone());
        world.run_to_check(1);
        world.run_for(shot.after);
        world.partition(&[&[1], &[2, 3]]);
        world.propose(1, "from server 1");
        assert!(world.run_while(SECOND, |w| w.leads(2)));
        let zero = world.now;
        world.partition(&[&[1, 3], &[2]]);
        world.crash(3);
        world.at(
            zero + 10 * MS,
            Event::Restart {
                server: 3,
                lost: true,
            },
        );
        assert!(world.run_while(SECOND, |w| !w.facts.told.is_empty()));
        world.checks("server 1 has committed");
        assert!(world.harmed().is_empty());
        // The cut moves: server 3 hears server 2, whom it voted for.
        world.partition(&[&[1], &[2, 3]]);
        assert!(world.run_while(SECOND, |w| !w.facts.twice.is_empty()));
        println!(
            "  committed twice (time 0 is the election): {}",
            world.double(zero)
        );
        println!("  s2 leads: {}", world.leads(2));
        world.run_for(20 * MS);
        let broken = world.broken_promises(2);
        println!("  answered done and not in s2's data: {broken:?}");
        assert_eq!(broken.len(), 1);
        let failed = world.checks("after the second commit");
        assert!(check_names(&failed).contains(&"state_machine_safety"));
    }
}

/// A machine whose clock stands still with it, and a process that is stopped while the clock
/// runs. Server 2 is down or cut off when server 1 wakes.
#[test]
fn a_suspended_machine_and_a_stopped_process() {
    for kind in [Kind::Node, Kind::OneGroup] {
        println!("== {kind:?}: server 1 stands still for 10 s, from 100 drawn moments");
        for (name, clock_stands, down, cut, late) in [
            ("suspended, server 2 crashed", true, true, false, false),
            ("suspended, server 2 cut off", true, false, true, false),
            (
                "suspended, server 2's frames to it late",
                true,
                false,
                false,
                true,
            ),
            ("suspended, server 2 reaches all", true, false, false, false),
            (
                "stopped, its clock runs, server 2 crashed",
                false,
                true,
                false,
                false,
            ),
        ] {
            let (mut twice, mut shown) = (0, false);
            let mut soonest: Option<(u64, u64)> = None;
            for sample in 1..=100 {
                let shot = Shot::new(Plan::lan(kind)).drawn(sample);
                let mut world = settled(shot.plan.clone());
                world.run_for(shot.after);
                world.freeze(1, clock_stands);
                assert!(world.run_while(5 * SECOND, |w| w.facts.committed.contains_key(&2)));
                let new = world.leader_above(1).expect("a new leader");
                let voter = 5 - new;
                world.run_for(10 * SECOND);
                // The voter loses its store; where the new leader is away it cannot help.
                world.crash(voter);
                if down {
                    world.crash(new);
                }
                if cut {
                    world.partition(&[&[1, voter], &[new]]);
                }
                if late {
                    // The connection to the sleeper backed off, and carries nothing for a while.
                    world.cut.insert((new, 1));
                }
                if down || cut || late {
                    world.server(1).inbox.clear();
                }
                // The voter is back up to 20 ms before the wake.
                world.run_for(20 * MS);
                world.restart(voter, true);
                let before = Dice(sample).below(20 * MS);
                world.run_for(before);
                if name == "suspended, server 2 crashed" && !shown {
                    world.story = Some(Vec::new());
                }
                let woke = world.now;
                world.thaw(1);
                world.propose(1, "after the wake");
                world.run_while(2 * SECOND, |w| !w.facts.twice.is_empty() || !w.leads(1));
                if !world.facts.twice.is_empty() {
                    twice += 1;
                    let took = world.now - woke;
                    let (low, high) = soonest.unwrap_or((took, took));
                    soonest = Some((low.min(took), high.max(took)));
                    if world.story.is_some() && !shown {
                        shown = true;
                        println!("  one run; time 0 is the wake:");
                        world.print_story(woke);
                        world.checks("at the second commit");
                    }
                }
            }
            let took = soonest.map_or(String::new(), |(low, high)| {
                format!(
                    ", {:.1} to {:.1} ms after the wake",
                    low as f64 / 1e3,
                    high as f64 / 1e3
                )
            });
            println!("  {name:<44} second commit in {twice} of 100{took}");
            if clock_stands && (down || cut || late) {
                assert!(twice > 0);
            } else {
                assert_eq!(twice, 0);
            }
        }
    }
}

/// Two of the three lose their stores, one after the other.
#[test]
fn two_stores_lost_one_after_the_other() {
    for kind in [Kind::Node, Kind::OneGroup] {
        println!("== {kind:?}: a healthy leader re-seeds server 3, then server 2");
        let mut world = settled(Plan::lan(kind));
        for n in 0..3 {
            world.propose(1, &format!("before {n}"));
        }
        world.run_for(50 * MS);
        for id in [3, 2] {
            world.crash(id);
            let back = world.now + 30 * MS;
            world.at(
                back,
                Event::Restart {
                    server: id,
                    lost: true,
                },
            );
            let whole = world.run_while(2 * SECOND, |w| {
                w.core(id)
                    .is_some_and(|core| core.quarantined() && core.commit() >= 4)
            });
            world.run_for(100 * MS);
            assert!(whole && world.leads(1), "server {id} is whole again");
        }
        world.propose(1, "after");
        world.run_for(100 * MS);
        println!(
            "  server 1 leads: {}; answered done: {}",
            world.leads(1),
            world.facts.told.len()
        );
        world.checks("both re-seeded");
        assert!(world.harmed().is_empty());
        world.crash(1);
        let now = world.now;
        world.at(
            now + 30 * MS,
            Event::Restart {
                server: 1,
                lost: false,
            },
        );
        world.run_for(10 * SECOND);
        let led = world.servers.keys().any(|&id| world.leads(id));
        println!("  server 1 restarts on its own store: a leader within 10 s: {led}");
        assert!(!led, "one vote is left of three");
        assert!(world.facts.twice.is_empty());

        println!("== {kind:?}: the voter, then the new leader, each re-seeded by the deposed one");
        let shot = as_in_the_issue(&Plan::lan(kind));
        let (mut world, cast) = shot.depose(false).expect("the schedule");
        assert!(world.run_while(SECOND, |w| w.facts.committed.contains_key(&2)));
        world.propose(2, "from server 2");
        assert!(world.run_while(SECOND, |w| !w.facts.told.is_empty()));
        let mut world = shot.lose(world, cast, 20 * MS).expect("a second commit");
        world.crash(cast.new);
        let back = world.now + 20 * MS;
        world.at(
            back,
            Event::Restart {
                server: cast.new,
                lost: true,
            },
        );
        world.only_cut(&[]);
        world.run_for(2 * SECOND);
        println!(
            "  s1 leads term {}: {}; every link works; no server knows of term 2: {}",
            world.core(1).map_or(0, Raft::term),
            world.leads(1),
            world.servers.values().all(|server| server.disk.term == 1)
        );
        for promise in world.broken_promises(1) {
            println!("  answered done and on no disk: {promise}");
        }
        assert!(world.leads(1));
        assert_eq!(world.broken_promises(1).len(), 1);
        world.checks("two seconds later");

        println!("== {kind:?}: the new leader itself loses its store, not its voter");
        let (mut world, cast) = shot.depose(false).expect("the schedule");
        assert!(world.run_while(SECOND, |w| w.facts.committed.contains_key(&2)));
        let zero = world.facts.heard[&1].1;
        let swapped = Cast {
            new: cast.voter,
            voter: cast.new,
            ..cast
        };
        let world = shot.lose(world, swapped, 20 * MS).expect("a second commit");
        println!("  committed twice: {}", world.double(zero));
        world.checks("at the second commit");
    }
}

/// Five servers and one lost store.
#[test]
fn five_servers_and_one_lost_store() {
    for kind in [Kind::Node, Kind::OneGroup] {
        println!(
            "== {kind:?}: servers 1 and 5 are cut off from 2, 3 and 4; one of these loses its store"
        );
        let mut plan = Plan::lan(kind);
        plan.voters = vec![1, 2, 3, 4, 5];
        let mut most = None;
        let mut example = None;
        for seed in 1..=60 {
            let shot = Shot::new(plan.clone()).suited(seed);
            let mut world = settled(shot.plan.clone());
            world.run_to_check(1);
            world.run_for(shot.after);
            world.partition(&[&[1, 5], &[2, 3, 4]]);
            world.propose(1, "from server 1");
            if !world.run_while(SECOND, |w| w.facts.committed.contains_key(&2)) {
                continue;
            }
            if !world.leads(1) {
                continue;
            }
            let new = world.leader_above(1).expect("a new leader");
            let voter = if new == 2 { 3 } else { 2 };
            let rest: Vec<u64> = [2, 3, 4].into_iter().filter(|&id| id != voter).collect();
            let run = |down: u64| {
                let mut world = world.clone();
                world.partition(&[&[1, 5, voter], &rest[..]]);
                world.crash(voter);
                let back = world.now + down;
                world.at(
                    back,
                    Event::Restart {
                        server: voter,
                        lost: true,
                    },
                );
                world.run_while(SECOND, |w| !w.facts.twice.is_empty() || !w.leads(1));
                (!world.facts.twice.is_empty()).then_some(world)
            };
            let zero = world.facts.heard[&1].1;
            most = longest(most, |down| run(down).is_some());
            example = example.or_else(|| run(20 * MS).map(|after| (after, zero)));
        }
        let away = most.expect("some seed commits twice");
        println!(
            "  the voter may be away up to {} ms after the new commit",
            away / MS
        );
        let (mut world, zero) = example.expect("an example");
        println!("  committed twice: {}", world.double(zero));
        world.checks("at the second commit");
        world.run_for(2 * SECOND);
        println!("  2 s later s1 leads: {}", world.leads(1));
        assert!(world.leads(1));
    }
}

/// A leader elected after the loss, and not one that was deposed before it: with nothing left
/// on the wire no schedule commits twice; a vote cast before the loss and counted after it does.
#[test]
fn a_leader_elected_after_the_loss() {
    for kind in [Kind::Node, Kind::OneGroup] {
        // Server 1 is out of office before the voter is back; then the network is drawn.
        println!("== {kind:?}: every office before the loss is over; 300 drawn networks of 3 s");
        let (mut ran, mut led) = (0, 0);
        for sample in 1..=300 {
            let shot = Shot::new(Plan::lan(kind)).drawn(sample);
            let Some((mut world, cast)) = shot.depose(false) else {
                continue;
            };
            world.crash(cast.voter);
            // The new leader leaves office too: nobody answers it.
            world.partition(&[&[1], &[2], &[3]]);
            world.run_for(400 * MS);
            assert!(!world.leads(1) && !world.leads(cast.new));
            world.restart(cast.voter, true);
            let mut dice = Dice(sample ^ 0xabcd);
            for n in 0..30 {
                match dice.below(5) {
                    0 => world.partition(&[&[1, 2], &[3]]),
                    1 => world.partition(&[&[1, 3], &[2]]),
                    2 => world.partition(&[&[2, 3], &[1]]),
                    _ => world.only_cut(&[]),
                }
                for id in [1, 2, 3] {
                    if world.leads(id) {
                        world.propose(id, &format!("s{id} write {n}"));
                    }
                }
                let pause = 50 * MS + dice.below(100 * MS);
                world.run_for(pause);
            }
            ran += 1;
            led += u64::from(world.leader_above(2).is_some());
            assert!(world.facts.twice.is_empty(), "sample {sample}");
            assert!(world.harmed().is_empty(), "sample {sample}");
        }
        println!("  second commits: 0 of {ran}; a leader at the end in {led}");

        println!(
            "== {kind:?}: server 3's vote for server 1 in term 2 is slow; it votes for server 2 in term 3, stores its entry and loses its store"
        );
        slow_grant_to_the_old_leader(kind);
        println!(
            "== {kind:?}: server 3's vote for server 2 is slow; it loses its store, and server 1, in office all along, re-seeds it and commits"
        );
        slow_grant_to_the_new_leader(kind);
    }
}

fn slow_grant_to_the_old_leader(kind: Kind) {
    let (mut formed, mut twice) = (0u64, 0u64);
    let mut most: Option<u64> = None;
    let mut shown = false;
    for sample in 1..=300 {
        for slow in [100, 140, 180] {
            let shot = Shot::new(Plan::lan(kind)).drawn(sample);
            let mut world = settled(shot.plan.clone());
            // Nobody leads: server 1's process ends and starts again on its own store.
            world.crash(1);
            world.restart(1, false);
            world.only_cut(&[(1, 2)]);
            world.late.push(Late {
                from: 3,
                to: 1,
                kind: "request-vote-response",
                extra: slow * MS,
            });
            let stands = |w: &World| {
                w.core(1)
                    .is_some_and(|core| core.role() == Role::Candidate && core.term() == 2)
            };
            let split = world.run_while(SECOND, |w| {
                w.facts
                    .acked
                    .get(&(3, 2))
                    .is_some_and(|&(term, index)| term == 3 && index >= 2)
            });
            if !split || !stands(&world) {
                continue;
            }
            formed += 1;
            let run = |down: u64| {
                let mut world = world.clone();
                world.partition(&[&[1, 3], &[2]]);
                world.crash(3);
                let back = world.now + down;
                world.at(
                    back,
                    Event::Restart {
                        server: 3,
                        lost: true,
                    },
                );
                world.run_while(600 * MS, |w| !w.facts.twice.is_empty());
                (!world.facts.twice.is_empty()).then_some(world)
            };
            let Some(after) = run(20 * MS) else { continue };
            twice += 1;
            most = longest(most, |down| run(down).is_some());
            if !shown {
                shown = true;
                println!("  committed twice: {}", after.double(world.now));
                println!("  (time 0 is the loss)");
                after.checks("at the second commit");
            }
        }
    }
    println!(
        "  the schedule formed in {formed} of 900 draws; second commit in {twice} with 20 ms away; longest away {:?} ms",
        most.map(|down| down / MS)
    );
}

fn slow_grant_to_the_new_leader(kind: Kind) {
    let (mut formed, mut twice) = (0u64, 0u64);
    let mut most: Option<u64> = None;
    let mut shown = false;
    for sample in 1..=300 {
        for slow in [60, 100, 140] {
            let shot = Shot::new(Plan::lan(kind)).drawn(sample);
            let mut world = settled(shot.plan.clone());
            world.run_to_check(1);
            world.run_for(shot.after);
            world.partition(&[&[1], &[2, 3]]);
            world.propose(1, "from server 1");
            for (from, to) in [(3, 2), (2, 3)] {
                world.late.push(Late {
                    from,
                    to,
                    kind: "request-vote-response",
                    extra: slow * MS,
                });
            }
            let granted = |w: &World| {
                [(2, 3), (3, 2)]
                    .into_iter()
                    .find(|&(voter, new)| w.servers[&voter].disk.vote == Some(ServerId(new)))
            };
            if !world.run_while(SECOND, |w| granted(w).is_some()) || !world.leads(1) {
                continue;
            }
            let (voter, new) = granted(&world).expect("a vote");
            formed += 1;
            let run = |down: u64| {
                let mut world = world.clone();
                world.partition(&[&[1, voter], &[new]]);
                world.crash(voter);
                let back = world.now + down;
                world.at(
                    back,
                    Event::Restart {
                        server: voter,
                        lost: true,
                    },
                );
                // Server 1 commits its entry, legally as far as it can know.
                if !world.run_while(400 * MS, |w| w.facts.committed.contains_key(&2)) {
                    return None;
                }
                // The slow vote arrives; the new leader reaches its voter again.
                world.partition(&[&[1], &[voter, new]]);
                world.run_while(600 * MS, |w| !w.facts.twice.is_empty());
                (!world.facts.twice.is_empty()).then_some(world)
            };
            let Some(after) = run(10 * MS) else { continue };
            twice += 1;
            most = longest(most, |down| run(down).is_some());
            if !shown {
                shown = true;
                println!("  committed twice: {}", after.double(world.now));
                println!("  (time 0 is the loss)");
                after.checks("at the second commit");
            }
        }
    }
    println!(
        "  the schedule formed in {formed} of 900 draws; second commit in {twice} with 10 ms away; longest away {:?} ms",
        most.map(|down| down / MS)
    );
}

/// A change from servers 1, 2, 3 to 1, 2, 4 is under way when the voter loses its store.
#[test]
fn a_change_of_configuration_under_way() {
    let mut plan = Plan::lan(Kind::OneGroup);
    plan.spares = vec![4];
    let mut done = false;
    for seed in 1..=200 {
        let shot = Shot::new(plan.clone()).suited(seed);
        let mut world = settled(shot.plan.clone());
        world.run_to_check(1);
        world.run_for(shot.after);
        // The joint entry reaches server 4 and nobody else.
        let zero = world.now;
        world.partition(&[&[1, 4], &[2, 3]]);
        world.input(
            1,
            Input::Change(vec![ServerId(1), ServerId(2), ServerId(4)]),
        );
        world.run_while(SECOND, |w| {
            w.facts.committed.contains_key(&2) || !w.leads(1)
        });
        if !world.leads(1) || world.leader_above(1) != Some(2) {
            continue;
        }
        let joint = world
            .core(1)
            .is_some_and(|core| core.membership().new_voters.is_some());
        assert!(joint, "the joint configuration is in force on server 1");
        world.story = Some(Vec::new());
        world.partition(&[&[1, 3, 4], &[2]]);
        world.crash(3);
        let back = world.now + 5 * MS;
        world.at(
            back,
            Event::Restart {
                server: 3,
                lost: true,
            },
        );
        world.run_while(SECOND, |w| !w.facts.twice.is_empty() || !w.leads(1));
        if world.facts.twice.is_empty() {
            continue;
        }
        println!(
            "== the change {{1,2,3}} to {{1,2,4}}, its joint entry on 1 and 4 alone; server 3 lost after server 2's commit"
        );
        println!("  committed twice: {}", world.double(zero));
        // The new configuration commits on 1 and 4; server 3 goes back to server 2.
        world.run_for(20 * MS);
        world.print_story(zero);
        world.story = None;
        world.partition(&[&[1, 4], &[2, 3]]);
        for n in 0..40 {
            world.propose(1, &format!("s1 write {n}"));
            world.propose(2, &format!("s2 write {n}"));
            world.run_for(50 * MS);
        }
        for id in [1, 2] {
            let core = world.core(id).expect("a running server");
            println!(
                "  2 s later s{id} leads term {}: {}, voters {:?}, commit {}",
                core.term(),
                world.leads(id),
                core.membership().voters,
                core.commit()
            );
        }
        println!("  indices committed twice: {}", world.facts.twice.len());
        assert!(
            world.leads(1) && world.leads(2),
            "two leaders, two majorities"
        );
        world.checks("two seconds later");
        done = true;
        break;
    }
    assert!(done, "some seed gives the schedule");
}

/// The one-group server's refused loop feeds the real `Assembler`, whose streams are told
/// apart by sender and term and never ranked: an older leader's chunk ends a newer leader's
/// stream.
#[test]
fn an_older_leaders_stream_ends_a_newer_leaders() {
    let mut sim = Sim::new(SimConfig::new(348));
    let node = sim.add_node();
    support::on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/voter"),
                Variant::Correct,
                KeyPrefix::group(SINGLE_GROUP),
            );
            let name = Bytes::from_static(b"000001.sst");
            let half = Bytes::from_static(b"ten bytes.");
            let fed = assembler
                .on_chunk(
                    ServerId(2),
                    2,
                    1,
                    1,
                    name.clone(),
                    0,
                    20,
                    false,
                    half.clone(),
                )
                .await
                .expect("a chunk");
            assert!(
                matches!(fed, Feed::Ack { offset: 10, .. }),
                "server 2, term 2"
            );
            let fed = assembler
                .on_chunk(
                    ServerId(1),
                    1,
                    1,
                    1,
                    name.clone(),
                    0,
                    20,
                    false,
                    half.clone(),
                )
                .await
                .expect("a chunk");
            assert!(
                matches!(fed, Feed::Ack { offset: 10, .. }),
                "server 1, term 1, is taken"
            );
            let fed = assembler
                .on_chunk(ServerId(2), 2, 1, 1, name, 10, 20, false, half)
                .await
                .expect("a chunk");
            assert!(
                matches!(fed, Feed::Restart),
                "and server 2's stream is gone"
            );
        })
    });
    println!("== the real Assembler: a chunk of term 1 took the place of a stream of term 2");
}

// ---- the correct leader ----

impl World {
    /// When `leader` fenced `follower` first, with which entry, and when it committed that.
    fn fence(&self, leader: u64, follower: u64) -> Option<(u64, Index, Option<u64>)> {
        let mut found: Option<(u64, Index, Option<u64>)> = None;
        for (at, _, event) in &self.trace {
            match event {
                TraceEvent::RaftFenced {
                    server,
                    follower: of,
                    index,
                    ..
                } if (*server, *of) == (leader, follower) && found.is_none() => {
                    found = Some((*at, *index, None));
                }
                TraceEvent::RaftCommit { server, index, .. } if *server == leader => {
                    if let Some(fence) = &mut found
                        && fence.2.is_none()
                        && *index >= fence.1
                    {
                        fence.2 = Some(*at);
                    }
                }
                _ => {}
            }
        }
        found
    }

    /// Only the servers of `side` hear each other, and only the others each other.
    fn split(&mut self, side: &BTreeSet<u64>) {
        let (one, other): (Vec<u64>, Vec<u64>) = self
            .servers
            .keys()
            .copied()
            .partition(|id| side.contains(id));
        self.partition(&[&one[..], &other[..]]);
    }
}

/// Every schedule of the tables, on the correct leader: no second commit under any
/// protection or without it, and no check that objects.
#[test]
fn no_schedule_of_the_tables_commits_twice_on_the_correct_leader() {
    const DOWNS: [u64; 7] = [0, 10, 30, 60, 100, 200, 300];
    for kind in [Kind::Node, Kind::OneGroup] {
        println!("== {kind:?}, the correct leader: 100 drawn schedules, 7 times away each");
        for (name, shot) in rows(kind, MENDED) {
            let (mut runs, mut fenced) = (0u64, 0u64);
            for sample in 1..=100 {
                let shot = shot.clone().drawn(sample);
                let Some((world, cast)) = shot.depose(false) else {
                    continue;
                };
                if !world.leads(1) {
                    continue;
                }
                for down in DOWNS {
                    let world = shot.after_the_loss(world.clone(), cast, down * MS);
                    runs += 1;
                    fenced += u64::from(world.fence(1, cast.voter).is_some());
                    assert!(world.facts.twice.is_empty(), "{name}, sample {sample}");
                    assert!(
                        world.verdicts().iter().all(|(_, verdict)| verdict.is_ok()),
                        "{name}, sample {sample}"
                    );
                }
            }
            println!(
                "  {name:<46} second commits 0 of {runs}; the deposed leader heard of the loss in {fenced}"
            );
        }
    }
}

/// What a drawn run is given.
#[derive(Clone, Copy, Debug)]
struct Draw {
    kind: Kind,
    voters: u64,
    /// How many servers may lose their stores, each as often as the dice say.
    losses: usize,
    /// Whether one more server runs, and operators ask for changes of the voters.
    moves: bool,
}

/// The shape of issue 348 with everything about it drawn: a leader hands over and is cut off
/// with as many of the others as leave the rest a majority, the new leader has a while, and
/// one server of its side loses its store and comes back on the old leader's. Says who lost
/// its store.
fn shape(world: &mut World, dice: &mut Dice, everyone: &[u64]) -> Option<u64> {
    let count = everyone.len() as u64;
    let old = everyone.iter().copied().find(|&id| world.leads(id))?;
    let new = everyone[dice.below(count) as usize];
    if new == old {
        return None;
    }
    world.input(old, Input::Transfer(ServerId(new)));
    let on_its_way = dice.below(2 * MS);
    world.run_for(on_its_way);
    let mut side = BTreeSet::from([old]);
    for &id in everyone {
        if id != new && dice.below(3) == 0 && 2 * (side.len() as u64 + 1) < count {
            side.insert(id);
        }
    }
    world.split(&side);
    for &id in &side {
        if world.leads(id) {
            world.propose(id, "beside the old leader");
        }
    }
    let ruled = dice.below(60 * MS);
    world.run_for(ruled);
    let others: Vec<u64> = everyone
        .iter()
        .copied()
        .filter(|id| !side.contains(id))
        .collect();
    let voter = others[dice.below(others.len() as u64) as usize];
    if matches!(world.servers[&voter].mode, Mode::Down) {
        return None;
    }
    world.crash(voter);
    let back = world.now + dice.below(40 * MS);
    world.at(
        back,
        Event::Restart {
            server: voter,
            lost: true,
        },
    );
    side.insert(voter);
    world.split(&side);
    let together = 40 * MS + dice.below(160 * MS);
    world.run_while(together, |w| !w.facts.twice.is_empty());
    Some(voter)
}

/// A drawn run from server 1's steady office on: hand-overs that the old leader does not
/// hear of, cuts, lost stores that come back beside one of the leaders, crashes that lose
/// nothing, slow frames and changes, with a client on every leader, and once the shape of
/// issue 348. It ends at the second commit if there is one; else every link works for three
/// seconds, and a last client asks. The second value says whether that one was answered.
fn drawn_run(draw: Draw, leader: &[Variant], sample: u64) -> (World, bool) {
    let mut dice = Dice(sample ^ 0x0348_0348);
    let mut plan = Plan::lan(draw.kind);
    plan.variants = Variants::of(leader);
    plan.voters = (1..=draw.voters).collect();
    if draw.moves {
        plan.spares = vec![draw.voters + 1];
    }
    plan.seed = dice.draw();
    let everyone: Vec<u64> = plan.voters.iter().chain(&plan.spares).copied().collect();
    for &id in &everyone[1..] {
        plan.phases.insert(id, dice.below(TICK));
    }
    let count = everyone.len() as u64;
    let mut world = settled(plan);
    let mut lost: BTreeSet<u64> = BTreeSet::new();
    let mut writes = 0;
    let shape_at = dice.below(12);
    for turn in 0..24 {
        if turn == shape_at {
            lost.extend(shape(&mut world, &mut dice, &everyone));
            if !world.facts.twice.is_empty() {
                return (world, false);
            }
        }
        let leaders: Vec<u64> = everyone
            .iter()
            .copied()
            .filter(|&id| world.leads(id))
            .collect();
        let any = everyone[dice.below(count) as usize];
        let led = match leaders.len() as u64 {
            0 => any,
            n => leaders[dice.below(n) as usize],
        };
        let running = !matches!(world.servers[&any].mode, Mode::Down);
        match dice.below(12) {
            0..=2 if world.leads(led) && any != led => {
                world.input(led, Input::Transfer(ServerId(any)));
                let on_its_way = dice.below(2 * MS);
                world.run_for(on_its_way);
                let side = everyone
                    .iter()
                    .copied()
                    .filter(|&id| id == led || (id != any && dice.below(3) == 0))
                    .collect();
                world.split(&side);
            }
            3 | 4 => {
                let side = everyone
                    .iter()
                    .copied()
                    .filter(|_| dice.below(2) == 0)
                    .collect();
                world.split(&side);
            }
            5..=8
                if running
                    && any != led
                    && (lost.contains(&any)
                        || lost.len() + usize::from(turn < shape_at) < draw.losses) =>
            {
                lost.insert(any);
                world.crash(any);
                let back = world.now + dice.below(40 * MS);
                world.at(
                    back,
                    Event::Restart {
                        server: any,
                        lost: true,
                    },
                );
                let side = everyone
                    .iter()
                    .copied()
                    .filter(|&id| id == led || id == any || dice.below(4) == 0)
                    .collect();
                world.split(&side);
            }
            9 if running => {
                // A store that was refused is refused again.
                let refused = matches!(world.servers[&any].mode, Mode::Refused);
                world.crash(any);
                let back = world.now + dice.below(60 * MS);
                world.at(
                    back,
                    Event::Restart {
                        server: any,
                        lost: refused,
                    },
                );
            }
            10 => world.only_cut(&[]),
            11 if any != led => {
                let kinds = [
                    "request-vote",
                    "request-vote-response",
                    "append-entries",
                    "append-entries-response",
                ];
                let kind = kinds[dice.below(4) as usize];
                let extra = dice.below(200 * MS);
                let (from, to) = if dice.below(2) == 0 {
                    (any, led)
                } else {
                    (led, any)
                };
                world.late.push(Late {
                    from,
                    to,
                    kind,
                    extra,
                });
            }
            _ => {}
        }
        if draw.moves && dice.below(4) == 0 && world.leads(led) {
            let out = everyone[dice.below(count) as usize];
            let to = everyone
                .iter()
                .copied()
                .filter(|&id| id != out)
                .map(ServerId)
                .collect();
            world.input(led, Input::Change(to));
        }
        for &id in &everyone {
            if world.leads(id) {
                writes += 1;
                world.propose(id, &format!("s{id} write {writes}"));
            }
        }
        let most = if dice.below(3) == 0 { 250 } else { 60 };
        let pause = dice.below(most * MS);
        world.run_while(pause, |w| !w.facts.twice.is_empty());
        if !world.facts.twice.is_empty() {
            return (world, false);
        }
    }
    world.late.clear();
    world.only_cut(&[]);
    world.run_while(3 * SECOND, |w| !w.facts.twice.is_empty());
    for &id in &everyone {
        if world.leads(id) {
            world.propose(id, "the last write");
        }
    }
    world.run_while(SECOND, |w| !w.facts.twice.is_empty());
    let answered = world
        .facts
        .told
        .iter()
        .any(|told| told.value == "the last write");
    (world, answered)
}

/// Drawn schedules on three and five voters, with one and two lost stores, and with changes
/// of the voters. The leader as built commits twice in some of them; the correct one in none,
/// no check objects to it, and it goes on once the network does.
#[test]
fn drawn_schedules_commit_twice_as_built_and_never_with_the_fence() {
    let samples = seeds();
    for kind in [Kind::Node, Kind::OneGroup] {
        for (voters, losses, moves) in [(3, 1, false), (5, 2, false), (3, 1, true), (5, 2, true)] {
            let draw = Draw {
                kind,
                voters,
                losses,
                moves,
            };
            let (mut twice, mut objected) = (0u64, 0u64);
            let (mut fences, mut stuck, mut unmodelled) = (0u64, 0u64, 0u64);
            let mut names: BTreeMap<&str, u64> = BTreeMap::new();
            for sample in 1..=samples {
                let (built, _) = drawn_run(draw, BUILT, sample);
                if !built.facts.twice.is_empty() {
                    twice += 1;
                    let failed: Vec<&str> = built
                        .verdicts()
                        .into_iter()
                        .filter_map(|(name, verdict)| verdict.is_err().then_some(name))
                        .collect();
                    objected += u64::from(failed.contains(&"commit_majority"));
                    for name in failed {
                        *names.entry(name).or_default() += 1;
                    }
                }
                let (mended, answered) = drawn_run(draw, MENDED, sample);
                assert!(
                    mended.facts.twice.is_empty(),
                    "{draw:?}, sample {sample}: {}",
                    mended.double(0)
                );
                let failed: Vec<(&str, String)> = mended
                    .verdicts()
                    .into_iter()
                    .filter_map(|(name, verdict)| verdict.err().map(|why| (name, why)))
                    .collect();
                assert!(failed.is_empty(), "{draw:?}, sample {sample}: {failed:?}");
                fences += mended
                    .trace
                    .iter()
                    .filter(|(_, _, event)| matches!(event, TraceEvent::RaftFenced { .. }))
                    .count() as u64;
                unmodelled += u64::from(mended.facts.unmodelled > 0);
                if !answered && mended.facts.unmodelled == 0 {
                    stuck += 1;
                    if stuck <= 3 {
                        println!("  not answered at the end: {draw:?}, sample {sample}");
                    }
                }
            }
            println!(
                "== {draw:?}: {samples} drawn runs. As built: {twice} commit twice, by check \
                 {names:?}. The correct leader: 0, with {fences} fences; the last write \
                 unanswered in {stuck}, and {unmodelled} runs met an install this harness has not"
            );
            assert_eq!(twice, objected, "the check of commits reports each of them");
            assert!(
                samples < 100 || twice * 50 >= samples,
                "{draw:?}: the draw reaches the violation in {twice} of {samples}"
            );
        }
    }
}

/// Whether the servers that may vote are a majority on each side of the configuration of the
/// longest log among them, and of the configuration each of them has.
fn majorities(world: &World) -> (bool, bool) {
    let able: Vec<&Raft> = world
        .servers
        .keys()
        .filter_map(|&id| world.core(id))
        .filter(|core| !core.quarantined())
        .collect();
    let ids: Vec<ServerId> = able.iter().map(|core| core.id()).collect();
    let longest = able
        .iter()
        .max_by_key(|core| (core.last_term(), core.last_index()));
    let of_the_longest = longest.is_some_and(|core| core.membership().has_majority(&ids));
    let of_each = able.iter().all(|core| {
        core.membership().voters.is_empty() || core.membership().has_majority(&ids)
    });
    (of_the_longest, of_the_longest && of_each)
}

/// Issue 349 beside issue 348: the drawn schedules with changes of the voters, on the leader
/// that fences. Nothing commits twice and no check objects, whoever stands for election; and
/// where nobody answers the last write, every link works for thirty seconds more.
#[test]
fn left_out_servers_beside_the_fence() {
    let worlds = seeds() * 10;
    let mut broken = 0u64;
    for kind in [Kind::Node, Kind::OneGroup] {
        for (voters, losses) in [(3, 1), (5, 2)] {
            let draw = Draw {
                kind,
                voters,
                losses,
                moves: true,
            };
            let (mut stood, mut led, mut fences) = (0u64, 0u64, 0u64);
            let (mut unmodelled, mut late) = (0u64, 0u64);
            let (mut silent, mut longest, mut each) = (0u64, 0u64, 0u64);
            for sample in 1..=worlds {
                let (mut world, answered) = drawn_run(draw, MENDED, sample);
                stood += world.facts.left_stood;
                led += world.facts.left_led;
                fences += world
                    .trace
                    .iter()
                    .filter(|(_, _, event)| matches!(event, TraceEvent::RaftFenced { .. }))
                    .count() as u64;
                let failed: Vec<(&str, String)> = world
                    .verdicts()
                    .into_iter()
                    .filter_map(|(name, verdict)| verdict.err().map(|why| (name, why)))
                    .collect();
                if !world.facts.twice.is_empty() || !failed.is_empty() {
                    broken += 1;
                    println!("  a check objects: {draw:?}, sample {sample}: {failed:?}");
                    continue;
                }
                if world.facts.unmodelled > 0 {
                    unmodelled += 1;
                    continue;
                }
                if answered {
                    continue;
                }
                world.run_for(30 * SECOND);
                let ids: Vec<u64> = world.servers.keys().copied().collect();
                if ids.iter().any(|&id| world.leads(id)) {
                    late += 1;
                    continue;
                }
                silent += 1;
                let (of_the_longest, of_each) = majorities(&world);
                longest += u64::from(of_the_longest);
                each += u64::from(of_each);
                if silent <= 3 {
                    println!("  no leader after thirty seconds: {draw:?}, sample {sample}");
                    for &id in &ids {
                        let Some(core) = world.core(id) else {
                            println!("    s{id} is not up");
                            continue;
                        };
                        println!(
                            "    s{id} {:?} term {} end ({},{}) commit {} quarantined {} voters {:?} new {:?}",
                            core.role(),
                            core.term(),
                            core.last_term(),
                            core.last_index(),
                            core.commit(),
                            core.quarantined(),
                            core.membership().voters,
                            core.membership().new_voters
                        );
                    }
                }
            }
            println!(
                "== {draw:?}: {worlds} drawn runs, {fences} fences; a left-out server stood {stood} times and won {led} times; no leader for good in {silent}, of them with a majority able on each side of the longest log's configuration {longest}, of every server's {each}; answered late {late}; {unmodelled} runs met an install this harness has not"
            );
        }
    }
    println!("== {broken} drawn runs in which a check objects");
    assert_eq!(broken, 0, "drawn runs in which a check objects");
}

/// The cases a test runs per setting: `ANANKE_SEEDS`, as the sweeps, or few.
fn seeds() -> u64 {
    std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(20)
}

/// What the fence costs three servers of which one lost its store, in the leader's time.
#[test]
fn what_the_fence_costs() {
    for kind in [Kind::Node, Kind::OneGroup] {
        for (name, plan) in [
            ("0.5 ms, free disk", Plan::lan(kind)),
            ("the sweep's", Plan::sweep(kind)),
        ] {
            let plan = Plan {
                variants: Variants::of(MENDED),
                ..plan
            };
            // The store is lost while the leader leads.
            let mut world = settled(plan);
            world.propose(1, "before");
            world.run_for(100 * MS);
            world.crash(3);
            let back = world.now + 30 * MS;
            world.at(
                back,
                Event::Restart {
                    server: 3,
                    lost: true,
                },
            );
            assert!(world.run_while(SECOND, |w| w.fence(1, 3).is_some()));
            let at_the_fence = world.clone();
            assert!(world.run_while(SECOND, |w| {
                w.fence(1, 3).is_some_and(|(_, _, done)| done.is_some())
            }));
            let (heard, index, done) = world.fence(1, 3).expect("a fence");
            let done = done.expect("committed");
            let after_the_fence = world.clone();
            // Until the leader could count the rebuilt store at all.
            let caught_up = world.run_while(2 * SECOND, |w| {
                w.core(3)
                    .is_some_and(|core| core.quarantined() && core.commit() >= index)
            });
            assert!(caught_up);
            println!(
                "== {kind:?}, {name}: the leader hears of the loss {:.1} ms after the server is back, and has the fence committed {:.1} ms later; the rebuilt store holds the log {:.1} ms after the leader heard",
                (heard - back) as f64 / 1e3,
                (done - heard) as f64 / 1e3,
                (world.now - heard) as f64 / 1e3
            );
            // The third server goes away right at the fence, and right after its commit.
            for (when_, mut world) in [
                ("as the leader hears of the loss", at_the_fence),
                ("once the fence is committed", after_the_fence),
            ] {
                world.crash(2);
                let gone = world.now;
                let mut asked = 0;
                for _ in 0..40 {
                    if world.leads(1) {
                        asked += 1;
                        world.propose(1, &format!("without server 2, {asked}"));
                    }
                    world.run_for(50 * MS);
                }
                let told = |w: &World| {
                    w.facts
                        .told
                        .iter()
                        .filter(|told| told.at > gone && told.value.starts_with("without"))
                        .count()
                };
                let (alone, leads) = (told(&world), world.leads(1));
                world.at(
                    world.now + MS,
                    Event::Restart {
                        server: 2,
                        lost: false,
                    },
                );
                let returned = world.now;
                let mut resumed = false;
                while !resumed && world.now < returned + 5 * SECOND {
                    for id in [1, 2] {
                        if world.leads(id) {
                            world.propose(id, "server 2 is back");
                        }
                    }
                    resumed = world.run_while(10 * MS, |w| {
                        w.facts
                            .told
                            .iter()
                            .any(|told| told.value == "server 2 is back")
                    });
                }
                println!(
                    "  server 2 down {when_}: {alone} of {asked} writes answered in 2 s without it, the leader in office at the end: {leads}; back, it commits again: {resumed}, {:.0} ms after",
                    (world.now - returned) as f64 / 1e3
                );
                world.run_for(SECOND);
                assert!(world.facts.twice.is_empty());
                assert!(world.verdicts().iter().all(|(_, verdict)| verdict.is_ok()));
                assert!(resumed);
            }
        }
    }
}

/// Five servers, and the leader hears two of them: a whole follower, which hears the two
/// others as well, and the one whose store is lost. The fence wants three whole servers, so
/// this leader can commit nothing. A follower it cannot commit with does not keep it in
/// office either: it leaves, and the three that hear each other elect and commit.
#[test]
fn a_follower_behind_an_open_fence_keeps_no_leader_in_office() {
    for kind in [Kind::Node, Kind::OneGroup] {
        let mut plan = Plan {
            variants: Variants::of(MENDED),
            ..Plan::lan(kind)
        };
        plan.voters = vec![1, 2, 3, 4, 5];
        let mut world = settled(plan);
        world.crash(5);
        world.only_cut(&[(1, 3), (1, 4), (5, 2), (5, 3), (5, 4)]);
        let cut = world.now;
        world.at(
            cut + 5 * MS,
            Event::Restart {
                server: 5,
                lost: true,
            },
        );
        assert!(
            world.run_while(SECOND, |w| w.fence(1, 5).is_some()),
            "{kind:?}: the leader hears of the loss"
        );
        let other = |w: &World| [2, 3, 4].into_iter().find(|&id| w.leads(id));
        assert!(
            world.run_while(2 * SECOND, |w| other(w).is_some()),
            "{kind:?}: the leader that can commit nothing stands in the way of an election"
        );
        let new = other(&world).expect("a leader");
        world.propose(new, "from the three");
        assert!(world.run_while(SECOND, |w| {
            w.facts
                .told
                .iter()
                .any(|told| told.value == "from the three")
        }));
        println!(
            "== {kind:?}: server {new} leads and has answered a write {} ms after the cut",
            (world.now - cut) / MS
        );
        assert!(world.verdicts().iter().all(|(_, verdict)| verdict.is_ok()));
    }
}

/// A leader that has committed a follower's fence needs none for it in a later term. It
/// goes on through that follower although the third server has none of its new entries: here
/// it goes away again right after its vote, and a server that has a snapshot to install
/// would be as slow.
#[test]
fn a_leader_that_is_elected_again_needs_no_second_fence() {
    for kind in [Kind::Node, Kind::OneGroup] {
        let mut world = settled(Plan {
            variants: Variants::of(MENDED),
            ..Plan::lan(kind)
        });
        world.crash(3);
        world.at(
            world.now + 20 * MS,
            Event::Restart {
                server: 3,
                lost: true,
            },
        );
        world.run_for(SECOND);
        assert!(world.fence(1, 3).is_some_and(|(_, _, done)| done.is_some()));
        // An entry server 2 lacks, so that server 1 wins the next election.
        world.partition(&[&[1, 3], &[2]]);
        world.propose(1, "without server 2");
        world.run_for(100 * MS);
        world.partition(&[&[1], &[2], &[3]]);
        assert!(
            world.run_while(SECOND, |w| !w.leads(1)),
            "it hears nobody and leaves office"
        );
        world.partition(&[&[1, 2], &[3]]);
        assert!(world.run_while(5 * SECOND, |w| w.leads(1)));
        world.partition(&[&[1, 3], &[2]]);
        let elected = world.now;
        world.propose(1, "without server 2 again");
        assert!(
            world.run_while(SECOND, |w| {
                w.facts
                    .told
                    .iter()
                    .any(|told| told.value == "without server 2 again")
            }),
            "{kind:?}: the leader waits for server 2 to settle what it has settled before"
        );
        println!(
            "== {kind:?}: elected again, the leader answers a write through the settled follower alone {:.1} ms after the election",
            (world.now - elected) as f64 / 1e3
        );
        world.run_for(SECOND);
        assert!(world.leads(1), "check quorum counts the settled follower");
        let fences = world
            .trace
            .iter()
            .filter(|(_, _, event)| {
                matches!(
                    event,
                    TraceEvent::RaftFenced {
                        server: 1,
                        follower: 3,
                        ..
                    }
                )
            })
            .count();
        assert_eq!(fences, 1);
        assert!(world.verdicts().iter().all(|(_, verdict)| verdict.is_ok()));
    }
}

/// The leader of a group with a store lost long ago: another server that becomes leader
/// fences it once more, and from that commit on goes on without the third server.
#[test]
fn a_new_leader_fences_a_follower_that_lost_its_store_long_ago() {
    for kind in [Kind::Node, Kind::OneGroup] {
        let mut world = settled(Plan {
            variants: Variants::of(MENDED),
            ..Plan::lan(kind)
        });
        world.crash(3);
        world.at(
            world.now + 20 * MS,
            Event::Restart {
                server: 3,
                lost: true,
            },
        );
        world.run_for(SECOND);
        assert!(world.core(3).is_some_and(Raft::quarantined));
        world.input(1, Input::Transfer(ServerId(2)));
        assert!(world.run_while(SECOND, |w| w.leads(2)));
        let elected = world.now;
        assert!(world.run_while(SECOND, |w| {
            w.fence(2, 3).is_some_and(|(_, _, done)| done.is_some())
        }));
        let (heard, index, done) = world.fence(2, 3).expect("a fence");
        println!(
            "== {kind:?}: the new leader hears of the old loss {:.1} ms after its election, fences with entry {index}, and has it committed {:.1} ms after the election",
            (heard - elected) as f64 / 1e3,
            (done.expect("committed") - elected) as f64 / 1e3
        );
        world.crash(1);
        world.propose(2, "without server 1");
        world.run_for(500 * MS);
        assert!(world.leads(2), "check quorum counts the fenced follower");
        assert!(
            world
                .facts
                .told
                .iter()
                .any(|told| told.value == "without server 1"),
            "and so do its commits"
        );
        assert!(world.verdicts().iter().all(|(_, verdict)| verdict.is_ok()));
    }
}

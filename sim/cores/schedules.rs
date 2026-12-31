//! Random schedules of one group's cores.
//!
//! A schedule is a number, and the same number gives the same schedule everywhere. It has 8
//! to 27 steps. In a step some of the servers hear each other for a while, or a leader
//! appends, or a server loses its store, restarts, or crashes before its next batch is
//! durable, or a leader is asked for a change of voters, a hand-over or a read. A message is
//! held for as long as the dice say. It is lost, it comes twice, another overtakes it, or it
//! reaches a store that was built after it was sent. A server that is not in a step gets no
//! tick, so its clock stands still while the others go on. Up to three stores are lost, one
//! server's more than once, and servers that belong to no configuration lose theirs too. In one
//! world the answers to a leader's round also stay under way until the others have gone on
//! without it ([`LATE`]). Where no lease answers reads the clock moves with some messages and
//! some reads and not with others, and in a third of the steps it stands still (D-297).
//! In the worlds of [`AGAIN`] a store that was built after a loss votes again (D-315).
//!
//! What these schedules leave out: snapshots, splits and placeholders, which the scenarios
//! with servers have, and a re-seed that a crash cuts short, which no core can tell from a
//! new server ([`mod@crate::reseed_cut_short`]).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Variants};
use ananke_raft::types::{Payload, ServerId};

use super::{Group, TICK, WINDOW, ids};

/// How many ticks everybody hears everybody at the start of a schedule and at its end. What
/// is still under way at the end may do harm yet.
const CALM: u64 = 45;
/// How many windows a group has at the end to commit a write.
const TRIES: u64 = 40;
/// Two servers that need more messages than this for one tick answer each other without end.
const ENDLESS: usize = 2_000;

/// What the schedules of one world may do.
#[derive(Clone, Copy, Debug)]
pub struct World {
    /// Its name, for the output.
    pub name: &'static str,
    voters: &'static [u64],
    /// Servers that a change may bring in. Where there are none, no change is asked for.
    spares: &'static [u64],
    /// How many stores are lost at most.
    losses: u64,
    restarts: bool,
    transfers: bool,
    reads: bool,
    /// Whether no lease answers a read and reads share their rounds (D-297).
    shares: bool,
    /// Whether the answers to a leader's round may come late (`Group::answers_come_late`).
    // D-297
    late: bool,
    /// Whether a store that was built after a loss votes again (D-315). A store is lost then only where no more than a
    /// minority is without a vote after it, so that the group can always go on.
    // D-315
    again: bool,
    /// Whether a server that lost its store can answer without one for a while, a change can ask for one voter fewer, and one
    /// server can be silent for longer than a change waits for it (D-317).
    bare: bool,
}

const THREE: World = World {
    name: "three voters",
    voters: &[1, 2, 3],
    spares: &[],
    losses: 3,
    restarts: true,
    transfers: true,
    reads: false,
    shares: false,
    late: false,
    again: false,
    bare: false,
};
const FIVE: World = World {
    name: "five voters",
    voters: &[1, 2, 3, 4, 5],
    ..THREE
};

/// The worlds. The two with reads have no restart and no hand-over: before D-215 a read by the
/// lease could miss a write after either, with no store lost at all.
pub const WORLDS: [World; 6] = [
    THREE,
    World {
        name: "three voters that change",
        spares: &[4, 5],
        ..THREE
    },
    FIVE,
    World {
        name: "five voters that change",
        spares: &[6],
        ..FIVE
    },
    World {
        name: "three voters with reads",
        restarts: false,
        transfers: false,
        reads: true,
        ..THREE
    },
    World {
        name: "five voters with reads",
        restarts: false,
        transfers: false,
        reads: true,
        ..FIVE
    },
];

/// The worlds in which no lease answers a read, and the reads share their rounds. A round is right
/// after a restart and after a hand-over too, so these have both. They are for the correct core
/// alone. A leader that lets a read take the round under way is not caught in them, and neither is
/// one that takes a heartbeat from before the read for a round ([`LATE`]).
// D-297
pub const SHARED: [World; 3] = [
    World {
        name: "three voters that share rounds",
        reads: true,
        shares: true,
        ..THREE
    },
    World {
        name: "three voters that change and share rounds",
        spares: &[4, 5],
        reads: true,
        shares: true,
        ..THREE
    },
    World {
        name: "five voters that share rounds",
        reads: true,
        shares: true,
        ..FIVE
    },
];

/// The world that catches a leader that lets a read take the round under way. For that an answer to
/// the round has to stay under way while the others elect a leader and commit an entry, and the read
/// has to come before the answer. The worlds of [`SHARED`] hardly ever draw all of it. Here it is one
/// step of a schedule.
// D-297
pub const LATE: World = World {
    name: "three voters whose answers come late",
    reads: true,
    shares: true,
    late: true,
    ..THREE
};

/// The worlds in which a store that was built after a loss votes again (D-315). More stores are lost here than in the
/// others, since a store that has its vote back can be lost like the first one. The one with reads has the lease, and
/// restarts beside it: a store that votes again has to keep over a restart what it promised.
// D-315: a store that was built after a loss votes again.
pub const AGAIN: [World; 5] = [
    World {
        name: "three voters that vote again",
        losses: 8,
        again: true,
        ..THREE
    },
    World {
        name: "three voters that vote again and change",
        spares: &[4, 5],
        losses: 8,
        again: true,
        ..THREE
    },
    World {
        name: "five voters that vote again",
        losses: 8,
        again: true,
        ..FIVE
    },
    World {
        name: "five voters that vote again and change",
        spares: &[6],
        losses: 8,
        again: true,
        ..FIVE
    },
    World {
        name: "three voters that vote again, with reads",
        losses: 8,
        transfers: false,
        reads: true,
        again: true,
        ..THREE
    },
];

/// The worlds in which a change meets a server that answers without a store or is silent, and can ask for one voter fewer than
/// the group began with (D-317). It takes such a server out or keeps it.
// D-317: a server without a store does not hold up its own removal.
pub const BARE: [World; 2] = [
    World {
        name: "three voters, some without a store",
        spares: &[4, 5],
        losses: 8,
        again: true,
        bare: true,
        ..THREE
    },
    World {
        name: "five voters, some without a store",
        spares: &[6],
        losses: 8,
        again: true,
        bare: true,
        ..FIVE
    },
];

/// What schedules did, so that a sweep which did nothing shows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    /// How many there were.
    pub schedules: u64,
    /// The stores that were lost.
    pub losses: u64,
    /// The fences that leaders raised.
    pub fences: u64,
    /// The stores that were told that their loss is settled.
    pub words: u64,
    /// The entries committed after the first loss of their schedule.
    pub committed_after_a_loss: u64,
    /// The changes of voters that were committed, the first configuration not counted.
    pub changes: u64,
    /// The reads that were served.
    pub reads: u64,
    /// How often a leader was asked for reads while an answer to its last round was under way and
    /// others had committed an entry that it did not know of.
    // D-297
    pub overtaken: u64,
    /// How often that answer was to a heartbeat that a tick had sent, and the clock still read what
    /// it had read when that left.
    // D-297
    pub at_its_reading: u64,
    /// The stores that got their vote back.
    // D-315
    pub votes_again: u64,
    /// The leaders that needed the yes of a store built after a loss: without those, too few had voted for them.
    // D-315
    pub elected_by_told: u64,
    /// The leaders that ran on such a store themselves.
    // D-315
    pub told_leaders: u64,
    /// The answers without the mark that a leader took from a lost store after it had heard the next one's mark.
    // D-315
    pub overheard: u64,
    /// The changes that a leader took and that keep a server which answers without a store.
    // D-317
    pub kept_bare: u64,
    /// The joint entries that take such a server out.
    // D-317
    pub let_go: u64,
    /// The joint entries that keep one.
    // D-317
    pub went_past: u64,
    /// The changes that were given up for a voter in force that is silent or has no store.
    // D-317
    pub given_up: u64,
}

impl Tally {
    /// Adds what other schedules did.
    pub fn add(&mut self, other: &Self) {
        self.schedules += other.schedules;
        self.losses += other.losses;
        self.fences += other.fences;
        self.words += other.words;
        self.committed_after_a_loss += other.committed_after_a_loss;
        self.changes += other.changes;
        self.reads += other.reads;
        self.overtaken += other.overtaken;
        self.at_its_reading += other.at_its_reading;
        self.votes_again += other.votes_again;
        self.elected_by_told += other.elected_by_told;
        self.told_leaders += other.told_leaders;
        self.overheard += other.overheard;
        self.kept_bare += other.kept_bare;
        self.let_go += other.let_go;
        self.went_past += other.went_past;
        self.given_up += other.given_up;
    }
}

/// A small generator, so that a schedule is a number and the same everywhere.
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
        usize::try_from(self.below(length as u64)).expect("small")
    }

    fn one_of(&mut self, of: &[u64]) -> Option<u64> {
        (!of.is_empty()).then(|| of[self.at(of.len())])
    }

    /// Two of these or more.
    fn some(&mut self, of: &[u64]) -> Vec<u64> {
        loop {
            let some: Vec<u64> = of.iter().copied().filter(|_| self.one_in(2)).collect();
            if some.len() > 1 {
                return some;
            }
        }
    }

    /// `n` of these.
    fn pick(&mut self, of: &[u64], n: usize) -> Vec<u64> {
        let mut left = of.to_vec();
        while left.len() > n {
            let at = self.at(left.len());
            left.remove(at);
        }
        left
    }
}

impl Group {
    /// Time passes for these servers. Most of what is under way between them arrives, in an
    /// order that the dice choose, and some of it twice. Of the rest a third is lost, and the
    /// others stay under way for any later moment.
    fn pass_at_random(&mut self, among: &[u64], ticks: u64, dice: &mut Dice) {
        for _ in 0..ticks {
            self.time(TICK);
            for &id in among {
                self.tick(id, 1);
            }
            for _ in 0..40 {
                let ready: Vec<usize> = self
                    .wire
                    .iter()
                    .enumerate()
                    .filter(|(_, (from, to, _))| among.contains(from) && among.contains(to))
                    .map(|(at, _)| at)
                    .collect();
                if ready.is_empty() || dice.one_in(60) {
                    break;
                }
                let at = if dice.one_in(4) {
                    ready[dice.at(ready.len())]
                } else {
                    ready[0]
                };
                let (from, to, message) = self.wire.remove(at);
                if dice.one_in(40) {
                    self.wire.push((from, to, message.clone()));
                }
                self.a_moment(dice);
                self.deliver(from, to, message);
            }
        }
        self.wire.retain(|_| !dice.one_in(3));
        let over = self.wire.len().saturating_sub(60);
        self.wire.drain(..over);
    }

    /// Where no lease answers reads, a message or a read can come at the reading of the one before.
    // D-297
    fn a_moment(&mut self, dice: &mut Dice) {
        if self.shares && dice.one_in(2) {
            self.time(1);
        }
    }

    /// The answers to appends of `leader`'s come late. It is asked for a read, or its ticks send a
    /// heartbeat, and the appends reach each of the others or not. Their answers stay under way while time passes among the others,
    /// who may elect a leader, and that one appends `write`. Then `leader` is asked for more reads,
    /// and the answers arrive, in an order that the dice choose. True if one was under way when
    /// `leader`, still in office, was asked, and somebody knew of a commit that it did not know of. The
    /// second is true if that was so of a heartbeat, at the very reading at which it had left.
    // D-297: the answer to a round says nothing of a read that came after the round had left.
    fn answers_come_late(
        &mut self,
        leader: u64,
        all: &[u64],
        write: &str,
        dice: &mut Dice,
    ) -> (bool, bool) {
        let before = std::mem::take(&mut self.wire);
        let heartbeat = dice.one_in(2);
        if heartbeat {
            for _ in 0..self.core(leader).config().heartbeat_ticks {
                self.time(TICK);
                self.tick(leader, 1);
            }
        } else {
            self.read(leader);
        }
        let left = self.clock;
        for (from, to, message) in std::mem::take(&mut self.wire) {
            if dice.one_in(2) {
                self.a_moment(dice);
                self.deliver(from, to, message);
            }
        }
        let mut answers = std::mem::replace(&mut self.wire, before);
        let others: Vec<u64> = all.iter().copied().filter(|&id| id != leader).collect();
        let ticks = 1 + dice.below(CALM);
        self.pass_at_random(&others, ticks, dice);
        if let Some(successor) = self.newest_leader(&others) {
            self.propose(successor, write);
            self.pass_at_random(&others, ticks, dice);
        }
        let known = self.committed.keys().next_back().copied().unwrap_or(0);
        let overtaken =
            !answers.is_empty() && self.leads(leader) && self.core(leader).commit() < known;
        let at_its_reading = overtaken && heartbeat && self.clock == left;
        for _ in 0..=dice.below(3) {
            self.read(leader);
            self.a_moment(dice);
        }
        while !answers.is_empty() {
            let (from, to, message) = answers.remove(dice.at(answers.len()));
            self.a_moment(dice);
            self.deliver(from, to, message);
        }
        (overtaken, at_its_reading)
    }

    /// Does this to a server, and what is under way to it reaches its new process.
    fn keeping_the_wire(&mut self, act: impl FnOnce(&mut Self)) {
        let wire = std::mem::take(&mut self.wire);
        act(self);
        self.wire = wire;
    }

    /// Time passes for these servers and everything between them arrives. False if two of
    /// them answer each other without end.
    fn rests(&mut self, among: &[u64], ticks: u64) -> bool {
        for _ in 0..ticks {
            self.time(TICK);
            for &id in among {
                self.tick(id, 1);
            }
            let mut delivered = 0;
            while let Some(at) = self
                .wire
                .iter()
                .position(|(from, to, _)| among.contains(from) && among.contains(to))
            {
                if delivered == ENDLESS {
                    return false;
                }
                delivered += 1;
                let (from, to, message) = self.wire.remove(at);
                self.deliver(from, to, message);
            }
        }
        true
    }

    /// The leader of the highest term.
    fn newest_leader(&self, all: &[u64]) -> Option<u64> {
        let leaders = all.iter().copied().filter(|&id| self.leads(id));
        leaders.max_by_key(|&id| self.core(id).term())
    }

    /// Whether `id` may lose its store: no more than a minority of `voters` is without a vote after it. Where such a
    /// store never votes again nothing is asked.
    // D-315
    fn can_lose(&self, id: u64, voters: usize) -> bool {
        let silent = |&other: &u64| other != id && self.silent(other);
        !self.again || self.stores.keys().copied().filter(silent).count() < (voters - 1) / 2
    }

    /// The same where a change can ask for fewer voters. More than a minority is without a vote after it of no set of voters
    /// that a server has in force, and of none for which a leader has a change under way: that one can come into force at any
    /// moment, and no leader can know of a loss of which nobody has told it.
    // D-317
    fn can_lose_in_each_set(&self, id: u64) -> bool {
        self.cores.iter().all(|(leader, core)| {
            let sets = core.membership();
            let wanted = core.change_id().and_then(|_| self.wanted.get(leader));
            let without = |server: &&ServerId| server.0 == id || self.silent(server.0);
            [Some(&sets.voters), sets.new_voters.as_ref(), wanted]
                .into_iter()
                .flatten()
                .all(|set| match set.iter().filter(without).count() {
                    0 => true,
                    silent => 2 * silent < set.len(),
                })
        })
    }

    /// How many leaders had too few votes without those of stores that vote again, and how many ran on such a store.
    /// `voters` is how many each configuration has.
    // D-315
    fn elections(&self, voters: usize) -> (u64, u64) {
        let mut told: BTreeSet<u64> = BTreeSet::new();
        let mut votes: BTreeMap<(u64, u64), BTreeSet<u64>> = BTreeMap::new();
        let (mut by_told, mut on_told) = (0, 0);
        for event in &self.events {
            match event {
                TraceEvent::RaftRefused { server, .. } => {
                    told.remove(server);
                }
                TraceEvent::RaftVotesAgain { server, .. } => {
                    told.insert(*server);
                }
                TraceEvent::RaftVote {
                    server,
                    term,
                    candidate,
                    granted: true,
                    pre: false,
                    ..
                } if server != candidate && !told.contains(server) => {
                    votes
                        .entry((*term, *candidate))
                        .or_default()
                        .insert(*server);
                }
                TraceEvent::RaftLeader { server, term, .. } => {
                    let others = votes.get(&(*term, *server)).map_or(0, BTreeSet::len);
                    by_told += u64::from(others < voters / 2);
                    on_told += u64::from(told.contains(server));
                }
                _ => {}
            }
        }
        (by_told, on_told)
    }

    /// What becomes of the group once these servers hear each other again.
    fn end(&mut self, among: &[u64]) -> End {
        self.wire.clear();
        for _ in 0..TRIES {
            if !self.rests(among, WINDOW) {
                return End::Endless;
            }
            let Some(leader) = self.newest_leader(among) else {
                continue;
            };
            self.propose(leader, "at last");
            let wants = self.core(leader).last_index();
            if !self.rests(among, WINDOW) {
                return End::Endless;
            }
            if self.leads(leader) && self.core(leader).commit() >= wants {
                return End::GoesOn;
            }
        }
        End::StandsStill
    }
}

/// What becomes of a group whose servers hear each other again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// A leader commits a new write.
    GoesOn,
    StandsStill,
    /// Two servers answer each other without end.
    Endless,
}

/// One schedule: the group at its end, what was done, and the verdict. `say` takes every step
/// and the servers after it.
fn schedule(
    world: World,
    variants: Variants,
    number: u64,
    mut say: impl FnMut(&str, &Group),
) -> (Group, Tally, Result<(), String>) {
    let mut dice = Dice(number);
    let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
    let numbers = dice.below(1 << 40);
    let mut group = Group::numbered(world.voters, world.spares, variants, world.shares, numbers);
    if world.again {
        // D-315: a core reads both switches at its start.
        (group.names, group.again) = (true, true);
        all.iter().for_each(|&id| group.restart(id));
    }
    group.pass_at_random(&all, CALM, &mut dice);
    let mut losses = 0;
    let mut before = None;
    let mut writes = 0;
    let (mut overtaken, mut at_its_reading) = (0, 0);
    let mut kept_bare = 0;
    let kinds = match (world.late, world.bare) {
        (true, _) => 24,
        (_, true) => 27,
        _ => 20,
    };
    for _ in 0..8 + dice.below(20) {
        // D-297: in some steps the clock stands still.
        group.stands = world.shares && dice.one_in(3);
        let leaders: Vec<u64> = all.iter().copied().filter(|&id| group.leads(id)).collect();
        let leader = dice.one_of(&leaders);
        let any = dice.one_of(&all).expect("a server");
        let loses = losses < world.losses
            && if world.bare {
                group.can_lose_in_each_set(any)
            } else {
                group.can_lose(any, world.voters.len())
            };
        let what = match (dice.below(kinds), leader) {
            (0..=9, _) => {
                let among = dice.some(&all);
                let most = if dice.one_in(2) { 5 } else { CALM };
                let ticks = 1 + dice.below(most);
                group.pass_at_random(&among, ticks, &mut dice);
                format!("{ticks} ticks pass among {among:?}")
            }
            (10..=12, Some(leader)) => {
                writes += 1;
                group.propose(leader, &format!("w{writes}"));
                format!("server {leader} appends w{writes}")
            }
            (13..=14, _) if loses && !group.bare.contains_key(&any) => {
                before = before.or(Some(group.committed.len()));
                group.keeping_the_wire(|group| group.lose(any));
                losses += 1;
                format!("server {any} loses its store")
            }
            (15, _) if world.restarts && dice.one_in(2) => {
                group.crashes = Some(any);
                format!("server {any} will crash before its next batch is durable")
            }
            (15, _) if world.restarts => {
                group.keeping_the_wire(|group| group.restart(any));
                format!("server {any} restarts")
            }
            (16, Some(leader)) if !world.spares.is_empty() => {
                let voters = dice.pick(&all, world.voters.len());
                group.step(leader, Input::Change(ids(&voters)));
                format!("server {leader} is asked for the voters {voters:?}")
            }
            (17, Some(leader)) if world.transfers => {
                group.step(leader, Input::Transfer(ServerId(any)));
                format!("server {leader} is asked to hand over to {any}")
            }
            (18..=19, Some(leader)) if world.reads => {
                let together = if world.shares { 1 + dice.below(3) } else { 1 };
                for _ in 0..together {
                    group.a_moment(&mut dice);
                    group.read(leader);
                }
                format!("server {leader} is asked for {together} reads")
            }
            // D-317
            (20..=22, _) if world.bare && group.bare.contains_key(&any) => {
                group.keeping_the_wire(|group| group.gets_a_store(any));
                format!("server {any} gets its next store")
            }
            (20..=22, _) if world.bare && loses => {
                before = before.or(Some(group.committed.len()));
                group.keeping_the_wire(|group| group.without_a_store(any));
                losses += 1;
                format!("server {any} loses its store and answers without one")
            }
            (23..=25, Some(leader)) if world.bare => {
                let fewer = usize::from(dice.one_in(2));
                let voters = dice.pick(&all, world.voters.len() - fewer);
                let was = group.core(leader).changing();
                group.step(leader, Input::Change(ids(&voters)));
                let taken = !was && group.core(leader).changing();
                let bare = voters.iter().any(|id| group.bare.contains_key(id));
                kept_bare += u64::from(taken && bare);
                format!("server {leader} is asked for the voters {voters:?}")
            }
            (26, Some(leader)) if world.bare && any != leader => {
                let others: Vec<u64> = all.iter().copied().filter(|&id| id != any).collect();
                let ended = group.rests(&others, 21 * WINDOW);
                assert!(ended, "two servers answer each other without end");
                format!("server {any} is silent for {} ticks", 21 * WINDOW)
            }
            (20.., Some(leader)) if world.late => {
                writes += 1;
                let write = format!("w{writes}");
                let (was, still) = group.answers_come_late(leader, &all, &write, &mut dice);
                overtaken += u64::from(was);
                at_its_reading += u64::from(still);
                format!("the answers to a round of server {leader} come late, overtaken: {was}")
            }
            _ => continue,
        };
        say(&what, &group);
        if group.twice.is_some() {
            break;
        }
    }
    group.crashes = None;
    group.pass_at_random(&all, CALM, &mut dice);
    say("everybody hears everybody", &group);

    let since = |before: usize| (group.committed.len() - before) as u64;
    let stable =
        |entry: &Payload| matches!(entry, Payload::Config(config) if config.new_voters.is_none());
    let committed = group.committed.values();
    group.stands = false;
    let again = |event: &&TraceEvent| matches!(event, TraceEvent::RaftVotesAgain { .. });
    let votes_again = group.events.iter().filter(again).count() as u64;
    let (elected_by_told, told_leaders) = group.elections(world.voters.len());
    let tally = Tally {
        schedules: 1,
        losses,
        fences: group.fences() as u64,
        words: group.words() as u64,
        committed_after_a_loss: before.map_or(0, since),
        changes: committed
            .filter(|(_, entry)| stable(&entry.payload))
            .count() as u64,
        reads: group.served.len() as u64,
        overtaken,
        at_its_reading,
        votes_again,
        elected_by_told,
        told_leaders,
        overheard: group.overheard,
        kept_bare,
        let_go: group.let_go,
        went_past: group.went_past,
        given_up: group.given_up,
    };
    let verdict = group.verdict();
    (group, tally, verdict)
}

/// Schedules of one world.
#[derive(Clone, Debug, Default)]
pub struct Runs {
    /// What they did.
    pub tally: Tally,
    /// Those that broke, by their numbers, with what was wrong.
    pub broken: Vec<(u64, String)>,
}

impl Runs {
    /// Adds the schedules of `other`.
    pub fn add(&mut self, other: Self) {
        self.tally.add(&other.tally);
        self.broken.extend(other.broken);
    }

    /// The kinds of what was wrong, with how many of each.
    #[must_use]
    pub fn kinds(&self) -> BTreeMap<&str, u64> {
        let mut kinds = BTreeMap::new();
        for (_, why) in &self.broken {
            let kind = if why.contains("is committed twice") {
                TWICE
            } else {
                why.split(':').next().unwrap_or_default()
            };
            *kinds.entry(kind).or_insert(0) += 1;
        }
        kinds
    }
}

/// The kind of a run that committed two entries at one index.
pub const TWICE: &str = "two entries at one index";

/// Runs the schedules with these numbers.
#[must_use]
pub fn run(world: World, variants: Variants, numbers: Range<u64>) -> Runs {
    let mut runs = Runs::default();
    for number in numbers {
        let (_, tally, verdict) = schedule(world, variants, number, |_, _| ());
        runs.tally.add(&tally);
        if let Err(why) = verdict {
            runs.broken.push((number, why));
        }
    }
    runs
}

/// One schedule once more, every step of it and the servers after it, for the output of the
/// test that found it.
#[must_use]
pub fn replay(world: World, variants: Variants, number: u64) -> String {
    let mut lines = format!("{}, schedule {number}, {variants:?}\n", world.name);
    let (.., verdict) = schedule(world, variants, number, |what, group| {
        lines.push_str(&format!("{what}\n{}", group.show()));
    });
    lines.push_str(&format!("{verdict:?}"));
    lines
}

/// What became of groups after a schedule, once everybody heard everybody again.
#[derive(Clone, Debug, Default)]
pub struct Ends {
    /// The groups in which a minority of the voters had lost a store and a leader committed a
    /// new write.
    pub went_on: u64,
    /// The groups in which more than a minority had lost a store. Nothing is asked of them but
    /// an end.
    pub beyond: u64,
    /// The schedules after which a group that lost a minority of its stores stood still, or in
    /// which two servers answered each other without end.
    pub wrong: Vec<(u64, String)>,
    /// What the schedules did before that, and those that broke by then.
    // D-317
    pub runs: Runs,
}

/// Runs the schedules with these numbers and then lets everybody hear everybody. A group in
/// which a minority of the voters lost a store commits a new write. The changes of voters that
/// the worlds draw keep their number. One to fewer voters has a directed schedule
/// (`a_change_to_fewer_voters_waits_for_the_open_fence_of_a_voter_that_stays` in this module's
/// tests).
#[must_use]
pub fn ends(world: World, variants: Variants, numbers: Range<u64>) -> Ends {
    let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
    let minority = (world.voters.len() - 1) / 2;
    let mut ends = Ends::default();
    for number in numbers {
        let (mut group, tally, verdict) = schedule(world, variants, number, |_, _| ());
        ends.runs.tally.add(&tally);
        if let Err(why) = verdict {
            ends.runs.broken.push((number, why));
        }
        let lost = all.iter().filter(|&&id| group.silent(id)).count();
        match group.end(&all) {
            End::Endless => ends.wrong.push((number, "answers without end".to_owned())),
            // D-317: there a store is lost only where the group can go on without its vote.
            _ if lost > minority && !world.bare => ends.beyond += 1,
            End::GoesOn => ends.went_on += 1,
            End::StandsStill => ends
                .wrong
                .push((number, format!("no commit\n{}", group.show()))),
        }
    }
    ends
}

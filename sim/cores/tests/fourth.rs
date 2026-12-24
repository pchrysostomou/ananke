//! The fourth review's schedules (D-212): a change of voters, moment by moment, with a few
//! things done to it, what must hold at every moment of it, and that it ends.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Raft, Role, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::{Index, Payload, ServerId, Term};

use super::{Group, HEARTBEAT, TICK, WINDOW, ids};
use crate::{seeds, sweep};

/// A run that has not ended so many ticks after the last thing was done to it stands still.
const LIMIT: u64 = 400;
/// So many deliveries between two ticks have no end.
const ENDLESS: usize = 3_000;

/// What is done to a run. Server 0 stands for whoever leads in the highest term then.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Act {
    /// Its store is lost, and so is what is under way to it.
    Lose(u64),
    /// Its store is lost. What is under way to it reaches the new one.
    LoseKeeping(u64),
    Restart(u64),
    /// It crashes before its next batch is durable.
    Crash(u64),
    /// For so many ticks what is sent from it or to it is lost.
    Cut(u64, u64),
    /// For so many ticks what is sent from it or to it waits.
    Away(u64, u64),
    /// The same, and its own clock stands still.
    Asleep(u64, u64),
    /// The next message from the one to the other comes so many moments late.
    Hold(u64, u64, usize),
    /// The next message from the one to the other comes again so many moments later.
    Twice(u64, u64, usize),
    /// The next message from the one to the other is lost.
    Drop(u64, u64),
    Transfer(u64),
    Write,
}

#[derive(Clone, Copy, Debug)]
struct World {
    name: &'static str,
    voters: &'static [u64],
    spares: &'static [u64],
    /// What the operator asks for, one after the other.
    targets: &'static [&'static [u64]],
}

const MOVE: World = World {
    name: "move",
    voters: &[1, 2, 3],
    spares: &[4],
    targets: &[&[1, 2, 4]],
};
const LEADER_OUT: World = World {
    name: "leader out",
    targets: &[&[2, 3, 4]],
    ..MOVE
};
const ADD: World = World {
    name: "add",
    targets: &[&[1, 2, 3, 4]],
    ..MOVE
};
const THERE_AND_BACK: World = World {
    name: "there and back",
    targets: &[&[1, 2, 4], &[1, 2, 3], &[1, 2, 4]],
    ..MOVE
};
const TWO_OF_THREE: World = World {
    name: "two of three",
    spares: &[4, 5],
    targets: &[&[1, 4, 5]],
    ..MOVE
};
const TWO_OF_FIVE: World = World {
    name: "two of five",
    voters: &[1, 2, 3, 4, 5],
    spares: &[6, 7],
    targets: &[&[1, 2, 3, 6, 7]],
};
const ONE_VOTER: World = World {
    name: "one voter",
    voters: &[1],
    spares: &[4],
    targets: &[&[1, 4]],
};
const WORLDS: [World; 7] = [
    MOVE,
    LEADER_OUT,
    ADD,
    THERE_AND_BACK,
    TWO_OF_THREE,
    TWO_OF_FIVE,
    ONE_VOTER,
];

impl World {
    fn all(&self) -> Vec<u64> {
        self.voters.iter().chain(self.spares).copied().collect()
    }

    /// Everything that may be done to a run of it.
    fn acts(&self) -> Vec<Act> {
        let mut acts = Vec::new();
        for &a in self.spares {
            acts.extend([
                Act::Lose(a),
                Act::LoseKeeping(a),
                Act::Restart(a),
                Act::Crash(a),
                Act::Cut(a, 3),
                Act::Cut(a, 30),
                Act::Away(a, 3),
                Act::Away(a, 30),
                Act::Asleep(a, 30),
                Act::Drop(0, a),
                Act::Drop(a, 0),
            ]);
            for moments in [2, 9, 30, 90] {
                acts.extend([
                    Act::Hold(0, a, moments),
                    Act::Hold(a, 0, moments),
                    Act::Twice(0, a, moments),
                    Act::Twice(a, 0, moments),
                ]);
            }
        }
        acts.extend([
            Act::Restart(0),
            Act::Crash(0),
            Act::Cut(0, 30),
            Act::Away(0, 30),
            Act::Asleep(0, 30),
            Act::Write,
        ]);
        for &o in &self.voters[1..] {
            acts.extend([
                Act::Lose(o),
                Act::Restart(o),
                Act::Crash(o),
                Act::Cut(o, 30),
                Act::Away(o, 30),
                Act::Asleep(o, 30),
                Act::Transfer(o),
                Act::Hold(o, 0, 9),
                Act::Hold(0, o, 9),
            ]);
        }
        acts
    }

    /// The losses of an arriving server.
    fn losses(&self) -> Vec<Act> {
        let both = |&a: &u64| [Act::Lose(a), Act::LoseKeeping(a)];
        self.spares.iter().flat_map(both).collect()
    }
}

fn same(set: &[ServerId], other: &[u64]) -> bool {
    let mut set: Vec<u64> = set.iter().map(|server| server.0).collect();
    let mut other = other.to_vec();
    set.sort_unstable();
    other.sort_unstable();
    set == other
}

/// What the runs did.
#[derive(Clone, Debug, Default)]
struct Tally {
    runs: u64,
    ended: u64,
    /// Those of which no end is asked: too many stores were lost for an election.
    beyond: u64,
    /// Those that stand still for #349's reason.
    left_out: u64,
    /// Those that wait for a snapshot that nobody streams here.
    fed: u64,
    losses: u64,
    fences: u64,
    words: u64,
    joints: u64,
    /// Joint entries for a server whose loss the leader had heard of.
    joints_after_a_mark: u64,
    /// How many times a bare majority went on alone from the joint entry on.
    forks: u64,
    /// Fences behind a store that had the word already, and those of them that were raised
    /// with the server among the voters in force.
    told_again: u64,
    told_again_as_voter: u64,
    /// The most ticks from the last act to the end, with the number.
    longest: (u64, u64),
    /// The most no-ops in a log at the end, with the number.
    noops: (u64, u64),
    broken: Vec<(u64, String)>,
}

impl Tally {
    fn add(&mut self, other: Self) {
        self.runs += other.runs;
        self.ended += other.ended;
        self.beyond += other.beyond;
        self.left_out += other.left_out;
        self.fed += other.fed;
        self.losses += other.losses;
        self.fences += other.fences;
        self.words += other.words;
        self.joints += other.joints;
        self.joints_after_a_mark += other.joints_after_a_mark;
        self.forks += other.forks;
        self.told_again += other.told_again;
        self.told_again_as_voter += other.told_again_as_voter;
        self.longest = self.longest.max(other.longest);
        self.noops = self.noops.max(other.noops);
        self.broken.extend(other.broken);
    }

    fn kinds(&self) -> BTreeMap<String, u64> {
        let mut kinds = BTreeMap::new();
        for (_, why) in &self.broken {
            let kind = if why.contains("is committed twice") {
                "two entries at one index".to_owned()
            } else {
                why.split(':').next().unwrap_or_default().to_owned()
            };
            *kinds.entry(kind).or_insert(0) += 1;
        }
        kinds
    }
}

#[derive(Clone)]
struct Run {
    world: World,
    group: Group,
    all: Vec<u64>,
    now: usize,
    ticks: u64,
    late: Vec<(usize, (u64, u64, Message))>,
    cut: BTreeMap<u64, u64>,
    away: BTreeMap<u64, u64>,
    asleep: BTreeMap<u64, u64>,
    held: Vec<(u64, u64, Message)>,
    tricks: Vec<Act>,
    goal: usize,
    /// How many of the events have been looked at.
    seen: usize,
    /// For a leader, its term and a server: the leader's last index when its last answer with
    /// the mark came, and whether an answer without it has acknowledged a later one since.
    marks: BTreeMap<(u64, Term, u64), (Index, bool)>,
    /// The leader that has just appended a joint entry.
    joint: Option<u64>,
    /// Whether a leader was asked to hand over. No bare majority is tried after that.
    handed: bool,
    /// Whether a leader was refused at index 0 by a server that holds a log, as one of a later
    /// term refuses an old append. It then wants to stream a snapshot, and nobody does here.
    fed: bool,
    /// Where it is there, messages overtake each other as it says.
    dice: Option<Dice>,
    deliveries: usize,
    wrong: Option<String>,
    tally: Tally,
    /// Whether every moment is written down, and what is written.
    tells: bool,
    lines: String,
}

impl Run {
    fn new(world: World, variants: Variants, numbers: u64) -> Self {
        let mut group = Group::numbered(world.voters, world.spares, variants, numbers);
        let first = world.voters[0];
        group.elect(first, world.voters);
        group.propose(first, "a");
        group.settle(world.voters);
        group.beat(first, world.voters);
        assert_eq!(group.core(first).commit(), 2, "a no-op and a write");
        group.wire.clear();
        let seen = group.events.len();
        Self {
            world,
            group,
            all: world.all(),
            now: 0,
            ticks: 0,
            late: Vec::new(),
            cut: BTreeMap::new(),
            away: BTreeMap::new(),
            asleep: BTreeMap::new(),
            held: Vec::new(),
            tricks: Vec::new(),
            goal: 0,
            seen,
            marks: BTreeMap::new(),
            joint: None,
            handed: false,
            fed: false,
            dice: None,
            deliveries: 0,
            wrong: None,
            tally: Tally::default(),
            tells: false,
            lines: String::new(),
        }
    }

    fn say(&mut self, what: impl FnOnce(&Self) -> String) {
        if self.tells {
            let line = what(&*self);
            let _ = writeln!(self.lines, "{:4} tick {:3}: {line}", self.now, self.ticks);
        }
    }

    fn leader(&self) -> Option<u64> {
        let leaders = self.all.iter().copied().filter(|&id| self.group.leads(id));
        leaders.max_by_key(|&id| self.group.core(id).term())
    }

    fn who(&self, id: u64) -> u64 {
        if id == 0 {
            self.leader().unwrap_or(self.world.voters[0])
        } else {
            id
        }
    }

    fn apply(&mut self, act: &Act) {
        self.say(|_| format!("{act:?}"));
        match *act {
            Act::Lose(id) => {
                self.tally.losses += 1;
                self.group.lose(id);
            }
            Act::LoseKeeping(id) => {
                self.tally.losses += 1;
                let wire = std::mem::take(&mut self.group.wire);
                self.group.lose(id);
                self.group.wire = wire;
            }
            Act::Restart(id) => {
                let id = self.who(id);
                self.group.restart(id);
            }
            Act::Crash(id) => self.group.crashes = Some(self.who(id)),
            Act::Cut(id, ticks) => {
                let id = self.who(id);
                self.cut.insert(id, self.ticks + ticks);
            }
            Act::Away(id, ticks) => {
                let id = self.who(id);
                self.away.insert(id, self.ticks + ticks);
            }
            Act::Asleep(id, ticks) => {
                let id = self.who(id);
                self.away.insert(id, self.ticks + ticks);
                self.asleep.insert(id, self.ticks + ticks);
            }
            Act::Hold(from, to, moments) => {
                let act = Act::Hold(self.who(from), self.who(to), moments);
                self.tricks.push(act);
            }
            Act::Twice(from, to, moments) => {
                let act = Act::Twice(self.who(from), self.who(to), moments);
                self.tricks.push(act);
            }
            Act::Drop(from, to) => {
                let act = Act::Drop(self.who(from), self.who(to));
                self.tricks.push(act);
            }
            Act::Transfer(to) => {
                self.handed = true;
                if let Some(leader) = self.leader() {
                    self.group.step(leader, Input::Transfer(ServerId(to)));
                }
            }
            Act::Write => {
                if let Some(leader) = self.leader() {
                    self.group.propose(leader, "w");
                }
            }
        }
        self.look();
    }

    /// One message arrives, or a tick passes where none is under way.
    fn moment(&mut self, asks: bool) {
        self.now += 1;
        if let Some(at) = self.late.iter().position(|(due, _)| *due <= self.now) {
            let (_, (from, to, message)) = self.late.remove(at);
            if self.cut.get(&from) != Some(&u64::MAX) && self.cut.get(&to) != Some(&u64::MAX) {
                self.deliver(from, to, message, true);
            }
            return;
        }
        while !self.group.wire.is_empty() {
            let length = self.group.wire.len() as u64;
            let at = self.dice.as_mut().map_or(0, |dice| {
                if dice.below(4) == 0 {
                    dice.below(length)
                } else {
                    0
                }
            });
            let at = usize::try_from(at).expect("small");
            let (from, to, message) = self.group.wire.remove(at);
            if self.cut.contains_key(&from) || self.cut.contains_key(&to) {
                continue;
            }
            if self.away.contains_key(&from) || self.away.contains_key(&to) {
                self.held.push((from, to, message));
                continue;
            }
            let trick = self.tricks.iter().position(|trick| match trick {
                Act::Hold(a, b, _) | Act::Twice(a, b, _) | Act::Drop(a, b) => {
                    (*a, *b) == (from, to)
                }
                _ => false,
            });
            if let Some(at) = trick {
                match self.tricks.remove(at) {
                    Act::Hold(_, _, moments) => {
                        self.late.push((self.now + moments, (from, to, message)));
                        continue;
                    }
                    Act::Twice(_, _, moments) => {
                        self.late
                            .push((self.now + moments, (from, to, message.clone())));
                    }
                    _ => continue,
                }
            }
            self.deliver(from, to, message, false);
            return;
        }
        self.tick(asks);
    }

    fn tick(&mut self, asks: bool) {
        self.deliveries = 0;
        self.ticks += 1;
        self.group.clock += TICK;
        let ticks = self.ticks;
        self.cut.retain(|_, until| *until > ticks);
        self.away.retain(|_, until| *until > ticks);
        self.asleep.retain(|_, until| *until > ticks);
        for sent in std::mem::take(&mut self.held) {
            if self.away.contains_key(&sent.0) || self.away.contains_key(&sent.1) {
                self.held.push(sent);
            } else {
                self.group.wire.push(sent);
            }
        }
        for id in self.all.clone() {
            if !self.asleep.contains_key(&id) {
                self.group.tick(id, 1);
                self.look();
            }
        }
        if asks {
            self.ask();
        }
    }

    /// The operator asks the newest leader for the voters it wants, if no change is under way.
    fn ask(&mut self) {
        let Some(leader) = self.leader() else {
            return;
        };
        let core = self.group.core(leader);
        if self.asleep.contains_key(&leader) || core.changing() {
            return;
        }
        if same(&core.membership().voters, self.world.targets[self.goal]) {
            if self.goal + 1 == self.world.targets.len() {
                return;
            }
            self.goal += 1;
        }
        let target = self.world.targets[self.goal];
        self.say(|_| format!("server {leader} is asked for {target:?}"));
        self.group.step(leader, Input::Change(ids(target)));
        self.look();
    }

    fn deliver(&mut self, from: u64, to: u64, message: Message, late: bool) {
        self.deliveries += 1;
        if self.deliveries > ENDLESS && self.wrong.is_none() {
            self.wrong = Some("answers without end".to_owned());
        }
        if let Message::AppendEntriesResponse {
            term,
            success,
            match_index,
            reseeded,
            prev_index,
            ..
        } = &message
        {
            let core = self.group.core(to);
            if !*success && *prev_index == 0 && core.role() == Role::Leader && core.term() == *term
            {
                self.fed = true;
            }
            if core.role() == Role::Leader && core.term() == *term {
                let key = (to, *term, from);
                if *reseeded {
                    self.marks.insert(key, (core.last_index(), false));
                } else if *success
                    && let Some((floor, confirmed)) = self.marks.get_mut(&key)
                    && *match_index > *floor
                {
                    *confirmed = true;
                }
            }
        }
        let what = if self.tells {
            told(&message)
        } else {
            String::new()
        };
        self.group.deliver(from, to, message);
        self.say(|run| {
            let late = if late { " (late)" } else { "" };
            let core = run.group.core(to);
            format!(
                "{from}>{to}{late} {what} | {to}: {:?} t{} last {} commit {}",
                core.role(),
                core.term(),
                core.last_index(),
                core.commit()
            )
        });
        self.look();
    }

    fn look(&mut self) {
        let mut joint = None;
        for event in &self.group.events[self.seen..] {
            match event {
                TraceEvent::RaftConfig {
                    server,
                    old,
                    new,
                    joint: true,
                    ..
                } if self.group.leads(*server) => {
                    joint = Some((*server, old.clone(), new.clone()));
                }
                TraceEvent::RaftFenced {
                    server, follower, ..
                } if self.group.core(*follower).settled() => {
                    self.tally.told_again += 1;
                    let voter = self
                        .group
                        .core(*server)
                        .membership()
                        .is_voter(ServerId(*follower));
                    self.tally.told_again_as_voter += u64::from(voter);
                }
                _ => {}
            }
        }
        self.seen = self.group.events.len();
        if let Some((leader, old, new)) = joint {
            self.joint = Some(leader);
            self.tally.joints += 1;
            let term = self.group.core(leader).term();
            let arriving = new.iter().filter(|id| !old.contains(id));
            let mut marked = 0;
            for &id in arriving {
                match self.marks.get(&(leader, term, id)) {
                    Some((floor, false)) => {
                        let why = format!(
                            "an early joint entry: server {leader} brings in server {id}, whose \
                             last mark came at index {floor}, and nothing after that is \
                             acknowledged without the mark"
                        );
                        self.wrong.get_or_insert(why);
                    }
                    Some(_) => marked = 1,
                    None => {}
                }
            }
            self.tally.joints_after_a_mark += marked;
            self.say(|_| format!("server {leader} appended the joint entry {old:?} {new:?}"));
        }
        if self.wrong.is_none() {
            self.wrong = self.group.twice.clone();
        }
        if self.wrong.is_none() {
            self.wrong = self.electable();
        }
        if self.wrong.is_none() {
            self.wrong = self.may_commit();
        }
    }

    /// The first committed entry that this core does not hold.
    fn lacks(&self, core: &Raft) -> Option<Index> {
        self.group
            .committed
            .iter()
            .find(|(index, (_, entry))| core.entry(**index) != Some(entry))
            .map(|(index, _)| *index)
    }

    /// A server that a majority would elect as the logs are, and that lacks a committed entry.
    fn electable(&self) -> Option<String> {
        for (&id, core) in &self.group.cores {
            if core.quarantined() || !core.membership().is_voter(ServerId(id)) {
                continue;
            }
            let own = (core.last_term(), core.last_index());
            let votes: Vec<ServerId> = self
                .group
                .cores
                .iter()
                .filter(|&(&other, voter)| {
                    other == id
                        || (!voter.quarantined() && (voter.last_term(), voter.last_index()) <= own)
                })
                .map(|(&other, _)| ServerId(other))
                .collect();
            if core.membership().has_majority(&votes)
                && let Some(index) = self.lacks(core)
            {
                return Some(format!(
                    "an electable server lacks what is committed: server {id} with {votes:?}, \
                     index {index}"
                ));
            }
        }
        None
    }

    /// A leader that a majority would follow as the terms are, whose log contradicts what is
    /// committed.
    fn may_commit(&self) -> Option<String> {
        for (&id, core) in &self.group.cores {
            if core.role() != Role::Leader {
                continue;
            }
            let counted: Vec<ServerId> = self
                .group
                .cores
                .iter()
                .filter(|&(&other, server)| {
                    other == id
                        || (server.term() <= core.term()
                            && (!server.quarantined() || server.settled()))
                })
                .map(|(&other, _)| ServerId(other))
                .collect();
            if core.membership().has_majority(&counted)
                && let Some(index) = self.lacks(core)
            {
                return Some(format!(
                    "a leader can commit against what is committed: server {id} with \
                     {counted:?}, index {index}"
                ));
            }
        }
        None
    }

    /// From its joint entry on, a leader goes on with every bare majority of whole or told
    /// servers, whoever else is gone for good.
    fn fork(&mut self, leader: u64) {
        let core = self.group.core(leader);
        if core.role() != Role::Leader {
            return;
        }
        let (term, membership) = (core.term(), core.membership().clone());
        let Some(new) = membership.new_voters.clone() else {
            return;
        };
        let others: Vec<u64> = self
            .all
            .iter()
            .copied()
            .filter(|&id| {
                let server = self.group.core(id);
                id != leader
                    && membership.is_voter(ServerId(id))
                    && (!server.quarantined() || server.settled())
                    && server.term() <= term
            })
            .collect();
        for mask in 0..1_u32 << others.len() {
            let mut set = vec![leader];
            set.extend(
                others
                    .iter()
                    .enumerate()
                    .filter(|&(at, _)| (mask >> at) & 1 == 1)
                    .map(|(_, &id)| id),
            );
            let enough = |set: &[u64]| membership.has_majority(&ids(set));
            let bare = (1..set.len()).all(|at| {
                let mut less = set.clone();
                less.remove(at);
                !enough(&less)
            });
            if !enough(&set) || !bare {
                continue;
            }
            self.tally.forks += 1;
            let mut fork = self.clone();
            if let Err(why) = fork.goes_on_among(leader, &set, &new) {
                if fork.fed {
                    continue;
                }
                if fork.tally.told_again > self.tally.told_again {
                    self.wrong = Some(format!(
                        "a fence behind a told store stops a bare majority: servers {set:?} from the \
                         joint entry of server {leader} on, {why}"
                    ));
                    if self.tells {
                        self.lines = fork.lines;
                    }
                    return;
                }
                self.wrong = Some(format!(
                    "a bare majority stands still: servers {set:?} from the joint entry of server \
                     {leader} on, {why}"
                ));
                if self.tells {
                    self.lines = fork.lines;
                }
                return;
            }
        }
    }

    fn goes_on_among(&mut self, leader: u64, set: &[u64], new: &[ServerId]) -> Result<(), String> {
        let among = |from: u64, to: u64| set.contains(&from) && set.contains(&to);
        self.held.retain(|(from, to, _)| among(*from, *to));
        self.group.wire.retain(|(from, to, _)| among(*from, *to));
        self.late.retain(|(_, (from, to, _))| among(*from, *to));
        self.cut.clear();
        self.away.clear();
        self.asleep.clear();
        self.tricks.clear();
        self.group.crashes = None;
        let held = std::mem::take(&mut self.held);
        self.group.wire.extend(held);
        for id in self.all.clone() {
            if !set.contains(&id) {
                self.cut.insert(id, u64::MAX);
            }
        }
        self.say(|_| format!("from here on only {set:?} hear each other"));
        let stable = |run: &Self| {
            run.group.committed.values().any(|(_, entry)| {
                matches!(&entry.payload, Payload::Config(config)
                    if config.new_voters.is_none() && config.voters == new)
            })
        };
        let runs = |run: &mut Self, ticks: u64| {
            let until = run.ticks + ticks;
            while run.ticks < until && run.wrong.is_none() {
                run.moment(false);
            }
        };
        // What is late comes first, and then four windows.
        while !self.late.is_empty() && self.wrong.is_none() {
            self.moment(false);
        }
        runs(self, 4 * WINDOW);
        if let Some(wrong) = &self.wrong {
            return Err(wrong.clone());
        }
        if !stable(self) {
            return Err(format!("the change does not end\n{}", self.group.show()));
        }
        if !new.contains(&ServerId(leader)) {
            return Ok(());
        }
        if !self.group.leads(leader) {
            return Err(format!(
                "the leader is out of office\n{}",
                self.group.show()
            ));
        }
        self.group.propose(leader, "f");
        let wants = self.group.core(leader).last_index();
        runs(self, 2 * WINDOW);
        if let Some(wrong) = &self.wrong {
            return Err(wrong.clone());
        }
        if self.group.leads(leader) && self.group.core(leader).commit() >= wants {
            Ok(())
        } else {
            Err(format!("a write does not commit\n{}", self.group.show()))
        }
    }

    /// Whether the last voters asked for are in force and everything is done and committed.
    fn over(&self) -> bool {
        self.late.is_empty()
            && self.held.is_empty()
            && self.cut.is_empty()
            && self.away.is_empty()
            && self.group.wire.is_empty()
            && self.goal + 1 == self.world.targets.len()
            && self.leader().is_some_and(|leader| {
                let core = self.group.core(leader);
                same(&core.membership().voters, self.world.targets[self.goal])
                    && !core.changing()
                    && core.commit() == core.last_index()
            })
    }

    /// Whether the servers that may vote are a majority of every set of voters here.
    fn may_elect(&self) -> bool {
        let whole: Vec<u64> = self
            .all
            .iter()
            .copied()
            .filter(|&id| !self.group.core(id).quarantined())
            .collect();
        let sets = std::iter::once(&self.world.voters).chain(self.world.targets);
        sets.into_iter().all(|set| {
            let up = set.iter().filter(|id| whole.contains(id)).count();
            up > set.len() / 2
        })
    }

    /// #349: a server holds an uncommitted configuration that leaves it out.
    fn left_out(&self) -> bool {
        self.group.cores.iter().any(|(&id, core)| {
            core.membership_index() > core.commit() && !core.membership().is_voter(ServerId(id))
        })
    }

    fn calm(&mut self, number: u64) {
        self.tricks.clear();
        self.group.crashes = None;
        let from = self.ticks;
        let mut wrote = false;
        while self.wrong.is_none() {
            if self.over() {
                if wrote {
                    self.tally.ended += 1;
                    self.tally.longest = (self.ticks - from, number);
                    break;
                }
                wrote = true;
                let leader = self.leader().expect("a leader");
                self.group.propose(leader, "z");
                self.look();
            }
            if self.ticks - from > LIMIT {
                if !self.may_elect() {
                    self.tally.beyond += 1;
                } else if self.fed {
                    self.tally.fed += 1;
                } else if self.left_out() {
                    self.tally.left_out += 1;
                } else {
                    self.wrong = Some(format!("the change does not end:\n{}", self.group.show()));
                }
                break;
            }
            self.moment(true);
            self.forks();
        }
        if self.wrong.is_none()
            && let Err(why) = self.group.verdict()
        {
            self.wrong = Some(why);
        }
    }

    fn forks(&mut self) {
        if let Some(leader) = self.joint.take()
            && self.wrong.is_none()
            && !self.handed
            && !self.fed
        {
            self.fork(leader);
        }
    }
}

/// A message in a few words.
fn told(message: &Message) -> String {
    match message {
        Message::AppendEntries {
            term,
            prev_index,
            entries,
            commit,
            settled,
            ..
        } => {
            let entries: Vec<String> = entries.iter().map(super::super::brief).collect();
            format!(
                "append t{term} after {prev_index} [{}] commit {commit}{}",
                entries.join(" "),
                if *settled { " SETTLED" } else { "" }
            )
        }
        Message::AppendEntriesResponse {
            term,
            success,
            match_index,
            incarnation,
            reseeded,
            ..
        } => format!(
            "answer t{term} {} {match_index} of store {incarnation}{}",
            if *success { "holds" } else { "refuses" },
            if *reseeded { " MARK" } else { "" }
        ),
        other => format!("{other:?}"),
    }
}

/// What is done, each at a moment.
type Plan = Vec<(usize, Act)>;

/// One run of a plan.
fn run(world: World, variants: Variants, number: u64, plan: &Plan, tells: bool) -> Run {
    let mut plan = plan.clone();
    plan.sort_by_key(|(at, _)| *at);
    let mut run = Run::new(world, variants, 1 + number % 16);
    run.tells = tells;
    // Every other schedule of those that are drawn, and none of the pairs.
    if plan.len() > 2 && number % 2 == 1 {
        run.dice = Some(Dice(number));
    }
    run.ask();
    for (at, act) in &plan {
        while run.now < *at && run.wrong.is_none() {
            run.moment(true);
            run.forks();
        }
        if run.wrong.is_some() {
            break;
        }
        run.apply(act);
    }
    run.calm(number);
    run.tally.runs = 1;
    run.tally.fences = run.group.fences() as u64;
    run.tally.words = run.group.words() as u64;
    let noops = run.group.cores.values().map(|core| {
        let noop = |entry: &&ananke_raft::types::Entry| matches!(entry.payload, Payload::Noop);
        core.log().iter().filter(noop).count() as u64
    });
    run.tally.noops = (noops.max().unwrap_or(0), number);
    if let Some(why) = &run.wrong {
        run.tally.broken.push((number, why.clone()));
    }
    run
}

/// Runs the plans with these numbers and prints what they did, with one whole run of each kind
/// that broke.
fn all_of(
    name: &str,
    world: World,
    variants: Variants,
    count: u64,
    plan: impl Fn(u64) -> Plan + Sync + Send,
) -> Tally {
    const BATCH: u64 = 50;
    let results = sweep(count.div_ceil(BATCH), |batch| {
        let mut tally = Tally::default();
        for number in batch * BATCH..((batch + 1) * BATCH).min(count) {
            tally.add(run(world, variants, number, &plan(number), false).tally);
        }
        tally
    });
    let mut tally = Tally::default();
    for result in results {
        tally.add(result);
    }
    let kinds = tally.kinds();
    let broken = std::mem::take(&mut tally.broken);
    println!(
        "FOURTH {name}, {}: {} broken {kinds:?}; {tally:?}",
        world.name,
        broken.len()
    );
    let mut shown = Vec::new();
    for (number, why) in &broken {
        let kind = why.split(':').next().unwrap_or_default();
        if shown.contains(&kind) {
            continue;
        }
        shown.push(kind);
        let plan = plan(*number);
        println!(
            "FOURTH {name}, {}, number {number}: {plan:?}\n{why}",
            world.name
        );
        let again = run(world, variants, *number, &plan, true);
        let lines: Vec<&str> = again.lines.lines().collect();
        for line in lines.iter().take(220) {
            println!("  {line}");
        }
    }
    tally.broken = broken;
    tally
}

/// The generator of the schedules.
#[derive(Clone)]
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn of<T: Clone>(&mut self, of: &[T]) -> T {
        of[usize::try_from(self.below(of.len() as u64)).expect("small")].clone()
    }
}

/// So many moments a change takes with a loss in it, and more.
const MOMENTS: usize = 90;

/// A loss of an arriving server at each moment, and anything else at each moment.
fn pairs(world: World, variants: Variants) -> Tally {
    let (losses, acts) = (world.losses(), world.acts());
    let first = losses.len() * MOMENTS;
    let second = acts.len() * MOMENTS;
    let total = (first * second) as u64;
    // A part of them, spread over all.
    let stride = (100 / seeds().clamp(1, 100)).max(1);
    let stride = if stride == 1 { 1 } else { stride * 2 + 1 };
    all_of("pairs", world, variants, total / stride, |number| {
        let number = usize::try_from(number * stride).expect("small");
        let (one, two) = (number / second, number % second);
        vec![
            (one % MOMENTS, losses[one / MOMENTS].clone()),
            (two % MOMENTS, acts[two / MOMENTS].clone()),
        ]
    })
}

/// Two to six things, most of them after the loss of an arriving server, and many of them
/// close together.
fn random(world: World, variants: Variants, count: u64) -> Tally {
    let (losses, acts) = (world.losses(), world.acts());
    all_of("random", world, variants, count, |number| {
        let mut dice = Dice(number.wrapping_mul(0x5851_f42d_4c95_7f2d) ^ 0x0f0f);
        let small =
            |dice: &mut Dice, n: usize| usize::try_from(dice.below(n as u64)).expect("small");
        let span = MOMENTS * world.targets.len();
        let mut at = small(&mut dice, span * 2 / 3);
        let mut plan = Vec::new();
        if dice.below(8) > 0 {
            plan.push((at, dice.of(&losses)));
        }
        for _ in 0..1 + dice.below(5) {
            at = match dice.below(4) {
                0 => small(&mut dice, span),
                1 => at + small(&mut dice, 3),
                2 => at + small(&mut dice, 12),
                _ => at + small(&mut dice, 40),
            };
            let act = if dice.below(5) == 0 {
                dice.of(&losses)
            } else {
                dice.of(&acts)
            };
            plan.push((at, act));
        }
        plan
    })
}

/// A loss of an arriving server in the first steps of the change, and two to four things soon
/// after it: a loss, a crash, an absence, a hand-over, a message that is late, doubled or lost.
fn tight(world: World, variants: Variants, count: u64) -> Tally {
    let (losses, acts) = (world.losses(), world.acts());
    all_of("tight", world, variants, count, |number| {
        let mut dice = Dice(number.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ 0x7177);
        let small =
            |dice: &mut Dice, n: usize| usize::try_from(dice.below(n as u64)).expect("small");
        // The change that brings the server in is the last one that is asked for.
        let from = if world.targets.len() > 1 && dice.below(3) > 0 {
            45
        } else {
            0
        };
        let mut plan = vec![(from + small(&mut dice, 14), dice.of(&losses))];
        if dice.below(4) == 0 {
            plan.push((0, dice.of(&losses)));
        }
        for _ in 0..2 + dice.below(3) {
            let act = if dice.below(4) == 0 {
                dice.of(&losses)
            } else {
                dice.of(&acts)
            };
            plan.push((from + small(&mut dice, 60), act));
        }
        plan
    })
}

/// Each world with nothing done to it, and with a loss early, in the middle and late: what
/// happens at which moment.
#[test]
fn fourth_base() {
    let mut wrong = Vec::new();
    for world in WORLDS {
        let first = world.spares[0];
        let plans = [
            vec![],
            vec![(0, Act::Lose(first))],
            vec![(8, Act::Lose(first))],
            vec![(20, Act::LoseKeeping(first))],
        ];
        for plan in plans {
            let run = run(world, Variants::default(), 0, &plan, true);
            println!(
                "FOURTH base, {}, {plan:?}: {} moments, {} ticks, {:?}",
                world.name, run.now, run.ticks, run.tally
            );
            if world.name == "move" || run.wrong.is_some() {
                println!("{}", run.lines);
            }
            wrong.extend(run.wrong);
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

macro_rules! worlds {
    ($($pairs:ident, $tight:ident, $random:ident, $world:expr;)*) => {$(
        #[test]
        fn $pairs() {
            let tally = pairs($world, Variants::default());
            assert!(tally.broken.is_empty(), "{} broken", tally.broken.len());
        }

        #[test]
        fn $tight() {
            let tally = tight($world, Variants::default(), seeds() * 40_000);
            assert!(tally.broken.is_empty(), "{} broken", tally.broken.len());
        }

        #[test]
        fn $random() {
            let tally = random($world, Variants::default(), seeds() * 10_000);
            assert!(tally.broken.is_empty(), "{} broken", tally.broken.len());
        }
    )*};
}

worlds! {
    fourth_pairs_move, fourth_tight_move, fourth_random_move, MOVE;
    fourth_pairs_leader_out, fourth_tight_leader_out, fourth_random_leader_out, LEADER_OUT;
    fourth_pairs_add, fourth_tight_add, fourth_random_add, ADD;
    fourth_pairs_back, fourth_tight_back, fourth_random_back, THERE_AND_BACK;
    fourth_pairs_two_of_three, fourth_tight_two_of_three, fourth_random_two_of_three, TWO_OF_THREE;
    fourth_pairs_two_of_five, fourth_tight_two_of_five, fourth_random_two_of_five, TWO_OF_FIVE;
    fourth_pairs_one_voter, fourth_tight_one_voter, fourth_random_one_voter, ONE_VOTER;
}

/// Server 4 loses its store while leader 1 brings it in. Leader 1 settles the loss, tells it,
/// takes it out and brings it back, all in one term. The first answer with the mark also comes a
/// second time, or it does not: just after the joint entry of the second time. The group, before
/// that entry reaches server 2.
fn brought_back(variants: Variants, comes_late: bool) -> Group {
    let mut group = Group::begin(&[1, 2, 3], &[4], variants);
    group.lose(4);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle_where(|from, to, _| (from, to) == (1, 4));
    let late = group
        .wire
        .iter()
        .find(|(from, to, message)| {
            // The leader before D-212 has followers that give no mark.
            let before = variants.contains(Variant::ReseededCountsAtOnce);
            let marked = matches!(
                message,
                Message::AppendEntriesResponse { reseeded, .. } if *reseeded || before
            );
            (*from, *to) == (4, 1) && marked
        })
        .cloned()
        .expect("an answer with the mark");
    for _ in 0..10 {
        group.settle(&[1, 2, 3, 4]);
        group.beat(1, &[1, 2, 3, 4]);
    }
    assert!(group.has_changed_to(1, &[1, 2, 4]), "{}", group.show());
    group.change(1, &[1, 2, 3], &[1, 2, 3, 4]);
    assert_eq!(group.core(1).term(), 1, "one term");
    let fences = group.fences();
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    group.settle(&[1, 2, 3]);
    group.settle_where(|from, to, _| (from, to) == (1, 4) || (from, to) == (4, 1));
    for _ in 0..3 {
        if group.core(1).membership().new_voters.is_none() {
            group.beat(1, &[1, 4]);
        }
    }
    assert!(
        group.core(1).membership().new_voters.is_some(),
        "{}",
        group.show()
    );
    assert_eq!(group.fences(), fences, "no other fence so far");
    if comes_late {
        let (from, to, message) = late;
        group.deliver(from, to, message);
    }
    println!(
        "FOURTH brought back, late {comes_late}: {} fences before the late answer, {} after",
        fences,
        group.fences()
    );
    group
}

/// S1: what the late answer costs. Server 2 goes away with the joint entry, or it loses its store
/// and everybody stays up.
#[test]
fn fourth_a_mark_that_comes_after_the_server_was_brought_back() {
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    let mut found = Vec::new();
    for (name, variants) in [("the rule", Variants::default()), ("before D-212", before)] {
        for comes_late in [false, true] {
            let mut group = brought_back(variants, comes_late);
            group.drop_all_of(2);
            let on = group.goes_on(1, &[1, 3, 4]);
            let later = group.comes_back(&[1, 3, 4]);
            println!(
                "FOURTH S1 {name}, server 2 away, late {comes_late}: goes on {on}, later {later}, \
                 fences {}, verdict {:?}\n{}",
                group.fences(),
                group.verdict(),
                group.show()
            );
            let healed = group.comes_back(&[1, 2, 3, 4]);
            println!("FOURTH S1 {name}, late {comes_late}, server 2 is back: {healed}");
            found.push((name, "away", comes_late, on || later, healed));

            let mut group = brought_back(variants, comes_late);
            group.drop_all_of(2);
            group.lose(2);
            let on = group.goes_on(1, &[1, 2, 3, 4]);
            let later = group.comes_back(&[1, 2, 3, 4]);
            println!(
                "FOURTH S1 {name}, server 2 loses its store, late {comes_late}: goes on {on}, \
                 later {later}, fences {}, verdict {:?}\n{}",
                group.fences(),
                group.verdict(),
                group.show()
            );
            found.push((name, "lost", comes_late, on || later, on || later));

            let mut group = brought_back(variants, comes_late);
            let on = group.goes_on(1, &[1, 2, 3, 4]);
            println!(
                "FOURTH S1 {name}, everybody up, late {comes_late}: goes on {on}, fences {}",
                group.fences()
            );
            found.push((name, "up", comes_late, on, on));
        }
    }
    println!("FOURTH S1 all: {found:#?}");
}

/// The checks of these runs catch the leader before D-212, and the word said too early.
#[test]
fn fourth_the_variants_are_caught() {
    for variant in [Variant::ReseededCountsAtOnce, Variant::ReseededToldAtOnce] {
        let mut broken = 0;
        for world in WORLDS {
            println!("FOURTH variant {variant:?}");
            broken += random(world, Variants::of(&[variant]), seeds() * 1_000)
                .broken
                .len();
        }
        assert!(broken > 0, "{variant:?} is not caught");
    }
}

/// Server 3 is away for a moment. Server 2, which stays, loses its store, and its fence waits for
/// server 3. A change to as many voters brings server 4 in meanwhile. Server 4 loses its store
/// just after its last answer, or it does not. Then everybody hears everybody.
#[test]
fn fourth_a_voter_that_stays_and_an_arriving_server_lose_their_stores() {
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    for (name, variants) in [("the rule", Variants::default()), ("before D-212", before)] {
        for loses in [false, true] {
            for phase in 0..10 {
                let mut group = Group::begin(&[1, 2, 3], &[4], variants);
                group.pass(&[1, 2, 3], phase);
                group.lose(2);
                group.beat(1, &[1, 2]);
                group.step(1, Input::Change(ids(&[1, 2, 4])));
                group.settle(&[1, 4]);
                let joint = |group: &Group| group.core(1).membership().new_voters.is_some();
                for _ in 0..2 {
                    if !joint(&group) {
                        group.beat(1, &[1, 4]);
                    }
                }
                let (leads, brought_in) = (group.leads(1), joint(&group));
                if loses {
                    group.lose(4);
                }
                let all = [1, 2, 3, 4];
                let on = group.goes_on(1, &all);
                let later = on || group.comes_back(&all);
                println!(
                    "FOURTH X {name}, phase {phase}, server 4 loses its store {loses}: leader \
                     {leads}, joint entry in {brought_in}, goes on {on}, later {later}, fences \
                     {}, words {}, verdict {:?}",
                    group.fences(),
                    group.words(),
                    group.verdict()
                );
                if phase == 0 {
                    println!("{}", group.show());
                }
            }
        }
    }
}

/// The same, but leader 1 hears of server 4's new store while server 3 is still away. And the
/// same with one more change of the voters behind it, which nobody can commit either.
#[test]
fn fourth_an_arriving_server_loses_its_store_beside_the_open_fence_of_a_voter_that_stays() {
    let before = Variants::of(&[Variant::ReseededCountsAtOnce]);
    for (name, variants) in [("the rule", Variants::default()), ("before D-212", before)] {
        for heard in [false, true] {
            for phase in 0..10 {
                let mut group = Group::begin(&[1, 2, 3], &[4], variants);
                group.pass(&[1, 2, 3], phase);
                group.lose(2);
                group.beat(1, &[1, 2]);
                group.step(1, Input::Change(ids(&[1, 2, 4])));
                group.settle(&[1, 4]);
                let joint = |group: &Group| group.core(1).membership().new_voters.is_some();
                for _ in 0..2 {
                    if !joint(&group) {
                        group.beat(1, &[1, 4]);
                    }
                }
                let brought_in = joint(&group);
                group.lose(4);
                if heard {
                    group.beat(1, &[1, 4]);
                }
                let leads = group.leads(1);
                let all = [1, 2, 3, 4];
                let on = group.goes_on(1, &all);
                let later = on || group.comes_back(&all);
                println!(
                    "FOURTH X2 {name}, phase {phase}, leader 1 hears of it first {heard}: leads \
                     {leads}, joint entry in {brought_in}, goes on {on}, later {later}, fences \
                     {}, words {}, verdict {:?}",
                    group.fences(),
                    group.words(),
                    group.verdict()
                );
                if phase == 0 {
                    println!("{}", group.show());
                }
            }
        }
    }
}

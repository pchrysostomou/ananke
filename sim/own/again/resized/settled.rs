//! A rebuilt node says that it is settled, and each time it is.
//!
//! Node 3 loses its engine, as in [`super`], and says from then on in how many ranges it is not settled
//! ([`TraceEvent::NodeUnsettled`]). Whenever that is none, the check looks at what the *others* hold by the trace: each
//! of those ranges is on node 3 as well, or lies in the span of a range there that has yet to apply its split, and no
//! replica of node 3 waits for its word. In the end node 3 has to say none by itself. On half of the seeds no client
//! writes at all.
//!
//! Three more courses stand for one thing each: a settled node that hears nobody ([`silent`]), one from which an install
//! takes a right half ([`behind`]), and one to which some ranges do not come for a while ([`kept_away`]).
//!
//! In a fourth one a client asks a settled node whose machine stood still with its clock ([`stood_still`]).
// D-320

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{SimEnv, TraceRecord};
use ananke_env::{Clock, Either, Environment, Instant, Network, NodeId, TraceEvent, race};
use ananke_raft::Command;
use ananke_shard::identity::head::{Here, Kind, ask};
use ananke_shard::identity::{Named, Variant};
use ananke_shard::system::FIRST_USER_RANGE;
use bytes::Bytes;

use super::{CLIENTS, FIRST, Late, Seen, Stage, staged};
use crate::identity::{FOUNDING, founder};
use crate::own::{addr, client_addr, pick};
use crate::tally;

/// Longer than an answer of another node counts.
const LONG: Duration = Duration::from_secs(15);
/// How long after its question an answer of another node counts.
const COUNTS_FOR: Duration = Duration::from_secs(5);
/// So few entries keep the logs of [`behind`], so that a node which was away for a moment comes back by an install.
const FEW: u64 = 2;

/// What happens while node 3 is not settled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Course {
    /// Nothing else.
    Filled,
    /// It goes down once more.
    Crashes,
    /// One of the two that it asks goes down for a while.
    AskedAway,
    /// It does not hear the leader of the user range for a while.
    Unheard,
    /// The user range is split, and the halves are merged.
    Resized,
    /// Once it is settled the others go down in turn, and it starts again while both are away.
    Alone,
}

/// Every course, in the order in which the seeds take them.
pub const COURSES: [Course; 6] = [
    Course::Filled,
    Course::Crashes,
    Course::AskedAway,
    Course::Unheard,
    Course::Resized,
    Course::Alone,
];

/// What the nodes hold by the trace, and what node 3 says.
#[derive(Default)]
struct World {
    /// What each replica spans, by the node and the range.
    spans: BTreeMap<(u64, u64), (Bytes, Bytes)>,
    marked: BTreeSet<(u64, u64)>,
    told: BTreeSet<(u64, u64)>,
    says: Option<u32>,
}

impl World {
    fn drops(&mut self, gone: impl Fn(&(u64, u64)) -> bool) {
        self.spans.retain(|at, _| !gone(at));
        self.marked.retain(|at| !gone(at));
        self.told.retain(|at| !gone(at));
    }

    fn reads(&mut self, on: u64, event: &TraceEvent) {
        match event {
            TraceEvent::RaftRefused { .. } => self.drops(|(node, _)| *node == on),
            TraceEvent::RangeCreated {
                range, start, end, ..
            } => {
                self.drops(|at| *at == (on, *range));
                self.spans
                    .insert((on, *range), (start.clone(), end.clone()));
            }
            TraceEvent::RangeDescriptor {
                range, start, end, ..
            } => {
                self.spans
                    .insert((on, *range), (start.clone(), end.clone()));
            }
            TraceEvent::RangeRemoved { range, .. } => self.drops(|at| *at == (on, *range)),
            TraceEvent::RangeMerged { right, .. } => self.drops(|at| *at == (on, *right)),
            TraceEvent::RaftReseeded { range, .. } => {
                self.marked.insert((on, *range));
            }
            TraceEvent::RaftVotesAgain { range, .. } => {
                self.told.insert((on, *range));
            }
            TraceEvent::NodeUnsettled { ranges, .. } if on == FIRST => self.says = *ranges,
            _ => {}
        }
    }

    /// Whether `start` to `end` lies in what the replicas of node 3 span.
    fn covers(&self, start: &Bytes, end: &Bytes) -> bool {
        let own = self.spans.range((FIRST, 0)..=(FIRST, u64::MAX));
        let mut own: Vec<_> = own.map(|(_, span)| span).collect();
        own.sort();
        let mut reached = start;
        for (from, to) in own {
            if from <= reached && to > reached {
                reached = to;
            }
        }
        reached >= end
    }

    /// What has to hold while node 3 says that it is settled.
    fn holds(&self) -> Result<(), String> {
        if self.says != Some(0) {
            return Ok(());
        }
        let fail = |range: &u64, what| {
            let says = "node 3 says that it is settled";
            Err(format!("{says}, and range {range} {what}"))
        };
        let own = self.marked.range((FIRST, 0)..=(FIRST, u64::MAX));
        if let Some((_, range)) = own.clone().find(|at| !self.told.contains(at)) {
            return fail(range, "waits for its word");
        }
        for ((node, range), (start, end)) in &self.spans {
            let there = *node != FIRST;
            if there && !self.spans.contains_key(&(FIRST, *range)) && !self.covers(start, end) {
                return fail(range, "is not there");
            }
        }
        Ok(())
    }
}

/// Looks after each instant of `records` whether node 3 is settled where it says so, and gives how often it came to say
/// so.
///
/// # Errors
///
/// The first instant at which it says so and is not.
fn settled_where_it_says_so(records: &[TraceRecord], nodes: &[NodeId]) -> Result<usize, String> {
    let mut world = World::default();
    let mut said = 0;
    for (i, record) in records.iter().enumerate() {
        if matches!(record.event, TraceEvent::NodeCrashed { node } if node == nodes[pick(FIRST - 1)])
        {
            world.says = None;
        }
        let on = nodes.iter().position(|node| Some(*node) == record.node);
        if let Some(on) = on {
            let before = world.says;
            world.reads(on as u64 + 1, &record.event);
            said += usize::from(world.says == Some(0) && before != Some(0));
        }
        if records.get(i + 1).is_none_or(|next| next.at != record.at) {
            world
                .holds()
                .map_err(|why| format!("{why}, at {:?}", record.at))?;
        }
    }
    Ok(said)
}

impl Stage {
    pub(super) fn goes_down(&mut self, id: u64) {
        self.sim.crash(self.nodes[pick(id - 1)]);
    }

    pub(super) fn comes_back(&mut self, id: u64) {
        let node = self.nodes[pick(id - 1)];
        self.sim.restart(node);
        let (env, config) = (self.sim.env(node), self.configs[pick(id - 1)].clone());
        let work = founder(env.clone(), config, FOUNDING, self.rules);
        env.spawn("node", work);
    }

    /// Goes on until node 3 says that it is settled.
    fn until_settled(&mut self, what: Late) -> Result<(), Late> {
        self.until(what, |seen| seen.unsettled == Some(0))
    }

    /// Every step of a run by `course`.
    fn settles(&mut self, course: Course) -> Result<(), Late> {
        let start = |seen: &Seen| seen.leaders.contains_key(&FIRST_USER_RANGE) && seen.all_vote();
        self.until("the start", start)?;
        self.sim.run_for(self.timeout * 5);
        self.loses_its_engine(FIRST, "the first loss")?;
        let pause = u32::try_from(self.drawn.below(300)).expect("small");
        let other = 1 + self.drawn.below(2);
        match course {
            Course::Filled | Course::Alone => {}
            Course::Crashes => {
                self.sim.run_for(self.timeout * pause / 100);
                self.goes_down(FIRST);
                self.sim.run_for(self.timeout);
                self.comes_back(FIRST);
            }
            Course::AskedAway => {
                self.sim.run_for(self.timeout * pause / 100);
                self.goes_down(other);
                self.sim.run_for(LONG);
                self.comes_back(other);
            }
            Course::Unheard => {
                self.until("another leader of the user range", |seen| {
                    seen.leaders[&FIRST_USER_RANGE].1 != FIRST
                })?;
                let (_, leads) = self.seen.leaders[&FIRST_USER_RANGE];
                let (own, leads) = (self.nodes[pick(FIRST - 1)], self.nodes[pick(leads - 1)]);
                self.sim.partition(&[own], &[leads]);
                self.sim.run_for(LONG);
                self.sim.heal();
            }
            Course::Resized => {
                self.asks(super::split());
                self.until_done("the split", Seen::is_split)?;
                self.sim.run_for(self.timeout * pause / 100);
                let right = self.seen.right().unwrap_or_default();
                self.asks(Command::RequestMerge { right });
                self.until_done("the merge", Seen::is_merged)?;
            }
        }
        self.until_settled("node 3 settles")?;
        if course == Course::Alone {
            self.goes_down(other);
            self.sim.run_for(self.timeout * 5);
            self.goes_down(FIRST);
            self.goes_down(3 - other);
            self.comes_back(FIRST);
            self.seen.read(&self.sim, &self.nodes);
            self.seen.unsettled = None;
            self.alone = Some(self.sim.trace_len());
            self.sim.run_for(LONG);
            self.seen.read(&self.sim, &self.nodes);
            if self.seen.unsettled.is_some() {
                return Err("node 3 names a number, and nobody has answered it since its start");
            }
            self.comes_back(other);
            self.sim.run_for(self.timeout * 5);
            self.comes_back(3 - other);
            self.until_settled("node 3 is settled again")?;
        }
        Ok(())
    }
}

/// What came of a run.
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// What happened to node 3.
    pub course: Course,
    /// How long it took from the loss until node 3 last came to say that it is settled.
    pub took: Duration,
    /// How often it came to say so, or what does not hold.
    pub checked: Result<usize, String>,
}

/// Runs `seed` on nodes that go by `rules`, by the course that its number gives it.
#[must_use]
pub fn run(seed: u64, rules: Variant) -> Report {
    let course = COURSES[pick(seed % 6)];
    let clients = if (seed / 6).is_multiple_of(2) {
        CLIENTS
    } else {
        0
    };
    let sizes = match course {
        Course::Resized => super::Course::Merge,
        _ => super::Course::Split,
    };
    let mut stage = staged(seed, sizes, None, rules, clients, None);
    let late = stage.settles(course).err();
    let records = stage.sim.trace();
    let checked = settled_where_it_says_so(&records, &stage.nodes);
    let checked = checked.and_then(|said| match late {
        Some(late) => Err(format!("not in time or wrong: {late}")),
        None => Ok(said),
    });
    let checked = checked.and_then(|said| super::holds(&records).map(|()| said));
    let took = took(&records);
    Report {
        seed,
        course,
        took,
        checked: checked.map_err(|why| format!("seed {seed}, {course:?}: {why}")),
    }
}

/// How long lies between the loss of node 3's engine and the last time that it came to say that it is settled.
fn took(records: &[TraceRecord]) -> Duration {
    let at = |is: &dyn Fn(&TraceEvent) -> bool| -> Vec<Instant> {
        let those = records.iter().filter(|record| is(&record.event));
        those.map(|record| record.at).collect()
    };
    let lost = at(&|event| matches!(event, TraceEvent::RaftRefused { server: FIRST, .. }));
    let settled = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::NodeUnsettled {
                ranges: Some(0),
                ..
            }
        )
    };
    let settled = at(&settled);
    match (lost.first(), settled.last()) {
        (Some(lost), Some(settled)) => settled.duration_since(*lost),
        _ => Duration::ZERO,
    }
}

impl Stage {
    /// Has node 3 lose its engine, and cuts it off from both others some time after it is settled again.
    fn is_cut_off(&mut self) -> Result<Instant, Late> {
        let start = |seen: &Seen| seen.leaders.contains_key(&FIRST_USER_RANGE) && seen.all_vote();
        self.until("the start", start)?;
        self.loses_its_engine(FIRST, "the loss")?;
        self.until_settled("node 3 settles")?;
        let pause = self.drawn.below(2_000);
        self.sim.run_for(Duration::from_millis(pause));
        self.until("another leader of the user range", |seen| {
            seen.leaders[&FIRST_USER_RANGE].1 != FIRST
        })?;
        self.until_settled("node 3 is still settled")?;
        let (own, others) = (self.nodes[pick(FIRST - 1)], &self.nodes[..2]);
        self.sim.partition(&[own], others);
        Ok(self.sim.now())
    }
}

/// Cuts node 3 off from both others once it is settled, for longer than an answer counts, and gives for how long it went
/// on to say that it is settled.
///
/// # Errors
///
/// What was not done in time, or that it went on for longer than an answer counts.
pub fn silent(seed: u64) -> Result<Duration, String> {
    let mut stage = staged(seed, super::Course::Split, None, Variant::Correct, 0, None);
    let mut goes = || -> Result<Instant, Late> {
        let from = stage.is_cut_off()?;
        stage.sim.run_for(LONG);
        stage.sim.heal();
        stage.until_settled("node 3 is settled again")?;
        Ok(from)
    };
    let from = goes().map_err(|late| format!("seed {seed}: not in time: {late}"))?;
    let records = stage.sim.trace();
    settled_where_it_says_so(&records, &stage.nodes)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    let unknown = records.iter().find(|record| {
        record.at >= from && matches!(record.event, TraceEvent::NodeUnsettled { ranges: None, .. })
    });
    let said_for = unknown.map_or(LONG, |record| record.at.duration_since(from).min(LONG));
    if said_for > COUNTS_FOR {
        return Err(format!(
            "seed {seed}: node 3 is cut off from both others and says for {said_for:?} that it is settled"
        ));
    }
    Ok(said_for)
}

/// Cuts node 3 off once it is settled. The others split the user range and write on until their logs have thrown the
/// split away, and node 3 hears them again while their last answer still counts. Gives whether an install then took back
/// that it is settled.
///
/// # Errors
///
/// What was not done in time, or that node 3 said that it is settled and was not.
pub fn behind(seed: u64) -> Result<bool, String> {
    let rules = Variant::Correct;
    let mut stage = staged(seed, super::Course::Split, None, rules, CLIENTS, Some(FEW));
    let mut goes = || -> Result<Instant, Late> {
        let from = stage.is_cut_off()?;
        stage.asks(super::split());
        stage.until_done("the split", Seen::is_split)?;
        let away = Duration::from_millis(2_000 + stage.drawn.below(2_500));
        let gone = stage.sim.now().duration_since(from);
        stage.sim.run_for(away.saturating_sub(gone));
        stage.sim.heal();
        let healed = stage.sim.now();
        stage.sim.run_for(LONG);
        stage.seen.read(&stage.sim, &stage.nodes);
        stage.until_settled("node 3 is settled again")?;
        Ok(healed)
    };
    let healed = goes();
    let records = stage.sim.trace();
    settled_where_it_says_so(&records, &stage.nodes)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    let healed = healed.map_err(|late| format!("seed {seed}: not in time: {late}"))?;
    // Whether node 3 stopped after the heal to say that it is settled, before the user range came to it by an install.
    let (mut says, mut stopped) = (None, false);
    for record in &records {
        match record.event {
            TraceEvent::NodeUnsettled { ranges, .. } => {
                stopped = says == Some(0) && ranges.is_none() && record.at >= healed;
                says = ranges;
            }
            TraceEvent::RaftSnapshot {
                server: FIRST,
                range,
                taken: false,
                ..
            } if range == FIRST_USER_RANGE && record.at >= healed => {
                return Ok(stopped);
            }
            _ => {}
        }
    }
    Ok(false)
}

/// The number of the question that the client of [`stood_still`] asks.
const QUESTION: u64 = 320;

/// The answers of node 3 to that question: when each was there, and in how many ranges the node is not settled by it.
type Answers = Arc<Mutex<Vec<(Instant, Option<u32>)>>>;

/// Asks node 3 ten times a second who it is, each time by the same question, and keeps what it answers and when that was
/// there.
async fn asks_on(env: SimEnv, answers: Answers) {
    let sock = env.net().bind(client_addr(CLIENTS + 1)).await;
    let sock = Named::client_of(env.clone(), sock.expect("a socket"), None);
    loop {
        let _ = sock.say(addr(FIRST), Kind::Ask, 0, &ask(QUESTION)).await;
        let next = env.clock().now() + Duration::from_millis(100);
        while let Either::Left(Ok(taken)) = {
            let again = pin!(env.clock().sleep_until(next));
            race(&env, pin!(sock.next()), again).await
        } {
            let here = taken.head.filter(|head| head.kind == Kind::Here);
            let here = here.and_then(|_| Here::decode(&taken.body));
            if let Some(here) = here.filter(|here| here.question == QUESTION) {
                tally(&answers).push((env.clock().now(), here.unsettled));
            }
        }
    }
}

/// What came of a run of [`stood_still`]. Each has reached the split, and node 1 has thrown it away.
#[derive(Clone, Copy, Debug)]
pub struct Stood {
    /// How many answers node 3 gave to the client once it went on.
    pub answers: usize,
    /// How many of them had a number.
    pub numbers: usize,
    /// How many of them had the number 0.
    pub none: usize,
    /// Whether the right half came to have a replica on node 3 that votes.
    pub came: bool,
}

/// Whether the right half `range` had a replica on `node` at the instant `at` that votes, by all of `records`.
///
/// It is there from the line that it was made, and has to be made after a loss of the node. One with a mark votes from
/// its word on. The line of the mark comes after the other one, so a mark counts whenever its line comes.
///
/// The first `RaftTerm` of the replica is not asked for. Without a mark it votes as soon as it is there, and that line
/// comes only with the first leader or candidate that it hears: up to 1.3 seconds after a 0 that was right (run
/// 53066520775).
///
/// # Errors
///
/// What the range lacks.
fn votes_there(
    records: &[TraceRecord],
    node: NodeId,
    range: u64,
    at: Instant,
) -> Result<(), &'static str> {
    let (mut there, mut marked, mut told) = (false, false, false);
    for record in records.iter().filter(|record| record.node == Some(node)) {
        let by_then = record.at <= at;
        match record.event {
            TraceEvent::RangeCreated { range: of, .. } if of == range && by_then => {
                (there, told) = (true, false);
            }
            TraceEvent::RangeRemoved { range: of, .. } if of == range && by_then => there = false,
            TraceEvent::RaftRefused { .. } if by_then => there = false,
            TraceEvent::RaftReseeded { range: of, .. } if of == range => marked = true,
            TraceEvent::RaftVotesAgain { range: of, .. } if of == range && by_then => told = true,
            _ => {}
        }
    }
    match (there, marked && !told) {
        (false, _) => Err("is not there"),
        (true, true) => Err("waits for its word"),
        (true, false) => Ok(()),
    }
}

/// Node 3 is settled and does not hear node 2, and its machine stands still with its clock. The others split the user
/// range and write on until the log of node 1 has thrown the split away, and node 2 goes for good. Only now does a
/// client begin to ask node 3 by a question of its own. Seconds later the machine goes on, and what node 1 said before
/// the split is fresh by its clock.
///
/// The right half has a replica on node 1 alone then, unless packets that waited at the socket of node 3 hold the split:
/// it makes the right half from its own log as it goes on. So each 0 is held against that range itself.
/// A replica of node 3 from before the split spans it, which the check of the other courses lets pass.
/// The nodes go by `rules`.
///
/// # Errors
///
/// What was not done in time, that no answer came, or that one says 0 while the right half has no replica on node 3
/// that votes.
pub fn stood_still(seed: u64, rules: Variant) -> Result<Stood, String> {
    let mut stage = staged(seed, super::Course::Split, None, rules, CLIENTS, Some(FEW));
    let answers = Answers::default();
    let mut goes = || -> Result<u64, Late> {
        let start = |seen: &Seen| seen.leaders.contains_key(&FIRST_USER_RANGE) && seen.all_vote();
        stage.until("the start", start)?;
        stage.loses_its_engine(FIRST, "the loss")?;
        stage.until_settled("node 3 settles")?;
        let (two, three) = (stage.nodes[1], stage.nodes[pick(FIRST - 1)]);
        stage.sim.partition(&[three], &[two]);
        stage.sim.run_for(LONG);
        stage.seen.read(&stage.sim, &stage.nodes);
        stage.until_settled("node 3 is still settled")?;

        stage.sim.suspend(three);
        stage.asks(super::split());
        stage.until_done("the split", Seen::is_split)?;
        stage.until("node 1 throws the split away", |seen| {
            seen.thrown_away.contains(&(1, FIRST_USER_RANGE))
        })?;
        stage.goes_down(2);
        // Its clock is that of the trace.
        let env = stage.sim.add_node_with_clock(0, 0);
        let env = stage.sim.env(env);
        env.clone().spawn("asks", asks_on(env, answers.clone()));
        stage.sim.run_for(LONG);
        stage.sim.resume(three);
        stage.seen.right().ok_or("a right half")
    };
    let right = goes().map_err(|late| format!("seed {seed}: not in time: {late}"))?;

    stage.sim.run_for(LONG);

    let (records, answers) = (stage.sim.trace(), tally(&answers).clone());
    let there = |at| votes_there(&records, stage.nodes[pick(FIRST - 1)], right, at);
    for (at, _) in answers.iter().filter(|(_, said)| *said == Some(0)) {
        there(*at).map_err(|what| {
            let says = "node 3 says that it is settled";
            format!("seed {seed}: {says}, and range {right} {what}, by its answer at {at:?}")
        })?;
    }
    if answers.is_empty() {
        return Err(format!("seed {seed}: node 3 went on and answered nothing"));
    }
    settled_where_it_says_so(&records, &stage.nodes)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    Ok(Stood {
        answers: answers.len(),
        numbers: answers.iter().filter(|(_, said)| said.is_some()).count(),
        none: answers.iter().filter(|(_, said)| *said == Some(0)).count(),
        came: there(stage.sim.now()).is_ok(),
    })
}

impl Stage {
    /// Has the operator cut the user range until there are `ranges` of them.
    fn is_cut_into(&mut self, ranges: u64) -> Result<(), Late> {
        let start = |seen: &Seen| seen.leaders.contains_key(&FIRST_USER_RANGE) && seen.all_vote();
        self.until("the start", start)?;
        for cut in (1..ranges).rev() {
            let key = Bytes::from(format!("k{cut:04}"));
            let made = pick(ranges - cut);
            self.asks(Command::Split { key, right: 0 });
            self.until_done("a split", |seen| seen.splits.len() >= made)?;
            self.until("a right half", Seen::all_vote)?;
        }
        Ok(())
    }

    /// Spreads the leaders of the user ranges, and has one of the two others lead both range 0 and range 1. A leader
    /// goes down for a moment until it is so. Gives the one that leads neither.
    fn leads_neither(&mut self) -> Result<u64, Late> {
        let leads = |seen: &Seen, range: u64| seen.leaders[&range].1;
        let mut down = leads(&self.seen, FIRST_USER_RANGE);
        for _ in 0..30 {
            self.goes_down(down);
            self.until("another leader", |seen| {
                seen.leaders.values().all(|(_, leads)| *leads != down)
            })?;
            self.comes_back(down);
            self.sim.run_for(self.timeout * 2);
            self.seen.read(&self.sim, &self.nodes);
            let (zero, one) = (leads(&self.seen, 0), leads(&self.seen, 1));
            if zero == one && zero != FIRST {
                return Ok(3 - zero);
            }
            down = if zero == FIRST { zero } else { one };
        }
        Err("one node leads the first two ranges")
    }
}

/// Cuts node 3 off at its loss from the node that leads some of the eight user ranges and neither of the first two. So
/// its own replicas are told, and those ranges do not come for a while. The nodes go by `rules`.
///
/// # Errors
///
/// What was not done in time, or that node 3 said that it is settled and was not.
pub fn kept_away(seed: u64, rules: Variant) -> Result<(), String> {
    let mut stage = staged(seed, super::Course::Split, None, rules, 0, None);
    let mut goes = || {
        stage.is_cut_into(8)?;
        let from = stage.leads_neither()?;
        stage.loses_its_engine(FIRST, "the loss")?;
        let (own, from) = (stage.nodes[pick(FIRST - 1)], stage.nodes[pick(from - 1)]);
        stage.sim.partition(&[own], &[from]);
        stage.sim.run_for(LONG);
        stage.sim.heal();
        stage.seen.read(&stage.sim, &stage.nodes);
        stage.until_settled("node 3 settles")
    };
    let late = goes().err();
    settled_where_it_says_so(&stage.sim.trace(), &stage.nodes)
        .map_err(|why| format!("seed {seed}: {why}"))?;
    late.map_or(Ok(()), |late| {
        Err(format!("seed {seed}: not in time: {late}"))
    })
}

/// Runs a cluster with `ranges` user ranges and no client, and gives how long node 3 took to be settled after its loss.
///
/// # Errors
///
/// What was not done in time, or does not hold.
pub fn idle(seed: u64, ranges: u64) -> Result<Duration, String> {
    let mut stage = staged(seed, super::Course::Split, None, Variant::Correct, 0, None);
    let mut goes = || {
        stage.is_cut_into(ranges)?;
        stage.loses_its_engine(FIRST, "the loss")?;
        stage.until_settled("an idle node settles")
    };
    let late = goes().err();
    let records = stage.sim.trace();
    settled_where_it_says_so(&records, &stage.nodes)?;
    late.map_or_else(
        || Ok(took(&records)),
        |late| {
            Err(format!(
                "seed {seed}, {ranges} ranges: not in time: {late}, {:?}",
                stage.seen.unsettled
            ))
        },
    )
}

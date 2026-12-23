//! Temporary, never merged: a randomised run of the review of D-214.
//!
//! P, `[k0, k2)`, splits at random keys, and so do its right halves. A node, a voter of each,
//! loses its store and comes back. P's log and the installs of the right halves race on it,
//! with stops, a second loss, further splits and cut links between. With `joins`, the node also
//! leaves some of the ranges before the loss, and is a voter of each again at the end.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Environment, RangeCause, StartOver, TraceEvent};
use ananke_raft::apply::{Command, Outcome, user_key, user_key_of};
use ananke_raft::client::Reply;
use ananke_raft::store::mark_store_lost;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use bytes::Bytes;

use super::placeholder::{Run, on};
use super::{FIRST_RANGE, NODES, fixture};
use crate::raft::{self, server_addr};
use crate::reseed::keys_on_disk;

const PARENT: u64 = FIRST_RANGE;
const LAST: u32 = 200;

struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn one<T: Copy>(&mut self, of: &[T]) -> T {
        let count = u64::try_from(of.len()).expect("small");
        of[usize::try_from(self.below(count)).expect("small")]
    }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn name(n: u32) -> String {
    format!("k{}{:02}", n / 100, n % 100)
}

fn user(key: &Bytes) -> String {
    String::from_utf8_lossy(user_key_of(key).unwrap_or(key)).into_owned()
}

#[derive(Clone, Debug)]
struct Span {
    id: u64,
    start: u32,
    end: u32,
    votes: bool,
}

impl Span {
    fn first(&self) -> Bytes {
        if self.start == 0 {
            Bytes::from_static(b"k0")
        } else {
            Bytes::from(name(self.start))
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Heal,
    Cut,
    Stop,
    Lose,
    Split,
    Data,
    Lead,
    Back(u64),
    Busy,
}

struct World {
    asked: u32,
    compact: bool,
    /// The ranges that a change of voters towards the node did not end in.
    stuck: Vec<u64>,
    /// Where the trace stood at the node's loss.
    from: usize,
    run: Run,
    draw: Draw,
    spans: Vec<Span>,
    used: BTreeSet<u32>,
    keys: BTreeMap<String, u64>,
    node: u64,
    others: [u64; 2],
}

impl World {
    fn any(&mut self) -> usize {
        let count = u64::try_from(self.spans.len()).expect("small");
        usize::try_from(self.draw.below(count)).expect("small")
    }

    fn ask(
        &mut self,
        range: u64,
        command: &Command,
        seen: impl Fn(&TraceRecord) -> bool,
    ) -> Result<(), String> {
        let from = self.run.sim().trace_len();
        let mut last = None;
        for _ in 0..24 {
            self.asked += 1;
            if self.asked > 240 {
                return self.run.not_built("the operator has no address left");
            }
            let target = server_addr(raft::leader_of_range(&self.run.cluster.sim, range));
            let (_, answer) = self.run.cluster.send_at(range, command.clone(), target);
            let mut reply = None;
            for _ in 0..80 {
                self.run.sim().run_for(ms(5));
                reply = answer.lock().expect("the operator's answer").take();
                if reply.is_some() {
                    break;
                }
            }
            if matches!(
                reply,
                Some(Reply::Outcome(Outcome::Done | Outcome::Value(Some(_))))
            ) || self
                .run
                .sim()
                .trace_from(from)
                .iter()
                .any(|record| seen(record))
            {
                return Ok(());
            }
            last = reply;
            self.run.sim().run_for(ms(50));
        }
        self.run
            .not_built(format!("{command:?} of {range} ended in {last:?}"))
    }

    fn touch(&mut self, span: &Span) -> Result<(), String> {
        let key = span.first();
        let put = Command::Put {
            key: key.clone(),
            value: key,
        };
        self.ask(span.id, &put, |_| false)
    }

    /// Up to `most` writes of a range's first key, where logs are compacted.
    fn busy(&mut self, at: usize, most: u64) -> Result<(), String> {
        if self.compact {
            let span = self.spans[at].clone();
            for _ in 0..self.draw.below(most + 1) {
                self.touch(&span)?;
            }
        }
        Ok(())
    }

    /// Has the node back in a range. A change that does not end is kept in mind.
    fn back(&mut self, at: usize) {
        if self.change(at, true).is_err() {
            let id = self.spans[at].id;
            self.stuck.push(id);
        }
    }

    fn data(&mut self, at: usize) -> Result<(), String> {
        let span = self.spans[at].clone();
        let free: Vec<u32> = (span.start + 1..span.end)
            .filter(|n| n % 10 != 0 && !self.used.contains(n))
            .collect();
        if free.is_empty() {
            return Ok(());
        }
        let n = self.draw.one(&free);
        self.used.insert(n);
        let key = Bytes::from(name(n));
        let put = Command::Put {
            key: key.clone(),
            value: key,
        };
        self.ask(span.id, &put, |_| false)?;
        self.keys.insert(name(n), span.id);
        Ok(())
    }

    fn split(&mut self, at: usize) -> Result<(), String> {
        let span = self.spans[at].clone();
        let cuts: Vec<u32> = (span.start / 10 + 1..LAST / 10)
            .map(|n| n * 10)
            .filter(|cut| *cut < span.end)
            .collect();
        if cuts.is_empty() || self.spans.len() >= 9 {
            return Ok(());
        }
        let cut = self.draw.one(&cuts);
        let from = self.run.sim().trace_len();
        self.touch(&span)?;
        let id = span.id;
        let made = move |record: &TraceRecord| match &record.event {
            TraceEvent::RangeSplit {
                range, right, key, ..
            } if *range == id && user(key) == name(cut) => Some(*right),
            _ => None,
        };
        let split = Command::Split {
            key: Bytes::from(name(cut)),
            right: 0,
        };
        self.ask(id, &split, |record| made(record).is_some())?;
        let mut right = 0;
        self.run
            .until(from, "no replica applied the split", |record| {
                right = made(record).unwrap_or(0);
                right != 0
            })?;
        self.run
            .until(from, "the right half has no leader", |record| {
                matches!(record.event, TraceEvent::RaftLeader { range, .. } if range == right)
            })?;
        self.spans[at].end = cut;
        self.spans.push(Span {
            id: right,
            start: cut,
            end: span.end,
            votes: span.votes,
        });
        Ok(())
    }

    fn change(&mut self, at: usize, votes: bool) -> Result<(), String> {
        let span = self.spans[at].clone();
        let third = if votes { self.node } else { NODES + 1 };
        let wanted = BTreeSet::from([self.others[0], self.others[1], third]);
        self.touch(&span)?;
        let from = self.run.sim().trace_len();
        let (id, node) = (span.id, self.node);
        let there = |record: &TraceRecord| {
            matches!(&record.event, TraceEvent::RaftConfig { server, range, old, joint: false, .. }
                if *range == id
                    && *server != node
                    && old.iter().copied().collect::<BTreeSet<u64>>() == wanted)
        };
        let voters: Vec<u64> = wanted.iter().copied().collect();
        self.ask(id, &Command::Change { voters }, |record| there(record))?;
        self.run
            .until(from, "the change did not end", |record| there(record))
            .map_err(|why| format!("{why}: range {id} to {wanted:?}"))?;
        self.spans[at].votes = votes;
        Ok(())
    }

    fn lead(&mut self, at: usize, to: u64) -> Result<(), String> {
        let span = self.spans[at].clone();
        for _ in 0..3 {
            if raft::leader_of_range(&self.run.cluster.sim, span.id) == to {
                return Ok(());
            }
            self.touch(&span)?;
            self.asked += 1;
            if self.asked > 240 {
                return self.run.not_built("the operator has no address left");
            }
            let target = server_addr(raft::leader_of_range(&self.run.cluster.sim, span.id));
            let _ = self
                .run
                .cluster
                .send_at(span.id, Command::Transfer { to }, target);
            self.run.sim().run_for(ms(300));
        }
        Ok(())
    }

    /// Starts the node with the store of generation `losses` marked lost.
    fn lose(&mut self, losses: u64) {
        let at = usize::try_from(self.node - 1).expect("small");
        let (at, config) = self.run.cluster.nodes[at].clone();
        self.run.sim().restart(at);
        let env = self.run.sim().env(at);
        let dir = generation_dir(&config.engine.dir, losses);
        env.clone().spawn("node", async move {
            mark_store_lost(&env, &dir, "lost by the run")
                .await
                .expect("the mark is written");
            let _ = ananke_shard::server::run(env, config).await;
        });
    }
}

/// What the node traced of its ranges from `from` on, a line each.
fn story(run: &mut Run, from: usize, node: u64) -> Vec<String> {
    run.sim()
        .trace_from(from)
        .iter()
        .filter(|record| on(record, node))
        .filter_map(|record| {
            let of = match record.event {
                TraceEvent::RangeCreated { range, .. }
                | TraceEvent::RangeDescriptor { range, .. }
                | TraceEvent::RangeSplit { range, .. }
                | TraceEvent::RaftSnapshot { range, .. }
                | TraceEvent::RaftSnapshotStartOver { range, .. }
                | TraceEvent::RangeRemoved { range, .. } => range,
                _ => PARENT,
            };
            if of != PARENT && of < FIRST_RANGE + super::RANGES {
                return None;
            }
            let what = match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause,
                    start,
                    end,
                    generation,
                    floor_index,
                    ..
                } => format!(
                    "created {range} by {cause:?} [{}, {}) generation {generation} floor {floor_index}",
                    user(start),
                    user(end)
                ),
                TraceEvent::RangeDescriptor {
                    range,
                    index,
                    start,
                    end,
                    generation,
                    voters,
                    ..
                } => format!(
                    "descriptor of {range} at {index} [{}, {}) generation {generation} voters {voters:?}",
                    user(start),
                    user(end)
                ),
                TraceEvent::RangeSplit {
                    range,
                    right,
                    key,
                    index,
                } => format!("split of {range} at {index}, {} makes {right}", user(key)),
                TraceEvent::RaftSnapshot {
                    range,
                    last_index,
                    taken,
                    ..
                } => format!("snapshot of {range} at {last_index}, taken {taken}"),
                TraceEvent::RaftSnapshotStartOver {
                    range,
                    from,
                    reason,
                    ..
                } => format!("stream of {range} from {from} refused: {reason:?}"),
                TraceEvent::RangeRemoved { range, .. } => format!("removed {range}"),
                TraceEvent::RangesRestated { .. } => "restated".to_owned(),
                TraceEvent::NodeRestarted { .. } => "restarted".to_owned(),
                TraceEvent::RaftServerFailed { reason, .. } => format!("failed: {reason}"),
                _ => return None,
            };
            Some(format!("{} us: {what}", record.at.as_nanos() / 1000))
        })
        .collect()
}

/// What one run of [`mix`] showed.
#[derive(Clone, Debug)]
pub struct Mix {
    /// What the node traced of its ranges after its loss.
    pub story: Vec<String>,
    /// Check 8's install clause, where it names an install of another range over what the
    /// parent's wide descriptor names (the fourth window).
    pub under: Option<String>,
    /// The same clause, where it names an install of the parent over another range's keys (the
    /// worse half of the fourth window).
    pub over: Option<String>,
    /// The ranges that the node could not come back to.
    pub stuck: Vec<u64>,
    /// The run in words.
    pub line: String,
    /// What does not hold, but for check 8's overlap clause.
    pub wrong: Vec<String>,
    /// Check 8's overlap clause, if it fails.
    pub overlap: Option<String>,
    /// How many splits found their right half on a node.
    pub beside: usize,
    /// How many streams the node refused for an overlap.
    pub refused: usize,
    /// The least time between an install of a right half on the node and the split that makes
    /// it there, in microseconds.
    pub near: Option<u128>,
}

/// One run.
///
/// # Errors
///
/// What did not come about, with the seed.
pub fn mix(
    seed: u64,
    range: RangeVariants,
    joins: bool,
    compact: bool,
) -> Result<Mix, String> {
    let mut world = world(seed, range, joins, compact)?;
    drive(&mut world, joins).map_err(|why| {
        let len = world.run.sim().trace_len();
        let from = world.from.min(len);
        let node = world.node;
        let story = story(&mut world.run, from, node);
        let spans = format!("{:?}", world.spans);
        format!("{why}; node {node}, {spans}\n    {}", story.join("\n    "))
    })
}

fn world(seed: u64, range: RangeVariants, joins: bool, compact: bool) -> Result<World, String> {
    let threshold = 5 + Draw(seed ^ 0xc0).below(30);
    let run = Run::of(seed, NODES + u64::from(joins), |config| {
        config.range_variants = range;
        if compact {
            config.raft.snapshot_threshold = threshold;
        }
    })?;
    let mut draw = Draw(seed ^ 0xd214);
    let node = 1 + draw.below(NODES);
    let others: Vec<u64> = (1..=NODES).filter(|id| *id != node).collect();
    Ok(World {
        asked: 0,
        compact,
        stuck: Vec::new(),
        from: 0,
        run,
        draw,
        spans: vec![Span {
            id: PARENT,
            start: 0,
            end: LAST,
            votes: true,
        }],
        used: BTreeSet::new(),
        keys: BTreeMap::new(),
        node,
        others: [others[0], others[1]],
    })
}

fn drive(world: &mut World, joins: bool) -> Result<Mix, String> {
    let node = world.node;
    if joins && world.draw.below(2) == 0 {
        world.change(0, false)?;
    }
    world.split(0)?;
    for _ in 0..1 + world.draw.below(4) {
        let at = world.any();
        if joins && world.draw.below(2) == 0 {
            if world.spans[at].votes {
                world.change(at, false)?;
            }
        } else {
            world.split(at)?;
        }
        world.busy(at, 4)?;
    }
    for at in 0..world.spans.len() {
        world.data(at)?;
        world.data(at)?;
        let others = world.others;
        let to = world.draw.one(&others);
        world.lead(at, to)?;
    }

    let lost = world.run.node(node);
    world.run.crash(node);
    let parents = raft::leader_of_range(&world.run.cluster.sim, PARENT);
    let cut = parents != node && world.draw.below(4) != 0;
    if cut {
        let other = world.run.node(parents);
        world.run.sim().partition(&[lost], &[other]);
    }
    let from = world.run.sim().trace_len();
    world.from = from;
    let mut plan: Vec<(u64, Event)> = Vec::new();
    if cut {
        plan.push((world.draw.below(900_000), Event::Heal));
    }
    if world.compact {
        for _ in 0..1 + world.draw.below(3) {
            plan.push((world.draw.below(1_200_000), Event::Busy));
        }
    }
    for _ in 0..world.draw.below(5) {
        let at = world.draw.below(1_500_000);
        match world.draw.below(9) {
            0..=2 => plan.push((at, Event::Stop)),
            3 => plan.push((at, Event::Lose)),
            4 | 5 => plan.push((at, Event::Split)),
            6 => plan.push((at, Event::Data)),
            7 => plan.push((at, Event::Lead)),
            _ => {
                plan.push((at, Event::Cut));
                plan.push((at + 100_000 + world.draw.below(500_000), Event::Heal));
            }
        }
    }
    let away: Vec<u64> = world
        .spans
        .iter()
        .filter(|span| !span.votes)
        .map(|span| span.id)
        .collect();
    for id in away {
        plan.push((world.draw.below(1_500_000), Event::Back(id)));
    }
    plan.sort_by_key(|(at, _)| *at);
    let (began, mut losses, mut since) = (world.run.sim().now(), 1, from);
    world.lose(0);
    let mut did = Vec::new();
    for (at, event) in plan {
        let (due, now) = (began + Duration::from_micros(at), world.run.sim().now());
        if now < due {
            world.run.sim().run_for(due.duration_since(now));
        }
        did.push(format!("{event:?}@{}", at / 1000));
        // Whether the node has come up on the store of its last loss. A stop before that could
        // take the loss's mark with it.
        let up = world.run.sim().trace_from(since).iter().any(|record| {
            on(record, node) && matches!(record.event, TraceEvent::RangesRestated { .. })
        });
        match event {
            Event::Heal => world.run.sim().heal(),
            Event::Cut => {
                let others = world.others;
                let other = world.draw.one(&others);
                let other = world.run.node(other);
                world.run.sim().partition(&[lost], &[other]);
            }
            Event::Stop if up => {
                world.run.crash(node);
                let down = 10 + world.draw.below(200);
                world.run.sim().run_for(ms(down));
                world.run.restart(node, false, |_| {});
            }
            Event::Lose if up => {
                world.run.crash(node);
                since = world.run.sim().trace_len();
                world.lose(losses);
                losses += 1;
            }
            Event::Stop | Event::Lose => {}
            Event::Split => {
                let at = world.any();
                // A range with a change in flight takes no split.
                if !world.stuck.contains(&world.spans[at].id) {
                    world.split(at)?;
                }
            }
            Event::Data => {
                let at = world.any();
                world.data(at)?;
            }
            Event::Lead => {
                let at = world.any();
                let others = world.others;
                let to = world.draw.one(&others);
                world.lead(at, to)?;
            }
            Event::Back(id) => {
                world.run.sim().heal();
                let at = world
                    .spans
                    .iter()
                    .position(|span| span.id == id)
                    .expect("the range is kept");
                world.back(at);
            }
            Event::Busy => {
                let at = if world.draw.below(2) == 0 {
                    0
                } else {
                    world.any()
                };
                world.busy(at, 9)?;
            }
        }
    }
    world.run.sim().heal();
    for at in 0..world.spans.len() {
        if !world.spans[at].votes && !world.stuck.contains(&world.spans[at].id) {
            world.back(at);
        }
    }
    world.run.sim().run_for(Duration::from_secs(4));
    for at in 0..world.spans.len() {
        world.data(at)?;
    }
    world.run.sim().run_for(Duration::from_secs(3));

    let story = story(&mut world.run, from, node);
    let records = world.run.sim().trace();
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&world.run.cluster.nodes[at].1.engine.dir, losses);
    world.run.crash(node);
    world.run.sim().restart(lost);
    let (first, last) = (user_key(b"k0"), user_key(b"k2"));
    let Some(disk) = keys_on_disk(world.run.sim(), lost, &store, first, last) else {
        return world.run.not_built("the node's disk was not read");
    };
    let disk: BTreeSet<String> = disk
        .iter()
        .map(|key| String::from_utf8_lossy(key).into_owned())
        .collect();

    let mut wrong = Vec::new();
    for record in &records {
        if let TraceEvent::RaftServerFailed { server, reason } = &record.event {
            wrong.push(format!("server {server} stopped: {reason}"));
        }
    }
    let mut checker = ananke_raft::invariants::Checker::for_membership(
        usize::try_from(NODES).expect("small"),
        fixture::config(1).raft.election_ticks.0,
    );
    checker.extend(crate::traced(&records));
    if let Err(why) = checker.verdict() {
        wrong.push(format!("the log's checks: {why}"));
    }
    let folds = invariants::folded_for_moves(&records);
    let (mut overlap, mut under, mut over) = (None, None, None);
    for (fold, verdict) in folds.verdicts() {
        if let Err(why) = verdict {
            let theirs = format!("overlaps its replica of range {PARENT} over");
            if fold == Fold::Overlap {
                overlap = Some(why.replace("\\0", ""));
            } else if fold == Fold::InstallSpan && why.contains(&theirs) {
                under = Some(why.replace("\\0", ""));
            } else if fold == Fold::InstallSpan
                && why.contains(&format!("an install of range {PARENT} on"))
            {
                over = Some(why.replace("\\0", ""));
            } else {
                wrong.push(format!("{fold:?}: {}", why.replace("\\0", "")));
            }
        }
    }
    if let Err(why) = raft::payload_is_well_formed(&records, &raft::Cluster::Node.hosted()) {
        wrong.push(format!("the payloads: {why}"));
    }
    let missing: Vec<_> = world
        .keys
        .iter()
        .filter(|(key, id)| {
            // The range that holds the key at the end, which a later split may have made.
            let holder = world
                .spans
                .iter()
                .find(|span| {
                    let first = span.first();
                    let last = name(span.end);
                    key.as_bytes() >= &first[..] && key.as_str() < last.as_str()
                })
                .map_or(**id, |span| span.id);
            !disk.contains(*key) && !world.stuck.contains(&holder)
        })
        .collect();
    if !missing.is_empty() {
        wrong.push(format!("keys that are not on the node's disk: {missing:?}"));
    }
    let open: Vec<_> = folds
        .owners()
        .installed_voters()
        .iter()
        .filter(|wait| wait.node == node && wait.ended.is_none())
        .map(|wait| (wait.parent, wait.index, wait.right))
        .collect();
    if !open.is_empty() {
        wrong.push(format!("right halves that never came: {open:?}"));
    }

    let theirs = || {
        records[from..]
            .iter()
            .filter(move |record| on(record, node))
    };
    let refused = theirs()
        .filter(|record| {
            matches!(
                record.event,
                TraceEvent::RaftSnapshotStartOver {
                    reason: StartOver::Overlaps,
                    ..
                }
            )
        })
        .count();
    let came: Vec<_> = theirs()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                ..
            } => Some((range, record.at)),
            _ => None,
        })
        .collect();
    let applied: Vec<_> = theirs()
        .filter_map(|record| match record.event {
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => Some((range, index, right, record.at)),
            _ => None,
        })
        .collect();
    let near = applied
        .iter()
        .flat_map(|(_, _, right, split)| {
            came.iter()
                .filter(move |(range, _)| range == right)
                .map(move |(_, install)| {
                    if install < split {
                        split.duration_since(*install).as_micros()
                    } else {
                        install.duration_since(*split).as_micros()
                    }
                })
        })
        .min();
    let beside = folds.owners().splits_beside_their_right_half();
    let layout: Vec<_> = world
        .spans
        .iter()
        .map(|span| format!("{}:[{},{})", span.id, span.start, span.end))
        .collect();
    let line = format!(
        "node {node}, {}, stuck {:?}, cut {cut}, {}; losses {losses}; splits applied there {}; installs there \
         {}; beside {beside}; refused {refused}; nearest {near:?} us; keys {}",
        layout.join(" "),
        world.stuck,
        did.join(" "),
        applied.len(),
        came.len(),
        disk.len()
    );
    let stuck = world.stuck.clone();
    Ok(Mix {
        stuck,
        story,
        over,
        under,
        line,
        wrong,
        overlap,
        beside,
        refused,
        near,
    })
}

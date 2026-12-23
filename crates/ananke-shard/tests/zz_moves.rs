//! Review only, never merged. A model of one node's disk writes traces, correct and broken,
//! and three folds of check 8 are asked of each: the branch's, main's, and the branch's
//! with what a cut start stated kept.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{
    ApplyEffect, Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, RecoveredAs,
    TraceEvent,
};
use ananke_raft::apply::user_key;
use ananke_shard::{invariants, rev_fix, rev_main};
use bytes::Bytes;

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

struct Split {
    parent: u64,
    index: u64,
    right: u64,
    key: &'static [u8],
}

static SPLITS: [Split; 6] = [
    Split { parent: 2, index: 9, right: 6, key: b"m" },
    Split { parent: 2, index: 19, right: 8, key: b"g" },
    Split { parent: 6, index: 15, right: 7, key: b"t" },
    Split { parent: 8, index: 24, right: 14, key: b"j" },
    Split { parent: 6, index: 25, right: 12, key: b"p" },
    Split { parent: 2, index: 29, right: 10, key: b"c" },
];

const RANGES: [u64; 7] = [2, 6, 7, 8, 10, 12, 14];

fn split_making(right: u64) -> Option<usize> {
    SPLITS.iter().position(|split| split.right == right)
}

fn floor(range: u64) -> u64 {
    split_making(range).map_or(0, |at| SPLITS[at].index)
}

/// The span of `range` where its replica has applied `at`.
fn span(range: u64, at: u64) -> (&'static [u8], &'static [u8]) {
    let (start, mut end): (&'static [u8], &'static [u8]) = match split_making(range) {
        None => (&b"a"[..], &b"z"[..]),
        Some(s) => (SPLITS[s].key, span(SPLITS[s].parent, SPLITS[s].index - 1).1),
    };
    for split in &SPLITS {
        if split.parent == range && split.index <= at {
            end = split.key;
        }
    }
    (start, end)
}

fn record(node: u64, ms: u64, event: TraceEvent) -> TraceRecord {
    let at = Instant::from_nanos(ms * 1_000_000);
    TraceRecord { at, decided: at, node: Some(NodeId::new(node as u32)), event }
}

fn raft_span(range: u64) -> (Bytes, Bytes) {
    let span = ananke_raft::store::KeyPrefix::group(range).span();
    (span.start, span.end)
}

fn keys((start, end): (&[u8], &[u8])) -> (Bytes, Bytes) {
    (user_key(start), user_key(end))
}

/// What a trace says of node 1, read off its records alone and written apart from the folds.
#[derive(Clone, Default)]
struct Said {
    /// The replicas the trace has shown node 1 to have.
    shown: BTreeSet<u64>,
    /// How far it has put each of them.
    past: BTreeMap<u64, u64>,
    /// The switches with no read-back yet.
    pending: BTreeSet<u64>,
    up: bool,
    stated: BTreeSet<u64>,
    /// The right halves a closed start did not state though the trace had shown them.
    lost: BTreeSet<u64>,
}

impl Said {
    fn reach(&mut self, range: u64, at: u64) {
        let past = self.past.entry(range).or_insert(at);
        *past = (*past).max(at);
    }

    fn read(&mut self, record: &TraceRecord, voter: &[bool; 6]) {
        if record.node != Some(NodeId::new(1)) {
            return;
        }
        match &record.event {
            TraceEvent::RangeCreated { range, floor_index, .. } => {
                self.shown.insert(*range);
                self.reach(*range, *floor_index);
            }
            TraceEvent::RangeDescriptor { range, applied, .. } => {
                self.shown.insert(*range);
                if !self.up {
                    self.stated.insert(*range);
                    if !self.pending.remove(range) {
                        for (s, split) in SPLITS.iter().enumerate() {
                            if split.parent == *range
                                && split.index <= *applied
                                && self.past.get(range).is_none_or(|past| *past < split.index)
                                && voter[s]
                            {
                                self.shown.insert(split.right);
                            }
                        }
                    }
                }
                self.reach(*range, *applied);
            }
            TraceEvent::RangeSplit { range, right, index, .. } => {
                self.reach(*range, *index);
                self.pending.remove(range);
                if voter[split_making(*right).unwrap()] {
                    self.shown.insert(*right);
                }
            }
            TraceEvent::RaftSnapshot { range, last_index, taken: false, .. } if self.up => {
                self.reach(*range, *last_index);
                self.pending.remove(range);
            }
            TraceEvent::SpanInstalled { spans, .. } if self.up => {
                for range in RANGES {
                    if spans.contains(&raft_span(range)) {
                        self.pending.insert(range);
                    }
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.shown.remove(range);
                self.past.remove(range);
                self.pending.remove(range);
            }
            TraceEvent::RaftRefused { .. } => {
                self.shown.clear();
                self.past.clear();
                self.pending.clear();
                self.stated.clear();
            }
            TraceEvent::NodeCrashed { .. } => {
                self.up = false;
                self.stated.clear();
            }
            TraceEvent::RangesRestated { .. } => {
                self.up = true;
                for range in &self.shown {
                    if let Some(s) = split_making(*range)
                        && voter[s]
                        && !self.stated.contains(range)
                    {
                        self.lost.insert(*range);
                    }
                }
                let stated = std::mem::take(&mut self.stated);
                self.past.retain(|range, _| stated.contains(range));
                self.pending.clear();
            }
            _ => {}
        }
    }
}

/// Whether a wait of node 1 for `right`, since `since`, ended at `ended`, ran on while the
/// trace shows node 1 to have that right half: it had it when the split was known and the
/// install had switched, or was given it after that and the wait did not end there. A split
/// first known after node 1 was given its right half is left out: main documents that wait.
fn runs_on(
    records: &[TraceRecord],
    parent: u64,
    index: u64,
    right: u64,
    since: Instant,
    ended: Option<Instant>,
) -> bool {
    let one = Some(NodeId::new(1));
    let known = records.iter().find_map(|record| match &record.event {
        TraceEvent::RangeDescriptor { range, index: at, .. }
            if (*range, *at) == (parent, index) && record.node != one =>
        {
            Some(record.at)
        }
        TraceEvent::RangeCreated { range, cause: RangeCause::Split, .. } if *range == right => {
            Some(record.at)
        }
        _ => None,
    });
    let Some(known) = known else { return false };
    let from = known.max(since);
    let mut has = false;
    let (mut starting, mut stated) = (false, false);
    for record in records.iter().filter(|record| record.node == one) {
        if record.at > from && ended.is_some_and(|ended| record.at >= ended) {
            return has;
        }
        if record.at > from && has {
            return true;
        }
        let gives = match &record.event {
            TraceEvent::NodeCrashed { .. } => {
                (starting, stated) = (true, false);
                false
            }
            TraceEvent::RangeDescriptor { range, .. } if *range == right && starting => {
                stated = true;
                false
            }
            TraceEvent::RangesRestated { .. } => {
                starting = false;
                std::mem::take(&mut stated)
            }
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                *range == right
            }
            TraceEvent::RangeRemoved { range, .. } if *range == right => {
                has = false;
                false
            }
            TraceEvent::RaftRefused { .. } => {
                has = false;
                false
            }
            _ => false,
        };
        if gives {
            if !has && record.at < known {
                return false;
            }
            has = true;
        }
    }
    has
}

#[derive(Clone, Copy, Default)]
struct Shape {
    broken: bool,
    moves: bool,
    gap: bool,
}

struct World {
    rng: Rng,
    shape: Shape,
    records: Vec<TraceRecord>,
    now: u64,
    voter: [bool; 6],
    known: [bool; 6],
    disk: BTreeMap<u64, u64>,
    /// On the disk of a node whose start opened no store of them.
    unopened: BTreeMap<u64, u64>,
    /// Range 2 re-seeded and still with no descriptor: the index its log has reached.
    bare: Option<u64>,
    /// What a correct node would have.
    should: BTreeSet<u64>,
    /// The right halves a closed start did not state though the node should have had them.
    lost: BTreeSet<u64>,
    cut_starts: usize,
    crash_cuts: usize,
    removals: usize,
    refusals: usize,
    said: Said,
}

impl World {
    fn new(seed: u64, shape: Shape) -> Self {
        let mut rng = Rng(seed.wrapping_mul(0x5851_F42D_4C95_7F2D) ^ 0x1405_7B7E_F767_814F);
        let mut voter = [true; 6];
        for voter in &mut voter {
            *voter = !rng.chance(20);
        }
        let mut world = Self {
            rng,
            shape,
            records: Vec::new(),
            now: 1,
            voter,
            known: [false; 6],
            disk: BTreeMap::new(),
            unopened: BTreeMap::new(),
            bare: None,
            should: BTreeSet::new(),
            lost: BTreeSet::new(),
            cut_starts: 0,
            crash_cuts: 0,
            removals: 0,
            refusals: 0,
            said: Said::default(),
        };
        if world.rng.chance(80) {
            // Configuration names range 2 on node 1.
            world.disk.insert(2, 0);
            world.should.insert(2);
            world.creates(2, 0, RangeCause::Bootstrap);
            world.trace(TraceEvent::RaftRecovered {
                server: 1,
                range: 2,
                term: 1,
                applied: 0,
                last_index: 0,
                incarnation: 1,
                state: RecoveredAs::Neither,
            });
            world.states(2, 0);
        }
        world.restates();
        world
    }

    fn trace_on(&mut self, node: u64, event: TraceEvent) {
        self.now += 1;
        let record = record(node, self.now, event);
        self.said.read(&record, &self.voter);
        self.records.push(record);
    }

    fn trace(&mut self, event: TraceEvent) {
        self.trace_on(1, event);
    }

    fn creates(&mut self, range: u64, at: u64, cause: RangeCause) {
        let (start, end) = keys(span(range, at));
        self.trace(TraceEvent::RangeCreated {
            range,
            cause,
            parent: split_making(range)
                .filter(|_| cause == RangeCause::Split)
                .map(|s| SPLITS[s].parent),
            start,
            end,
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: at,
            floor_term: 1,
            incarnation: 7,
        });
    }

    fn states(&mut self, range: u64, at: u64) {
        let (start, end) = keys(span(range, at));
        self.trace(TraceEvent::RangeDescriptor {
            range,
            index: at,
            applied: at,
            start,
            end,
            generation: 1,
            voters: vec![1, 2, 3],
            state: RangeState::Live,
        });
    }

    fn switches(&mut self, range: u64, replaced: (&[u8], &[u8])) {
        let spans = vec![raft_span(range), keys(replaced)];
        self.trace(TraceEvent::SpanInstalled {
            manifest: 9,
            spans,
            seq: 9,
            removed: Vec::new(),
            rewritten: Vec::new(),
            added: Vec::new(),
            repair: None,
        });
    }

    fn read_back(&mut self, range: u64, at: u64) {
        self.trace(TraceEvent::RaftSnapshot {
            server: 1,
            range,
            last_index: at,
            last_term: 1,
            taken: false,
        });
    }

    fn restates(&mut self) {
        let ranges: Vec<u64> = self.disk.keys().copied().collect();
        self.trace(TraceEvent::RangesRestated { ranges, run: 1 });
        for range in &self.should {
            if let Some(s) = split_making(*range)
                && self.voter[s]
                && !self.disk.contains_key(range)
            {
                self.lost.insert(*range);
            }
        }
    }

    /// The records of split `s` on `node`, whose replica of the parent has just applied it.
    fn split_on(&mut self, node: u64, s: usize, creates: bool) {
        let split = &SPLITS[s];
        let mut voters: Vec<u64> = if self.voter[s] { vec![1] } else { Vec::new() };
        voters.extend([10 + s as u64, 50]);
        self.trace_on(
            node,
            TraceEvent::RangeSplit {
                range: split.parent,
                right: split.right,
                key: user_key(split.key),
                index: split.index,
            },
        );
        let (start, end) = keys(span(split.parent, split.index));
        self.trace_on(
            node,
            TraceEvent::RangeDescriptor {
                range: split.parent,
                index: split.index,
                applied: split.index,
                start,
                end,
                generation: 1,
                voters: voters.clone(),
                state: RangeState::Live,
            },
        );
        self.known[s] = true;
        if creates {
            let (start, end) = keys(span(split.right, split.index));
            self.trace_on(
                node,
                TraceEvent::RangeCreated {
                    range: split.right,
                    cause: RangeCause::Split,
                    parent: Some(split.parent),
                    start,
                    end,
                    generation: 1,
                    voters,
                    floor_index: split.index,
                    floor_term: 1,
                    incarnation: 8,
                },
            );
        }
    }

    fn vanishes(&mut self) {
        if self.shape.broken && !self.disk.is_empty() {
            let at = self.rng.below(self.disk.len() as u64) as usize;
            let range = *self.disk.keys().nth(at).unwrap();
            self.disk.remove(&range);
        }
    }

    /// The store loses an applied split: its parent goes back below it, and the right half and
    /// what was split from that go.
    fn goes_back(&mut self) {
        if !self.shape.broken {
            return;
        }
        let past: Vec<usize> = (0..6)
            .filter(|&s| self.disk.get(&SPLITS[s].parent).is_some_and(|at| *at >= SPLITS[s].index))
            .collect();
        if past.is_empty() {
            return;
        }
        let split = &SPLITS[past[self.rng.below(past.len() as u64) as usize]];
        let least = floor(split.parent);
        let at = least + self.rng.below(split.index - least);
        self.disk.insert(split.parent, at);
        let mut gone = vec![(split.parent, at)];
        while let Some((parent, at)) = gone.pop() {
            for other in &SPLITS {
                if other.parent == parent && other.index > at && self.disk.remove(&other.right).is_some() {
                    gone.push((other.right, 0));
                }
            }
        }
    }

    fn crashes(&mut self) {
        self.trace(TraceEvent::NodeCrashed { node: NodeId::new(1) });
        if self.rng.chance(30) {
            self.vanishes();
        } else if self.rng.chance(20) {
            self.goes_back();
        }
        loop {
            if self.rng.chance(30) {
                self.another_applies();
            }
            let unopened = std::mem::take(&mut self.unopened);
            self.disk.extend(unopened);
            if self.rng.chance(5) {
                self.refusals += 1;
                self.trace(TraceEvent::RaftRefused { server: 1, reason: "lost".to_owned() });
                self.disk.clear();
                self.should.clear();
                self.bare = Some(0);
            }
            if self.shape.broken && self.rng.chance(20) && !self.disk.is_empty() {
                let at = self.rng.below(self.disk.len() as u64) as usize;
                let range = *self.disk.keys().nth(at).unwrap();
                let index = self.disk.remove(&range).unwrap();
                self.unopened.insert(range, index);
            }
            let cut = self
                .rng
                .chance(25)
                .then(|| self.rng.below(self.disk.len() as u64 + 1) as usize);
            let held: Vec<(u64, u64)> = self.disk.iter().map(|(r, at)| (*r, *at)).collect();
            for (range, at) in held.iter().take(cut.unwrap_or(usize::MAX)) {
                self.trace(TraceEvent::RaftRecovered {
                    server: 1,
                    range: *range,
                    term: 1,
                    applied: *at,
                    last_index: *at,
                    incarnation: 1,
                    state: RecoveredAs::Neither,
                });
                if self.rng.chance(20) {
                    // The restated record of a snapshot.
                    self.read_back(*range, *at);
                }
                self.states(*range, *at);
                if self.rng.chance(10) {
                    self.another_applies();
                }
            }
            if cut.is_some() {
                self.cut_starts += 1;
                self.trace(TraceEvent::NodeCrashed { node: NodeId::new(1) });
                if self.rng.chance(30) {
                    self.vanishes();
                } else if self.rng.chance(20) {
                    self.goes_back();
                }
                continue;
            }
            self.restates();
            return;
        }
    }

    /// A crash falls here with this chance in a hundred.
    fn cut(&mut self, percent: u64) -> bool {
        let cut = self.rng.chance(percent);
        if cut {
            self.crash_cuts += 1;
            self.crashes();
        }
        cut
    }

    fn free(&self, range: u64, at: u64) -> bool {
        let (start, end) = span(range, at);
        self.disk.iter().all(|(other, index)| {
            let (from, to) = span(*other, *index);
            *other == range || end <= from || to <= start
        })
    }

    fn advances(&mut self) {
        let bare = self.bare.filter(|_| self.rng.chance(40));
        let (range, at) = if let Some(at) = bare {
            (2, at)
        } else if self.disk.is_empty() {
            return;
        } else {
            let n = self.rng.below(self.disk.len() as u64) as usize;
            let (range, at) = self.disk.iter().nth(n).unwrap();
            (*range, *at)
        };
        let next = SPLITS
            .iter()
            .enumerate()
            .filter(|(_, split)| split.parent == range && split.index > at)
            .min_by_key(|(_, split)| split.index)
            .map(|(s, _)| s);
        let applies = self.rng.chance(60);
        let Some(s) = next.filter(|_| applies) else {
            let end = next.map_or(at + 4, |s| SPLITS[s].index);
            if end > at + 1 {
                let to = at + 1 + self.rng.below(end - at - 1);
                if bare.is_some() {
                    self.bare = Some(to);
                } else {
                    self.disk.insert(range, to);
                }
            }
            return;
        };
        let split = &SPLITS[s];
        let whole = span(range, at);
        if bare.is_some() && !self.free(2, 8) {
            return;
        }
        self.unopened.remove(&split.right);
        if self.disk.contains_key(&split.right) {
            return;
        }
        self.disk.insert(range, split.index);
        self.should.insert(range);
        if bare.is_some() {
            self.bare = None;
        }
        if self.voter[s] {
            let makes = !(self.shape.broken && self.rng.chance(15));
            if makes {
                self.disk.insert(split.right, split.index);
            }
            self.should.insert(split.right);
            if self.cut(20) {
                return;
            }
            self.split_on(1, s, makes);
        } else {
            self.switches(range, (split.key, whole.1));
            if self.cut(20) {
                return;
            }
            self.split_on(1, s, false);
        }
        if self.cut(5) {
            return;
        }
        self.trace(TraceEvent::RaftApply {
            server: 1,
            range,
            index: split.index,
            entry_term: 1,
            hash: 1,
            key: None,
            effect: ApplyEffect::Took,
        });
    }

    fn installs(&mut self) {
        let range = RANGES[self.rng.below(RANGES.len() as u64) as usize];
        let held = self.disk.get(&range).copied();
        let least = held.map_or(floor(range).max(1), |at| at + 1);
        let at = least + self.rng.below(12);
        let replaced = span(range, held.unwrap_or(at));
        if !self.free(range, at) {
            return;
        }
        if range == 2 {
            self.bare = None;
        }
        self.unopened.remove(&range);
        self.switches(range, replaced);
        self.disk.insert(range, at);
        self.should.insert(range);
        if self.cut(20) {
            return;
        }
        if held.is_none() {
            self.creates(range, at, RangeCause::Snapshot);
            if self.cut(8) {
                return;
            }
        }
        self.read_back(range, at);
        if self.cut(8) {
            return;
        }
        self.states(range, at);
    }

    fn removes(&mut self) {
        if self.disk.is_empty() || !self.shape.moves {
            return;
        }
        let n = self.rng.below(self.disk.len() as u64) as usize;
        let (range, at) = self.disk.iter().map(|(r, at)| (*r, *at)).nth(n).unwrap();
        self.removals += 1;
        self.disk.remove(&range);
        self.should.remove(&range);
        self.switches(range, span(range, at));
        if self.shape.gap && self.cut(30) {
            return;
        }
        self.trace(TraceEvent::RangeRemoved {
            range,
            generation: 1,
            incarnation: 1,
            cause: RangeRemovedCause::Collected,
        });
    }

    fn another_applies(&mut self) {
        let s = self.rng.below(6) as usize;
        if !self.known[s] {
            self.split_on(10 + s as u64, s, true);
        }
    }

    fn runs(mut self, steps: u64) -> Self {
        for _ in 0..steps {
            match self.rng.below(100) {
                0..30 => self.advances(),
                30..55 => self.installs(),
                55..70 => self.removes(),
                70..85 => self.crashes(),
                _ => self.another_applies(),
            }
            if self.shape.broken && self.rng.chance(3) {
                self.vanishes();
            }
        }
        // Every split is known in the end, and one more start is asked.
        if self.rng.chance(50) {
            for s in 0..6 {
                if !self.known[s] {
                    self.split_on(10 + s as u64, s, true);
                }
            }
        }
        self
    }
}

#[derive(Default, Debug, Clone)]
struct Tally {
    worlds: usize,
    records: usize,
    removals: usize,
    refusals: usize,
    cut_starts: usize,
    crash_cuts: usize,
    /// Worlds where a right half was lost at a start, by the disk; where the trace shows it.
    lost: usize,
    shown: usize,
    /// By fold: new, fixed, main. Fires where no start lost a right half the trace shows.
    alarms: [usize; 3],
    /// Fires on a world in which nothing at all is lost.
    alarms_sound: [usize; 3],
    /// Holds where one did.
    misses: [usize; 3],
    /// The new fold's misses that main's fold catches.
    regressed: usize,
    /// Worlds where the new fold and the review's fixed one part: in a verdict at some
    /// record, in the waits or the excuses at the end.
    parts: [usize; 3],
    /// Worlds with no removal where waits or excuses differ from main's.
    waits_differ: usize,
    /// Correct worlds in which a fold's wait ran on though node 1 had the right half.
    ran_on: [usize; 3],
    waits_fixed_differ: usize,
    excused_differ: usize,
    cut_installs_differ: usize,
    others_differ: usize,
    examples: BTreeMap<String, String>,
}

fn told(records: &[TraceRecord]) -> String {
    let mut out = String::new();
    for record in records {
        let node = record.node.unwrap().get();
        let line = match &record.event {
            TraceEvent::RangeCreated { range, cause, floor_index, .. } => {
                format!("created {range} by {} at {floor_index}", cause.as_str())
            }
            TraceEvent::RangeDescriptor { range, applied, voters, .. } => {
                format!("states {range} at {applied} voters {voters:?}")
            }
            TraceEvent::RangeSplit { range, right, index, .. } => {
                format!("split {range}@{index} into {right}")
            }
            TraceEvent::RaftSnapshot { range, last_index, .. } => {
                format!("read back {range} at {last_index}")
            }
            TraceEvent::SpanInstalled { spans, .. } => {
                let of: Vec<u64> =
                    RANGES.into_iter().filter(|r| spans.contains(&raft_span(*r))).collect();
                format!("switch of {of:?}")
            }
            TraceEvent::RangeRemoved { range, .. } => format!("removed {range}"),
            TraceEvent::RangesRestated { ranges, .. } => format!("restated {ranges:?}"),
            TraceEvent::NodeCrashed { .. } => "CRASH".to_owned(),
            TraceEvent::RaftRefused { .. } => "REFUSED".to_owned(),
            TraceEvent::RaftApply { range, index, .. } => format!("apply {range}@{index} took"),
            TraceEvent::RaftRecovered { .. } => continue,
            other => format!("{other:?}"),
        };
        out.push_str(&format!("n{node}: {line}; "));
    }
    out
}

fn example(tally: &mut Tally, class: &str, seed: u64, records: &[TraceRecord], more: &str) {
    let text = format!("seed {seed}, {} records: {}\n      {more}", records.len(), told(records));
    let kept = tally.examples.entry(class.to_owned()).or_insert_with(|| text.clone());
    if text.len() < kept.len() {
        *kept = text;
    }
}

fn judge(seed: u64, shape: Shape, tally: &mut Tally) {
    let mut rng = Rng(seed ^ 0xA5A5_5A5A);
    let steps = 1 + rng.below(16);
    let world = World::new(seed, shape).runs(steps);
    let mut new = invariants::OneOwnerPerKey::default();
    let mut fixed = rev_fix::OneOwnerPerKey::default();
    let mut main = rev_main::OneOwnerPerKey::default();
    let mut said = Said::default();
    let mut known = BTreeSet::new();
    let mut settled = [false; 3];
    let mut told_new = false;
    tally.worlds += 1;
    tally.records += world.records.len();
    tally.removals += world.removals;
    tally.refusals += world.refusals;
    tally.cut_starts += world.cut_starts;
    tally.crash_cuts += world.crash_cuts;
    tally.lost += usize::from(!world.lost.is_empty());
    let mut ever = false;
    let mut parted = false;
    for (n, record) in world.records.iter().enumerate() {
        new.push(record);
        fixed.push(record);
        main.push(record);
        said.read(record, &world.voter);
        if let TraceEvent::RangeDescriptor { range, index, .. } = &record.event
            && n > 0
            && let TraceEvent::RangeSplit { range: parent, right, index: at, .. } =
                &world.records[n - 1].event
            && (parent, at) == (range, index)
        {
            known.insert(*right);
        }
        parted |= new.right_half_verdict() != fixed.right_half_verdict();
        let truth = said.lost.iter().any(|right| known.contains(right));
        ever |= truth;
        let fires = [
            new.right_half_verdict().is_err(),
            fixed.right_half_verdict().is_err(),
            main.right_half_verdict().is_err(),
        ];
        // Judged once per world and fold, at the first record where the fold and the trace
        // part. An apply that makes no right half is caught at the apply, before any start.
        for (i, name) in ["new", "fixed", "main"].into_iter().enumerate() {
            if settled[i] || fires[i] == truth {
                continue;
            }
            let at_apply = matches!(record.event, TraceEvent::RaftApply { .. }) && fires[i];
            if at_apply && shape.broken {
                settled[i] = true;
                continue;
            }
            settled[i] = true;
            let verdicts = format!(
                "new {:?}\n      fixed {:?}\n      main {:?}\n      lost by the trace {:?}, by the disk {:?}, voters {:?}",
                new.right_half_verdict().err(),
                fixed.right_half_verdict().err(),
                main.right_half_verdict().err(),
                said.lost,
                world.lost,
                world.voter
            );
            if fires[i] {
                tally.alarms[i] += 1;
                let sound = world.lost.is_empty() && !shape.broken;
                tally.alarms_sound[i] += usize::from(sound);
                let class = format!("{name} fires, the trace shows no loss, broken {}", shape.broken);
                example(tally, &class, seed, &world.records[..=n], &verdicts);
            } else {
                tally.misses[i] += 1;
                let class = format!("{name} holds, the trace shows a loss");
                example(tally, &class, seed, &world.records[..=n], &verdicts);
                if i == 0 && fires[2] {
                    tally.regressed += 1;
                    example(tally, "new holds, main fires", seed, &world.records[..=n], &verdicts);
                }
            }
        }
        if !told_new && fires[2] && !fires[0] && truth {
            told_new = true;
        }
    }
    tally.shown += usize::from(ever);
    let ends = [
        parted,
        format!("{:?}", new.installed_voters()) != format!("{:?}", fixed.installed_voters()),
        format!("{:?}", new.excused()) != format!("{:?}", fixed.excused()),
    ];
    for (i, name) in ["verdicts", "waits", "excuses"].into_iter().enumerate() {
        tally.parts[i] += usize::from(ends[i]);
        if ends[i] {
            let more = format!(
                "new {:?} {:?} {:?}\n      fixed {:?} {:?} {:?}",
                new.right_half_verdict(), new.installed_voters(), new.excused(),
                fixed.right_half_verdict(), fixed.installed_voters(), fixed.excused(),
            );
            example(tally, &format!("new and fixed part in {name}"), seed, &world.records, &more);
        }
    }
    let others = [
        (new.overlap_verdict(), main.overlap_verdict()),
        (new.install_verdict(), main.install_verdict()),
        (new.created_twice_verdict(), main.created_twice_verdict()),
    ];
    if others.iter().any(|(a, b)| a != b) {
        tally.others_differ += 1;
        example(tally, "another clause differs", seed, &world.records, &format!("{others:?}"));
    }
    if !shape.broken {
        let of = [
            new.installed_voters().iter().map(|w| (w.parent, w.index, w.right, w.since, w.ended.map(|e| e.0))).collect::<Vec<_>>(),
            fixed.installed_voters().iter().map(|w| (w.parent, w.index, w.right, w.since, w.ended.map(|e| e.0))).collect(),
            main.installed_voters().iter().map(|w| (w.parent, w.index, w.right, w.since, w.ended.map(|e| e.0))).collect(),
        ];
        for (i, name) in ["new", "fixed", "main"].into_iter().enumerate() {
            let on = of[i].iter().find(|w| runs_on(&world.records, w.0, w.1, w.2, w.3, w.4));
            if let Some(wait) = on {
                tally.ran_on[i] += 1;
                example(tally, &format!("{name}: a wait runs on, removals {}", world.removals > 0), seed, &world.records, &format!("{wait:?} of {:?}", of[i]));
            }
        }
    }
    if world.removals == 0 && !shape.broken {
        let after = (format!("{:?}", fixed.installed_voters()), format!("{:?}", main.installed_voters()));
        tally.waits_fixed_differ += usize::from(after.0 != after.1);
        let waits = (format!("{:?}", new.installed_voters()), format!("{:?}", main.installed_voters()));
        if waits.0 != waits.1 {
            tally.waits_differ += 1;
            example(tally, "waits differ", seed, &world.records, &format!("{waits:#?}"));
        }
        let excused = (format!("{:?}", new.excused()), format!("{:?}", main.excused()));
        if excused.0 != excused.1 {
            tally.excused_differ += 1;
            example(tally, "excused differ", seed, &world.records, &format!("{excused:#?}"));
        }
        if new.crash_cut_installs() != main.crash_cut_installs() {
            tally.cut_installs_differ += 1;
        }
    }
}

fn swept(name: &str, shape: Shape, worlds: u64) -> Tally {
    let threads = 4;
    let parts: Vec<Tally> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                scope.spawn(move || {
                    let mut tally = Tally::default();
                    let mut seed = t;
                    while seed < worlds {
                        judge(seed, shape, &mut tally);
                        seed += threads;
                    }
                    tally
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let mut all = Tally::default();
    for part in parts {
        all.worlds += part.worlds;
        all.records += part.records;
        all.removals += part.removals;
        all.refusals += part.refusals;
        all.cut_starts += part.cut_starts;
        all.crash_cuts += part.crash_cuts;
        all.lost += part.lost;
        all.shown += part.shown;
        for i in 0..3 {
            all.alarms[i] += part.alarms[i];
            all.alarms_sound[i] += part.alarms_sound[i];
            all.misses[i] += part.misses[i];
            all.ran_on[i] += part.ran_on[i];
        }
        all.regressed += part.regressed;
        for i in 0..3 {
            all.parts[i] += part.parts[i];
        }
        all.waits_differ += part.waits_differ;
        all.waits_fixed_differ += part.waits_fixed_differ;
        all.excused_differ += part.excused_differ;
        all.cut_installs_differ += part.cut_installs_differ;
        all.others_differ += part.others_differ;
        for (class, text) in part.examples {
            let kept = all.examples.entry(class).or_insert_with(|| text.clone());
            if text.len() < kept.len() {
                *kept = text;
            }
        }
    }
    println!(
        "fuzz {name}: {} worlds, {} records, {} removals, {} refusals, {} cut starts, {} other cuts; \
         a right half lost in {} by the disk, in {} of a known split by the trace",
        all.worlds, all.records, all.removals, all.refusals, all.cut_starts, all.crash_cuts,
        all.lost, all.shown
    );
    println!(
        "fuzz {name}: new, fixed, main: fires with no loss shown {:?}, of them on sound worlds {:?}; \
         misses {:?}; the new misses what main's catches in {}",
        all.alarms, all.alarms_sound, all.misses, all.regressed
    );
    println!(
        "fuzz {name}: with no removal, waits differ from main's in {}, excused in {}, cut installs in {}; \
         another clause differs in {}",
        all.waits_differ, all.excused_differ, all.cut_installs_differ, all.others_differ
    );
    println!(
        "fuzz {name}: worlds where a wait runs on though the node has the right half, by new, fixed, main: \
         {:?}; with no removal, the fixed fold's waits differ from main's in {}",
        all.ran_on, all.waits_fixed_differ
    );
    println!(
        "fuzz {name}: worlds where the new fold and the review's fixed one part, in verdicts, \
         waits and excuses: {:?}",
        all.parts
    );
    for (class, text) in &all.examples {
        println!("fuzz {name}: EXAMPLE [{class}] {text}");
    }
    all
}

fn worlds() -> u64 {
    std::env::var("ANANKE_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(20) * 500_000
}

/// Node 1 applies the split at 9 with a crash that cuts it from the trace. Its next start
/// states range 2 past the split, and a crash cuts that start before the right half. The
/// start after it closes with no right half.
#[test]
fn cut_start_examples() {
    let made = |world: &mut World| {
        world.voter = [true; 6];
        world.records.clear();
        world.creates(2, 0, RangeCause::Bootstrap);
        world.states(2, 0);
        world.disk = BTreeMap::from([(2, 0)]);
        world.should = BTreeSet::from([2]);
        world.restates();
    };
    let crash = |world: &mut World| world.trace(TraceEvent::NodeCrashed { node: NodeId::new(1) });
    let closes = |world: &mut World, held: &[(u64, u64)]| {
        for (range, at) in held {
            world.states(*range, *at);
        }
        world.disk = held.iter().copied().collect();
        world.restates();
    };
    let verdicts = |world: &World| {
        let mut new = invariants::OneOwnerPerKey::default();
        let mut fixed = rev_fix::OneOwnerPerKey::default();
        let mut main = rev_main::OneOwnerPerKey::default();
        for record in &world.records {
            new.push(record);
            fixed.push(record);
            main.push(record);
        }
        [new.right_half_verdict(), fixed.right_half_verdict(), main.right_half_verdict()]
    };
    for known_first in [true, false] {
        let cases: [(&str, &[(u64, u64)]); 4] = [
            ("neither half", &[]),
            ("range 2 below the split", &[(2, 5)]),
            ("range 2 past the split and no right half", &[(2, 12)]),
            ("both halves", &[(2, 12), (6, 12)]),
        ];
        for (name, held) in cases {
            let mut world = World::new(1, Shape::default());
            made(&mut world);
            if known_first {
                world.split_on(10, 0, true);
            }
            crash(&mut world);
            world.states(2, 12);
            crash(&mut world);
            closes(&mut world, held);
            if !known_first {
                world.split_on(10, 0, true);
            }
            let [new, fixed, main] = verdicts(&world);
            println!(
                "cut start, split known {}, then a start with {name}: new {}, fixed {}, main {}",
                if known_first { "first" } else { "last" },
                if new.is_err() { "FAILS it" } else { "passes it" },
                if fixed.is_err() { "FAILS it" } else { "passes it" },
                if main.is_err() { "FAILS it" } else { "passes it" },
            );
            println!("      {}", told(&world.records));
            println!("      main says {main:?}");
        }
    }
}

/// Node 1 is installed past the split at 9 and is given its right half, which ends its wait.
/// It crashes. While it is down another node traces the parent's next split, at 19.
#[test]
fn later_split_examples() {
    let mut world = World::new(1, Shape::default());
    world.voter = [true; 6];
    world.records.clear();
    world.creates(2, 0, RangeCause::Bootstrap);
    world.states(2, 0);
    world.disk = BTreeMap::from([(2, 0)]);
    world.restates();
    world.split_on(10, 0, true);
    world.switches(2, span(2, 0));
    world.read_back(2, 12);
    world.states(2, 12);
    world.switches(6, span(6, 12));
    world.creates(6, 12, RangeCause::Snapshot);
    world.read_back(6, 12);
    world.states(6, 12);
    world.disk = BTreeMap::from([(2, 12), (6, 12)]);
    world.trace(TraceEvent::NodeCrashed { node: NodeId::new(1) });
    world.split_on(10, 1, true);
    let down = world.records.clone();
    world.states(2, 12);
    world.states(6, 12);
    world.restates();
    for (name, records) in [("still down", &down), ("back, with both", &world.records)] {
        let mut new = invariants::OneOwnerPerKey::default();
        let mut fixed = rev_fix::OneOwnerPerKey::default();
        let mut main = rev_main::OneOwnerPerKey::default();
        for record in records {
            new.push(record);
            fixed.push(record);
            main.push(record);
        }
        println!("later split, node 1 {name}: {}", told(records));
        println!("later split, node 1 {name}: new {} waits {:?}", new.installed_voters().len(), new.installed_voters());
        println!("later split, node 1 {name}: fixed {} waits {:?}", fixed.installed_voters().len(), fixed.installed_voters());
        println!("later split, node 1 {name}: main {} waits {:?}", main.installed_voters().len(), main.installed_voters());
        assert_eq!(main.installed_voters().len(), 1);
        assert_eq!(fixed.installed_voters().len(), 1);
        assert_eq!(new.installed_voters().len(), 1, "one wait for one right half");
    }
}

#[test]
fn fuzz_correct_nodes_with_moves() {
    let shape = Shape { broken: false, moves: true, gap: false };
    let all = swept("correct, moves", shape, worlds());
    assert_eq!((all.alarms[0], all.misses[0], all.lost, all.ran_on[0]), (0, 0, 0, 0));
}

#[test]
fn fuzz_correct_nodes_without_moves() {
    let shape = Shape { broken: false, moves: false, gap: false };
    let all = swept("correct, no moves", shape, worlds());
    assert_eq!((all.alarms[0], all.misses[0], all.lost, all.ran_on[0]), (0, 0, 0, 0));
}

#[test]
fn fuzz_broken_nodes_with_moves() {
    let shape = Shape { broken: true, moves: true, gap: false };
    let all = swept("broken, moves", shape, worlds());
    assert_eq!((all.misses[0], all.alarms_sound[0]), (0, 0), "the new fold");
}

#[test]
fn fuzz_broken_nodes_without_moves() {
    let shape = Shape { broken: true, moves: false, gap: false };
    let all = swept("broken, no moves", shape, worlds());
    assert_eq!((all.misses[0], all.alarms_sound[0]), (0, 0), "the new fold");
}

#[test]
fn fuzz_removals_a_crash_cuts() {
    let shape = Shape { broken: false, moves: true, gap: true };
    let _ = swept("correct, a crash cuts removals", shape, worlds() / 4);
}

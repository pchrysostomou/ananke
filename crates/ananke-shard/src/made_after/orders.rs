//! Whether a range that the rule takes for younger than a node's store is younger (D-326): a search of all orders of events
//! in small worlds. `docs/VOTES_AFTER_A_LOSS.md` has the rule and its proof.
//!
//! **A world.** Three nodes, of which node 3 loses its store once or twice. A line of two to four keys, with range L on the
//! left of range X at the start, both on all three nodes. Each range has one log of committed entries, since that it is one
//! is the matter of `ananke-raft/tests/votes_after_a_loss.rs`. **A state** is the logs, how far each node has applied each
//! of them, which ranges it has left for good, and of node 3 the mark or the word of each replica and the parts that it has
//! written down. **An event** is a node that applies the next entry, an install, the word, or the loss.
//!
//! **What is asked** in every state: if the rule says of a range that node 3 holds nothing of that it was made after the
//! loss, for a vote or for an install, then nobody had it before the last loss. Without one of its parts the rule is asked
//! for more: for an order in which an earlier store had a replica of the range or gave a vote in it, and somebody can ask
//! for a second one. The shortest such order is printed. [`Count`] has the other side, which nothing demands.
//!
//! **The rule is the code's:** [`Gone::proves`], [`Known::of_record`] behind [`crate::meta::merge`], [`MadeAfter::after`]
//! and [`crate::merge::merged`] are called, for each input once where there are few, and so is [`shown`], on a store of each
//! kind ([`answers`]). Which ranges the node asks for a part that is still of use is copied ([`Search::written`]).
//!
//! **As in the code, by reading:** both halves of a split get the next generation and the right one has gained nothing. The
//! right half is not made over another replica, nor where it was left, and has a mark unless the split lies behind the
//! parent's word. A merge begins with two live ranges. It is committed once all three nodes have applied the freeze, and a
//! node applies it only with its own frozen replica. A freeze keeps the generation, can come late, and is taken back only
//! once its attempt was. An entry needs two replicas that count, and a fence those of node 1 and 2. An install brings any
//! state that node 1 or 2 ever applied, also over a replica that has ended ([`crate::merge::replaced`]). Any state of a range
//! that somebody applied can have been told to the meta range or not.
//!
//! **Left out:** who leads, and time. An entry that would do nothing, which can only make the index in a word later. That one
//! attempt to merge freezes its right range twice. Changes of the voters do nothing but raise the generation, so no replica is collected.
//! A start: it can only lose parts of ranges that are gone from the node. That a range whose split is open does not merge,
//! which only forbids orders. A range that configuration names comes back by an install of its first state and not by its
//! log. The limit of 32 parts. That each install writes over the sender's parts is taken away in the one row that needs it:
//! there the sender's stay, as a program of before D-326 leaves them, and count as if a start had read them.
//!
//! **Shortcuts** of the search with [`Model::lean`]:
//! 1. An entry is committed as its first node applies it.
//! 2. The fence is no entry. It is committed and the word taken at once, with the end of the log at that moment.
//! 3. Before the first loss node 3 is the first one to apply each entry. What it had is lost with its store.
//! 4. Node 1 and 2 get no install, but where it matters whose parts come with it.
//! 5. A vote is given as soon as it can be.
//! 6. Node 1 and 2 are taken for one another where nothing else tells them apart.
//!
//! [`the_shortcuts_hide_no_fault`] compares this with a search that has none of the six. A replica that has applied the index
//! in its word is taken in both for one without a mark, since the code asks nothing else of it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig};
use ananke_raft::snapshot::{Repair, repair_writes};
use ananke_raft::store::{KeyPrefix, RaftStore};
use ananke_raft::types::{Configuration, ServerId};
use ananke_storage::EngineConfig;
use bytes::Bytes;

use super::{Gone, Known, MadeAfter, shown};
use crate::descriptor::RangeDescriptor;
use crate::merge::{Rules, merged};
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use ananke_env::{Environment, RangeState};

/// The most ranges that a state has room for, and the most parts that a node has written down.
const RANGES: usize = 6;
const PARTS: usize = 6;
/// Keys go from 0 to less than this, and generations too.
const KEYS: u8 = 8;
const GENERATIONS: u8 = 16;

/// Where a node stands in the log of a range: it holds nothing of it, it has left it for good, and from 1 on it has
/// applied so many entries and one less.
const NOTHING: u8 = 0;
const LEFT: u8 = u8::MAX;

/// What a replica of node 3 has: no mark, or its word and all up to the index in it. Or a mark and no word. From
/// `WORD` on it has its word with that index, and has yet to apply some of it.
const SPEAKS: u8 = 0;
const MARKED: u8 = 1;
const WORD: u8 = 2;

const THIRD: usize = 2;

/// The parts of the rule. Each is left out on its own to see what it is for.
#[derive(Clone, Copy, Debug)]
struct Rule {
    /// A replica with its word shows nothing before it has applied the index in it (`WordProvesAtOnce`).
    applied: bool,
    /// What it shows has a lower generation than the range (`ProofAtAnyGeneration`).
    later: bool,
    /// A replica with a mark and no word shows nothing (`MarkedReplicaProves`).
    told: bool,
    /// A record of a range that gained keys by a merge shows nothing.
    since: bool,
    /// A note counts only for the store that wrote it.
    own: bool,
    /// A replica that is frozen for a merge shows nothing (`FrozenReplicaProves`).
    thawed: bool,
}

const WHOLE: Rule = Rule {
    applied: true,
    later: true,
    told: true,
    since: true,
    own: true,
    thawed: true,
};

impl Rule {
    fn variants(self) -> RangeVariants {
        let broken = [
            (self.applied, RangeVariant::WordProvesAtOnce),
            (self.later, RangeVariant::ProofAtAnyGeneration),
            (self.told, RangeVariant::MarkedReplicaProves),
            (self.thawed, RangeVariant::FrozenReplicaProves),
        ];
        let broken: Vec<_> = broken.iter().filter(|(kept, _)| !kept).collect();
        RangeVariants::of(&broken.iter().map(|(_, broken)| *broken).collect::<Vec<_>>())
    }
}

/// A rule and the size of the world that it is tried in.
#[derive(Clone, Copy, Debug)]
struct Model {
    rule: Rule,
    /// The line has the keys from 0 to less than this, and range X begins at `border`.
    keys: u8,
    border: u8,
    splits: u8,
    merges: u8,
    /// Whether a freeze can be taken back.
    back: bool,
    /// Changes of the voters, which raise a generation and do nothing else here.
    changes: u8,
    losses: u8,
    /// Whether only an order counts in which an earlier store has voted, and not each in which the range was there before
    /// the loss.
    harm: bool,
    /// Leaves out what another order covers.
    lean: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Phase {
    Live,
    Merging(u8),
    Frozen(u8),
}

/// What a range's descriptor says behind an entry of its log.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Span {
    start: u8,
    end: u8,
    generation: u8,
    since: u8,
    phase: Phase,
}

impl Span {
    fn meets(&self, other: &Span) -> bool {
        self.start < other.end && other.start < self.end
    }

    fn descriptor(&self, range: usize) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(range as u64 + 2),
            start: key(self.start),
            end: key(self.end),
            generation: u64::from(self.generation),
            voters: Vec::new(),
            state: RangeState::Live,
            since: u64::from(self.since),
        }
    }
}

fn key(key: u8) -> Bytes {
    const LINE: &[u8] = b"abcdefgh";
    Bytes::from_static(&LINE[usize::from(key)..=usize::from(key)])
}

fn number(key: &Bytes) -> u8 {
    key[0] - b'a'
}

/// An entry of a range's log. `u8` is the number of an attempt to merge, but where it says so.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Entry {
    /// Where, and the number of the right half.
    Split(u8, u8),
    Begin(u8),
    Freeze(u8),
    Merge(u8),
    /// The attempt is given up, in the log of the left one.
    Abort(u8),
    /// And the right one is live again.
    Thaw(u8),
    Change,
    /// For a store of node 3.
    Fence(u8),
}

/// An attempt to merge: which range takes in which, where its first entry stands, and the generation of the right one
/// that it names.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Attempt {
    left: u8,
    begun: u8,
    right: u8,
    generation: u8,
}

/// The logs of all ranges, and the descriptor of each range at each place.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Logs {
    entries: Vec<Vec<Entry>>,
    spans: Vec<Vec<Span>>,
    attempts: Vec<Attempt>,
}

/// What a record of the meta range can say of a range: a key and a generation, and which states somebody has to have told
/// for that: one of the range, and one of another range that took the front of the record.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Record {
    key: u8,
    generation: u8,
    of: u8,
    cut: Option<(u8, u8)>,
}

/// Logs that were met, and what follows from them alone.
struct Page {
    logs: Logs,
    /// The logs with one more entry at the end of that range's.
    grown: Vec<(u8, Entry, u32)>,
    records: Vec<Vec<Record>>,
}

/// One event.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Act {
    /// The node is the first one to apply this next entry of the range.
    Grow(usize, usize, Entry),
    /// The range's log gets the entry, and nobody has applied it.
    Commit(usize, Entry),
    Apply(usize, usize),
    /// Which node gets which range at which place, and from whom.
    Install(usize, usize, u8, usize),
    /// Node 3 gets its word for the range, with the last place of the log.
    Told(usize),
    /// The same with this place.
    Word(usize, u8),
    /// The store of node 3 gives a vote for its placeholder.
    Vote(usize),
    Lose,
}

/// A part that is written down: the range that had it, the span and the generation. 0 is none.
type Part = u16;

fn part(range: usize, start: u8, end: u8, generation: u8) -> Part {
    (range as u16) << 10 | u16::from(start) << 7 | u16::from(end) << 4 | u16::from(generation)
}

fn parts_of(part: Part) -> (usize, u8, u8, u8) {
    let bits = |from: u16, many: u16| (part >> from & ((1 << many) - 1)) as u8;
    (usize::from(part >> 10), bits(7, 3), bits(4, 3), bits(0, 4))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct State {
    logs: u32,
    /// The number of node 3's store.
    store: u8,
    at: [[u8; RANGES]; 3],
    /// What each replica of node 3 has of its word.
    word: [u8; RANGES],
    /// The last place of each range that node 1 or 2 ever had, and that any node ever had.
    sent: [u8; RANGES],
    top: [u8; RANGES],
    /// The parts that are written down in the tables of each node.
    parts: [[Part; PARTS]; 3],
    /// Sets of ranges: those that were there as node 3 lost its last store, those of which an earlier store had a replica
    /// or in which it gave a vote, and the same of the store that it has now.
    old: u8,
    had: u8,
    has: u8,
    /// The attempts at which every node had the right range frozen at some time.
    ready: u8,
}

impl State {
    fn holds(&self, node: usize, range: usize) -> bool {
        !matches!(self.at[node][range], NOTHING | LEFT)
    }

    /// How many entries the node has applied. It holds the range.
    fn place(&self, node: usize, range: usize) -> usize {
        usize::from(self.at[node][range]) - 1
    }

    fn rebuilt(&self) -> bool {
        self.store > 1
    }

    fn bytes(&self) -> [u8; 88] {
        let mut to = [0; 88];
        to[..4].copy_from_slice(&self.logs.to_le_bytes());
        to[4..9].copy_from_slice(&[self.store, self.old, self.had, self.has, self.ready]);
        let mut next = 9;
        let rows = self.at.iter().chain([&self.word, &self.sent, &self.top]);
        for row in rows {
            to[next..next + RANGES].copy_from_slice(row);
            next += RANGES;
        }
        for part in self.parts.iter().flatten() {
            to[next..next + 2].copy_from_slice(&part.to_le_bytes());
            next += 2;
        }
        to
    }
}

/// What is wrong in a state: the ranges for which the rule says something that is not so.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Wrong {
    range: usize,
}

/// How often a range is young that node 3 holds nothing of, over all states: taken for one, or what is missing. The replica
/// that had its key is frozen, has yet to apply its word, or has no word. Each record of the range says that it gained keys
/// by a merge. Or no replica here had a key of it after the loss.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct Count {
    shown: u64,
    frozen: u64,
    behind: u64,
    marked: u64,
    merged: u64,
    never: u64,
}

struct Found {
    states: usize,
    depth: usize,
    wrong: Option<Wrong>,
    course: Vec<String>,
    count: Count,
}

struct Search {
    model: Model,
    /// What [`Gone::proves`] says of each span at each generation and each key at each.
    proves: Vec<bool>,
    /// What [`answers`] found.
    shown: [[bool; 3]; 3],
    pages: Vec<Page>,
    numbers: BTreeMap<Logs, u32>,
}

/// What [`shown`] says of a replica without a mark, of one with a mark and no word, and of one that has yet to apply the
/// index in its word, each with a live, a merging and a frozen range. It asks a store and no node. So the stores are made
/// here, in the simulator, as an install leaves them. A replica that has applied that index has to be as good as one
/// without a mark.
fn answers(variants: RangeVariants) -> [[bool; 3]; 3] {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    let said: Arc<Mutex<Vec<[bool; 3]>>> = Arc::default();
    env.clone().spawn("stores", {
        let said = said.clone();
        async move {
            let config = EngineConfig::new(PathBuf::from("/n3"));
            let (first, _) = RaftStore::open_dir(env, config, KeyPrefix::group(1))
                .await
                .expect("the store opens");
            let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
            // Each has applied three entries.
            let kinds = [
                (false, None),
                (true, None),
                (true, Some(4)),
                (true, Some(3)),
            ];
            for (group, (quarantined, votes_again)) in (2..).zip(kinds) {
                let prefix = KeyPrefix::group(group);
                let repair = Repair {
                    term: 1,
                    vote: None,
                    tail: Vec::new(),
                    quarantined,
                    settled: votes_again.is_some(),
                    votes_again,
                    incarnation: 7,
                };
                let batch = repair_writes(&prefix, &repair, 3, 1, &voters, &BTreeSet::new());
                first.engine().write(batch, true).await.expect("a write");
                let (store, _) = first.open_sibling(prefix).await.expect("the store opens");
                assert_eq!(store.told_at(), votes_again, "the word is on the disk");
                let states = [
                    RangeState::Live,
                    RangeState::Merging {
                        right: 3,
                        right_generation: 1,
                        begun: 1,
                    },
                    RangeState::Subsumed {
                        into: 2,
                        into_start: key(0),
                        begun: 1,
                        index: 3,
                    },
                ];
                let of = Span {
                    start: 1,
                    end: 2,
                    generation: 1,
                    since: 0,
                    phase: Phase::Live,
                };
                let answer = states.map(|state| {
                    let of = RangeDescriptor {
                        state,
                        ..of.descriptor(1)
                    };
                    let shown = shown(&store, &of, variants);
                    assert!(
                        shown.iter().all(|shown| *shown == held(1, 2, 1)),
                        "its own keys"
                    );
                    shown.is_some()
                });
                said.lock().expect("one task").push(answer);
            }
        }
    });
    sim.run_for(Duration::from_secs(1));
    let said = said.lock().expect("one task").clone();
    let [free, marked, behind, applied] = said[..] else {
        panic!("each store opens");
    };
    assert_eq!(
        applied, free,
        "a word whose index is applied is as good as no mark"
    );
    [free, marked, behind]
}

/// Keys that a replica had, and its generation then.
fn held(start: u8, end: u8, generation: u8) -> Gone {
    Gone {
        start: key(start),
        end: key(end),
        generation: u64::from(generation),
    }
}

/// The place of an input in the table of what the code says.
fn input(held: (u8, u8, u8), key: u8, generation: u8) -> usize {
    let (start, end, at) = held;
    let (keys, generations) = (usize::from(KEYS), usize::from(GENERATIONS));
    let spans = (usize::from(start) * keys + usize::from(end)) * generations + usize::from(at);
    (spans * keys + usize::from(key)) * generations + usize::from(generation)
}

impl Search {
    fn new(model: Model) -> Self {
        let variants = model.rule.variants();
        let size = input(
            (KEYS - 1, KEYS - 1, GENERATIONS - 1),
            KEYS - 1,
            GENERATIONS - 1,
        ) + 1;
        let mut proves = vec![false; size];
        for start in 0..KEYS {
            for end in start + 1..KEYS {
                for at in 0..GENERATIONS {
                    let gone = Gone {
                        start: key(start),
                        end: key(end),
                        generation: u64::from(at),
                    };
                    for of in 0..KEYS {
                        for generation in 0..GENERATIONS {
                            let known = Known {
                                key: key(of),
                                generation: u64::from(generation),
                            };
                            proves[input((start, end, at), of, generation)] =
                                gone.proves(&known, variants);
                        }
                    }
                }
            }
        }
        let span = |start, end| Span {
            start,
            end,
            generation: 1,
            since: 0,
            phase: Phase::Live,
        };
        let first = Logs {
            entries: vec![Vec::new(); 2],
            spans: vec![
                vec![span(0, model.border)],
                vec![span(model.border, model.keys)],
            ],
            attempts: Vec::new(),
        };
        let mut search = Self {
            model,
            proves,
            shown: answers(variants),
            pages: Vec::new(),
            numbers: BTreeMap::new(),
        };
        search.number(first);
        search
    }

    fn start(&self) -> State {
        let mut at = [[NOTHING; RANGES]; 3];
        for node in &mut at {
            node[..2].fill(1);
        }
        State {
            logs: 0,
            store: 1,
            at,
            word: [SPEAKS; RANGES],
            sent: [0; RANGES],
            top: [0; RANGES],
            parts: [[0; PARTS]; 3],
            old: 0,
            had: 0,
            has: 0,
            ready: 0,
        }
    }

    fn number(&mut self, logs: Logs) -> u32 {
        if let Some(number) = self.numbers.get(&logs) {
            return *number;
        }
        let number = self.pages.len() as u32;
        let records = (0..logs.spans.len()).map(|range| self.records(&logs, range));
        let records = records.collect();
        self.numbers.insert(logs.clone(), number);
        self.pages.push(Page {
            logs,
            grown: Vec::new(),
            records,
        });
        number
    }

    /// Every record of `range` that a replica of the meta range can have and that the node goes by, once the states in
    /// these logs were told, all or some of them: [`crate::meta::merge`] and [`Known::of_record`] say what each comes to.
    fn records(&self, logs: &Logs, range: usize) -> Vec<Record> {
        let mut records: Vec<Record> = Vec::new();
        let mut ask = |of: usize, cut: Option<(usize, usize)>| {
            let mut told = logs.spans[range][of];
            if !self.model.rule.since {
                told.since = 0;
            }
            let mut meta = BTreeMap::new();
            crate::meta::merge(&mut meta, &told.descriptor(range), false);
            if let Some((other, place)) = cut {
                let other = logs.spans[other][place].descriptor(other + RANGES);
                crate::meta::merge(&mut meta, &other, false);
            }
            let mut left = meta
                .values()
                .filter(|record| record.range == RangeId(range as u64 + 2));
            let Some(known) = left.next_back().and_then(Known::of_record) else {
                return;
            };
            let record = Record {
                key: number(&known.key),
                generation: known.generation as u8,
                of: of as u8 + 1,
                cut: cut.map(|(other, place)| (other as u8, place as u8 + 1)),
            };
            let same = |one: &Record| (one.key, one.generation) == (record.key, record.generation);
            if !(self.model.lean && records.iter().any(same)) {
                records.push(record);
            }
        };
        for of in 0..logs.spans[range].len() {
            ask(of, None);
            let own = logs.spans[range][of];
            for (other, spans) in logs.spans.iter().enumerate() {
                for (place, by) in spans.iter().enumerate() {
                    let front = own.start < by.end && by.end < own.end;
                    if front && by.generation > own.generation {
                        ask(of, Some((other, place)));
                    }
                }
            }
        }
        records
    }

    /// The logs with one more entry of `range`.
    fn grow(&mut self, logs: u32, range: usize, entry: Entry) -> u32 {
        let page = &self.pages[logs as usize];
        let known = page
            .grown
            .iter()
            .find(|one| (usize::from(one.0), one.1) == (range, entry));
        if let Some((_, _, next)) = known {
            return *next;
        }
        let mut next = page.logs.clone();
        let last = *next.spans[range].last().expect("a span");
        let place = next.spans[range].len() as u8;
        let phase = |phase| Span { phase, ..last };
        let span = match entry {
            Entry::Split(key, _) => {
                let generation = last.generation + 1;
                next.entries.push(Vec::new());
                next.spans.push(vec![Span {
                    start: key,
                    end: last.end,
                    generation,
                    since: 0,
                    phase: Phase::Live,
                }]);
                Span {
                    end: key,
                    generation,
                    ..last
                }
            }
            Entry::Begin(attempt) => {
                let right = Self::neighbour(&next, last.end).expect("asked before");
                next.attempts.push(Attempt {
                    left: range as u8,
                    begun: place,
                    right: right as u8,
                    generation: next.spans[right].last().expect("a span").generation,
                });
                phase(Phase::Merging(attempt))
            }
            Entry::Freeze(attempt) => phase(Phase::Frozen(attempt)),
            Entry::Abort(_) | Entry::Thaw(_) => phase(Phase::Live),
            Entry::Merge(attempt) => {
                let right = usize::from(next.attempts[usize::from(attempt)].right);
                let frozen = next.spans[right].last().expect("a span");
                let after = merged(
                    &last.descriptor(range),
                    &frozen.descriptor(right),
                    Rules::ALL,
                );
                Span {
                    start: number(&after.start),
                    end: number(&after.end),
                    generation: after.generation as u8,
                    since: after.since as u8,
                    phase: Phase::Live,
                }
            }
            Entry::Change => Span {
                generation: last.generation + 1,
                ..last
            },
            Entry::Fence(_) => last,
        };
        next.entries[range].push(entry);
        next.spans[range].push(span);
        let next = self.number(next);
        self.pages[logs as usize]
            .grown
            .push((range as u8, entry, next));
        next
    }

    /// The range that begins at `key` and has not ended.
    fn neighbour(logs: &Logs, key: u8) -> Option<usize> {
        let begins = |range: &usize| logs.spans[*range].last().expect("a span").start == key;
        let ended = |range: usize| {
            logs.attempts.iter().enumerate().any(|(attempt, tried)| {
                let merge = Entry::Merge(attempt as u8);
                usize::from(tried.right) == range
                    && logs.entries[usize::from(tried.left)].contains(&merge)
            })
        };
        (0..logs.spans.len()).find(|range| begins(range) && !ended(*range))
    }

    /// What can come next in the log of `range`, as far as the logs say.
    fn entries(&self, logs: u32, range: usize, out: &mut Vec<Entry>) {
        let (model, logs) = (self.model, &self.pages[logs as usize].logs);
        let last = *logs.spans[range].last().expect("a span");
        let has = |entry| {
            logs.entries
                .iter()
                .flatten()
                .filter(move |one| **one == entry)
                .count()
        };
        match last.phase {
            Phase::Live => {
                if logs.spans.len() < 2 + usize::from(model.splits) {
                    let right = logs.spans.len() as u8;
                    out.extend((last.start + 1..last.end).map(|key| Entry::Split(key, right)));
                }
                let right = Self::neighbour(logs, last.end);
                let live = right.is_some_and(|right| {
                    logs.spans[right].last().expect("a span").phase == Phase::Live
                });
                if live && logs.attempts.len() < usize::from(model.merges) {
                    out.push(Entry::Begin(logs.attempts.len() as u8));
                }
                if has(Entry::Change) < usize::from(model.changes) {
                    out.push(Entry::Change);
                }
                for (attempt, tried) in logs.attempts.iter().enumerate() {
                    let freeze = Entry::Freeze(attempt as u8);
                    let named = usize::from(tried.right) == range
                        && tried.generation == last.generation
                        && has(freeze) == 0;
                    // A freeze that comes after its attempt was given up is taken back too.
                    if named {
                        out.push(freeze);
                    }
                }
            }
            Phase::Merging(attempt) => {
                let right = usize::from(logs.attempts[usize::from(attempt)].right);
                let frozen = logs.spans[right].last().expect("a span").phase;
                if frozen == Phase::Frozen(attempt) {
                    out.push(Entry::Merge(attempt));
                }
                if model.back {
                    out.push(Entry::Abort(attempt));
                }
            }
            Phase::Frozen(attempt) => {
                if has(Entry::Abort(attempt)) > 0 {
                    out.push(Entry::Thaw(attempt));
                }
            }
        }
    }

    fn span(&self, state: &State, node: usize, range: usize) -> Span {
        self.pages[state.logs as usize].logs.spans[range][state.place(node, range)]
    }

    fn ranges(&self, state: &State) -> usize {
        self.pages[state.logs as usize].logs.spans.len()
    }

    fn end(&self, state: &State, range: usize) -> usize {
        self.pages[state.logs as usize].logs.entries[range].len()
    }

    /// Whether node 3 may go by what it has of `range`.
    fn shows(&self, state: &State, range: usize) -> bool {
        let phase = match self.span(state, THIRD, range).phase {
            Phase::Live => 0,
            Phase::Merging(_) => 1,
            Phase::Frozen(_) => 2,
        };
        self.shown[usize::from(state.word[range].min(WORD))][phase]
    }

    /// Whether what node 3 has in `held` shows that a range with this key at this generation is younger.
    fn proven(&self, held: (u8, u8, u8), key: u8, generation: u8) -> bool {
        self.proves[input(held, key, generation)]
    }

    fn by_a_part(&self, state: &State, key: u8, generation: u8) -> bool {
        let parts = state.parts[THIRD].iter().filter(|part| **part != 0);
        let mut parts = parts.map(|part| parts_of(*part));
        parts.any(|(_, start, end, at)| self.proven((start, end, at), key, generation))
    }

    /// The ranges that node 3 holds nothing of and takes for younger than its store: for a vote by a record of the meta
    /// range, and for an install by what it brings. `records` says which records count.
    fn young(&self, state: &State) -> u8 {
        if !state.rebuilt() {
            return 0;
        }
        let page = &self.pages[state.logs as usize];
        let mut held = [(0, 0, 0); RANGES];
        let mut many = 0;
        for range in 0..page.logs.spans.len() {
            if state.holds(THIRD, range) && self.shows(state, range) {
                let span = self.span(state, THIRD, range);
                held[many] = (span.start, span.end, span.generation);
                many += 1;
            }
        }
        let mut young = 0;
        for range in 0..page.logs.spans.len() {
            if state.at[THIRD][range] != NOTHING {
                continue;
            }
            let told = |record: &&Record| {
                let cut = record
                    .cut
                    .is_none_or(|(by, place)| state.top[usize::from(by)] >= place);
                self.model.lean || (state.top[range] >= record.of && cut)
            };
            let vote = page.records[range].iter().filter(told).any(|record| {
                let (key, generation) = (record.key, record.generation);
                let here = held[..many].iter();
                let mut here = here.map(|held| self.proven(*held, key, generation));
                here.any(|shown| shown) || self.by_a_part(state, key, generation)
            });
            let spans = &page.logs.spans[range][..usize::from(state.sent[range])];
            let installs = spans
                .iter()
                .any(|span| self.by_a_part(state, span.start, span.generation));
            young |= u8::from(vote || installs) << range;
        }
        young
    }

    /// What follows by itself behind an event.
    fn settle(&self, state: &mut State, named: bool) {
        let model = self.model;
        let many = self.ranges(state);
        for range in 0..many {
            let sent = (state.at[0][range] % LEFT).max(state.at[1][range] % LEFT);
            state.sent[range] = state.sent[range].max(sent);
            let own = state.at[THIRD][range] % LEFT;
            state.top[range] = state.top[range].max(state.sent[range]).max(own);
            if own == NOTHING {
                state.word[range] = SPEAKS;
            } else {
                state.has |= 1 << range;
                let word = state.word[range];
                if word >= WORD && own > word - WORD {
                    state.word[range] = SPEAKS;
                }
            }
        }
        if !model.lean {
            return;
        }
        state.top = [0; RANGES];
        let logs = &self.pages[state.logs as usize].logs;
        for (attempt, tried) in logs.attempts.iter().enumerate() {
            let (left, right) = (usize::from(tried.left), usize::from(tried.right));
            let frozen = Phase::Frozen(attempt as u8);
            let is_frozen = |node: usize| {
                state.holds(node, right) && self.span(state, node, right).phase == frozen
            };
            if (0..3).all(is_frozen) {
                state.ready |= 1 << attempt;
            }
            let merging = Phase::Merging(attempt as u8);
            if logs.spans[left].last().expect("a span").phase != merging {
                state.ready &= !(1 << attempt);
            }
        }
        // A vote is given as soon as it can be. Nobody asks for it once no store can be lost any more.
        let asks = |range: &usize| state.holds(0, *range) || state.holds(1, *range);
        let asked = (0..many)
            .filter(asks)
            .fold(0, |set, range| set | 1 << range);
        if state.store > model.losses {
            state.has = 0;
        } else {
            state.has |= self.young(state) & asked;
        }
        if !named && (state.at[1], state.parts[1]) < (state.at[0], state.parts[0]) {
            state.at.swap(0, 1);
            state.parts.swap(0, 1);
        }
    }

    /// Whether the log of `range` can get an entry: two of its replicas have it, and a store with a mark and no word does
    /// not count.
    fn commits(state: &State, range: usize) -> bool {
        let own = state.holds(THIRD, range) && state.word[range] != MARKED;
        let others = (0..THIRD).filter(|node| state.holds(*node, range));
        others.count() + usize::from(own) >= 2
    }

    /// `node` applies the next entry of `range`, or stands still before it.
    fn applied(&self, state: &State, node: usize, range: usize) -> Option<State> {
        let logs = &self.pages[state.logs as usize].logs;
        let (mut next, place) = (*state, state.place(node, range));
        next.at[node][range] += 1;
        match logs.entries[range][place] {
            Entry::Split(_, right) => {
                let (right, own) = (usize::from(right), logs.spans[range][place].generation);
                let span = logs.spans[right][0];
                let is_held = (0..logs.spans.len()).any(|other| {
                    let held = || self.span(state, node, other);
                    state.holds(node, other) && held().generation > own && held().meets(&span)
                });
                if !is_held && state.at[node][right] == NOTHING {
                    next.at[node][right] = 1;
                    if node == THIRD && state.rebuilt() {
                        let marked = state.word[range] != SPEAKS;
                        next.word[right] = if marked { MARKED } else { SPEAKS };
                    }
                }
            }
            Entry::Merge(attempt) => {
                let right = usize::from(logs.attempts[usize::from(attempt)].right);
                let frozen = Phase::Frozen(attempt);
                let ready =
                    state.holds(node, right) && self.span(state, node, right).phase == frozen;
                if !ready {
                    return None;
                }
                next.at[node][right] = LEFT;
            }
            _ => {}
        }
        Some(next)
    }

    /// Whether an install of `span`, a state of `range`, ends the replica of `other` on `node` ([`crate::merge::replaced`]).
    fn ends(&self, state: &State, node: usize, by: (usize, Span), other: usize) -> bool {
        let logs = &self.pages[state.logs as usize].logs;
        let (range, span) = by;
        let own = self.span(state, node, other);
        let holds = span.start <= own.start && own.start < span.end;
        if !(holds && span.generation > own.generation) {
            return false;
        }
        let Phase::Frozen(attempt) = own.phase else {
            return true;
        };
        let tried = logs.attempts[usize::from(attempt)];
        let left = usize::from(tried.left);
        if left == range || !state.holds(node, left) {
            return true;
        }
        let needs = self.span(state, node, left);
        let waits = state.place(node, left) < usize::from(tried.begun)
            || needs.phase == Phase::Merging(attempt);
        !waits || (needs.meets(&span) && self.ends(state, node, by, left))
    }

    /// An install brings `node` a state of `range` from the node `from`.
    fn installed(
        &self,
        state: &State,
        node: usize,
        range: usize,
        place: u8,
        from: usize,
    ) -> Option<State> {
        let logs = &self.pages[state.logs as usize].logs;
        let span = logs.spans[range][usize::from(place)];
        let mut next = *state;
        for other in (0..logs.spans.len()).filter(|other| *other != range) {
            if state.holds(node, other) && self.span(state, node, other).meets(&span) {
                if !self.ends(state, node, (range, span), other) {
                    return None;
                }
                next.at[node][other] = LEFT;
            }
        }
        next.at[node][range] = place + 1;
        if node == THIRD && state.rebuilt() {
            if state.holds(node, range) {
                next.parts[THIRD] = self.written(state, range, span);
            } else {
                let young = self.by_a_part(state, span.start, span.generation);
                next.word[range] = if young { SPEAKS } else { MARKED };
            }
        }
        if !self.model.rule.own {
            // What a program of before D-326 does: the sender's record stays in the table, and goes by the next start.
            let own = |part: &Part| *part != 0 && parts_of(*part).0 == range;
            for part in state.parts[from].iter().filter(|part| own(part)) {
                add(&mut next.parts[node], *part);
            }
        }
        Some(next)
    }

    /// What node 3 has written down once an install has brought its replica of `range` to `span`: [`MadeAfter::after`].
    fn written(&self, state: &State, range: usize, span: Span) -> [Part; PARTS] {
        let logs = &self.pages[state.logs as usize].logs;
        let shows = |range: usize| state.holds(THIRD, range) && self.shows(state, range);
        let keys = |range: usize| {
            let span = self.span(state, THIRD, range);
            held(span.start, span.end, span.generation)
        };
        let old = shows(range).then(|| keys(range));
        let is_own = |part: &&Part| **part != 0 && parts_of(**part).0 == range;
        let had = state.parts[THIRD].iter().filter(is_own).map(|part| {
            let (_, start, end, generation) = parts_of(*part);
            held(start, end, generation)
        });
        let made_after = MadeAfter::default();
        made_after.set(RangeId(range as u64 + 2), had.collect());
        let needed = |gone: &Gone| {
            let mut others = (0..logs.spans.len()).filter(|other| shows(*other));
            !others.any(|other| keys(other).stands_for(gone))
        };
        let new = span.descriptor(range);
        let after = made_after.after(RangeId(range as u64 + 2), old, &new, needed);
        let mut parts = [0; PARTS];
        for part in state.parts[THIRD]
            .iter()
            .filter(|part| **part != 0 && !is_own(part))
        {
            add(&mut parts, *part);
        }
        for gone in after {
            let (start, end) = (number(&gone.start), number(&gone.end));
            add(&mut parts, part(range, start, end, gone.generation as u8));
        }
        parts
    }

    fn lost(&self, state: &State) -> State {
        let there =
            (0..self.ranges(state)).filter(|range| self.model.lean || state.top[*range] > 0);
        let mut next = *state;
        next.old = there.fold(0, |set, range| set | 1 << range);
        next.had |= state.has;
        next.has = 0;
        next.at[THIRD] = [NOTHING; RANGES];
        next.word = [SPEAKS; RANGES];
        next.parts[THIRD] = [0; PARTS];
        next.store += 1;
        next
    }

    /// Every event that can come next, and the state behind it.
    fn nexts(&mut self, state: &State, out: &mut Vec<(Act, State)>) {
        let (model, many) = (self.model, self.ranges(state));
        let mut entries = Vec::new();
        for range in 0..many {
            let end = self.end(state, range);
            if Self::commits(state, range) {
                self.entries(state.logs, range, &mut entries);
            }
            for entry in entries.drain(..) {
                let merge = match entry {
                    Entry::Merge(attempt) => Some(attempt),
                    _ => None,
                };
                if model.lean {
                    if merge.is_some_and(|attempt| state.ready & 1 << attempt == 0) {
                        continue;
                    }
                    // Before the first loss node 3 is the first one to apply each entry.
                    for node in if state.rebuilt() { 0..3 } else { THIRD..3 } {
                        if state.holds(node, range) && state.place(node, range) == end {
                            let grown = State {
                                logs: self.grow(state.logs, range, entry),
                                ..*state
                            };
                            let next = self.applied(&grown, node, range);
                            out.extend(next.map(|next| (Act::Grow(node, range, entry), next)));
                        }
                    }
                } else if self.may_commit(state, entry) {
                    let logs = self.grow(state.logs, range, entry);
                    out.push((Act::Commit(range, entry), State { logs, ..*state }));
                }
            }
            for node in 0..3 {
                if state.holds(node, range) && state.place(node, range) < end {
                    let next = self.applied(state, node, range);
                    out.extend(next.map(|next| (Act::Apply(node, range), next)));
                }
            }
            self.words(state, range, out);
            self.installs(state, range, out);
            let asks = state.holds(0, range) || state.holds(1, range);
            if !model.lean && asks && state.at[THIRD][range] == NOTHING {
                let may = !state.rebuilt() || self.young(state) & 1 << range != 0;
                if may && state.has & 1 << range == 0 {
                    let has = state.has | 1 << range;
                    out.push((Act::Vote(range), State { has, ..*state }));
                }
            }
        }
        if state.store <= model.losses {
            out.push((Act::Lose, self.lost(state)));
        }
    }

    /// Whether the entry can be proposed by what was applied. Only the full search asks: in the lean one an entry of the
    /// logs was applied.
    fn may_commit(&self, state: &State, entry: Entry) -> bool {
        let logs = &self.pages[state.logs as usize].logs;
        let applied = |range: u8, entry: Entry| {
            let range = usize::from(range);
            let place = logs.entries[range].iter().position(|one| *one == entry);
            place.is_some_and(|place| usize::from(state.top[range]) > place + 1)
        };
        let tried = |attempt: u8| logs.attempts[usize::from(attempt)];
        match entry {
            Entry::Freeze(attempt) | Entry::Abort(attempt) => {
                applied(tried(attempt).left, Entry::Begin(attempt))
            }
            Entry::Thaw(attempt) => applied(tried(attempt).left, Entry::Abort(attempt)),
            Entry::Merge(attempt) => (0..3).all(|node| {
                let right = usize::from(tried(attempt).right);
                let frozen = Phase::Frozen(attempt);
                state.holds(node, right) && self.span(state, node, right).phase == frozen
            }),
            _ => true,
        }
    }

    /// The fence of node 3's store and its word.
    fn words(&mut self, state: &State, range: usize, out: &mut Vec<(Act, State)>) {
        let others = state.holds(0, range) && state.holds(1, range);
        if !state.holds(THIRD, range) || state.word[range] != MARKED {
            return;
        }
        let end = self.end(state, range) as u8;
        let mut next = *state;
        if self.model.lean {
            if others {
                next.word[range] = WORD + end;
                out.push((Act::Told(range), next));
            }
            return;
        }
        let fence = Entry::Fence(state.store);
        let entries = &self.pages[state.logs as usize].logs.entries[range];
        match entries.iter().position(|entry| *entry == fence) {
            Some(place) => {
                for index in place as u8 + 1..=end {
                    next.word[range] = WORD + index;
                    out.push((Act::Word(range, index), next));
                }
            }
            None if others => {
                next.logs = self.grow(state.logs, range, fence);
                out.push((Act::Commit(range, fence), next));
            }
            None => {}
        }
    }

    fn installs(&self, state: &State, range: usize, out: &mut Vec<(Act, State)>) {
        let (lean, own) = (self.model.lean, self.model.rule.own);
        for node in 0..3 {
            let here = state.at[node][range];
            // The lean search gives node 1 and 2 no install, but where it matters whose table it comes from.
            if here == LEFT || (lean && own && node != THIRD) {
                continue;
            }
            if node == THIRD && !state.rebuilt() && lean {
                continue;
            }
            if own {
                let most = match (node, lean) {
                    (THIRD, _) => state.sent[range],
                    _ => state.top[range],
                };
                for place in here..most {
                    let next = self.installed(state, node, range, place, node);
                    let act = Act::Install(node, range, place, node);
                    out.extend(next.map(|next| (act, next)));
                }
            } else {
                for from in (0..3).filter(|from| *from != node && state.holds(*from, range)) {
                    let place = state.at[from][range] - 1;
                    if place >= here {
                        let next = self.installed(state, node, range, place, from);
                        let act = Act::Install(node, range, place, from);
                        out.extend(next.map(|next| (act, next)));
                    }
                }
            }
        }
    }

    fn wrong(&self, state: &State, young: u8) -> Option<Wrong> {
        let asks = |range: usize| state.holds(0, range) || state.holds(1, range);
        let is_wrong = |range: &usize| {
            let bit = 1 << range;
            let before = if self.model.harm {
                state.had
            } else {
                state.old
            };
            young & before & bit != 0 && (!self.model.harm || asks(*range))
        };
        (0..self.ranges(state))
            .find(is_wrong)
            .map(|range| Wrong { range })
    }

    /// Counts the ranges that node 3 holds nothing of and that are young, by what the rule says of them.
    fn count(&self, state: &State, young: u8, count: &mut Count) {
        let page = &self.pages[state.logs as usize];
        for range in 0..page.logs.spans.len() {
            let bit = 1 << range;
            if !state.rebuilt() || state.old & bit != 0 || state.at[THIRD][range] != NOTHING {
                continue;
            }
            if young & bit != 0 {
                count.shown += 1;
                continue;
            }
            let (mut frozen, mut behind, mut marked) = (false, false, false);
            for other in (0..page.logs.spans.len()).filter(|other| state.holds(THIRD, *other)) {
                let own = self.span(state, THIRD, other);
                let held = (own.start, own.end, own.generation);
                let mut records = page.records[range].iter();
                if !records.any(|record| self.proven(held, record.key, record.generation)) {
                    continue;
                }
                match state.word[other] {
                    SPEAKS => frozen = true,
                    MARKED => marked = true,
                    _ => behind = true,
                }
            }
            let to = if page.records[range].is_empty() {
                &mut count.merged
            } else if frozen {
                &mut count.frozen
            } else if behind {
                &mut count.behind
            } else if marked {
                &mut count.marked
            } else {
                &mut count.never
            };
            *to += 1;
        }
    }

    /// Goes through every state that can be reached, the nearest first, up to the first one in which something is wrong.
    fn run(&mut self) -> Found {
        let mut start = self.start();
        self.settle(&mut start, false);
        let mut seen = Seen::new();
        seen.is_new(digest(&start.bytes()));
        let mut digests = vec![digest(&start.bytes())];
        let mut from = vec![0_u32];
        let (mut now, mut base, mut depth) = (vec![start], 0, 0);
        let (mut count, mut out) = (Count::default(), Vec::new());
        loop {
            let mut next = Vec::new();
            for (number, state) in now.iter().enumerate() {
                let young = self.young(state);
                if let Some(wrong) = self.wrong(state, young) {
                    return Found {
                        states: digests.len(),
                        depth,
                        wrong: Some(wrong),
                        course: self.course(&digests, &from, base + number),
                        count,
                    };
                }
                self.count(state, young, &mut count);
                self.nexts(state, &mut out);
                for (_, mut after) in out.drain(..) {
                    self.settle(&mut after, false);
                    let digest = digest(&after.bytes());
                    if seen.is_new(digest) {
                        digests.push(digest);
                        from.push((base + number) as u32);
                        next.push(after);
                    }
                }
            }
            base += now.len();
            now = next;
            assert!(digests.len() < MOST, "too many states");
            if now.is_empty() {
                break;
            }
            depth += 1;
        }
        Found {
            states: digests.len(),
            depth,
            wrong: None,
            course: Vec::new(),
            count,
        }
    }

    /// The events that lead to the state with this number. The search takes node 1 for node 2 where nothing else tells
    /// them apart, so they are played again by their names.
    fn course(&mut self, digests: &[u64], from: &[u32], last: usize) -> Vec<String> {
        let mut path = Vec::new();
        let mut number = last;
        while number != 0 {
            path.push(digests[number]);
            number = from[number] as usize;
        }
        let mut state = self.start();
        self.settle(&mut state, true);
        let mut course = Vec::new();
        for wanted in path.into_iter().rev() {
            let mut out = Vec::new();
            self.nexts(&state, &mut out);
            let found = out.into_iter().find_map(|(act, mut after)| {
                self.settle(&mut after, true);
                let mut same = after;
                self.settle(&mut same, false);
                (digest(&same.bytes()) == wanted).then_some((act, after))
            });
            let (act, after) = found.expect("the event is among the next ones");
            course.push(self.says(&state, act, &after));
            state = after;
        }
        course.push(self.verdict(&state));
        course
    }

    fn says(&self, before: &State, act: Act, after: &State) -> String {
        let logs = &self.pages[after.logs as usize].logs;
        let name = |range: usize| ["L", "X", "R", "S", "T", "U"][range];
        let entry = |entry: Entry| match entry {
            Entry::Split(key, right) => {
                format!(
                    "the split at {} that makes {}",
                    letter(key),
                    name(usize::from(right))
                )
            }
            Entry::Begin(attempt) => {
                let right = logs.attempts[usize::from(attempt)].right;
                format!("the begin of its merge with {}", name(usize::from(right)))
            }
            Entry::Freeze(_) => "its freeze".to_owned(),
            Entry::Merge(attempt) => {
                let right = logs.attempts[usize::from(attempt)].right;
                format!("the merge that takes in {}", name(usize::from(right)))
            }
            Entry::Abort(_) => "the end of its merge as an abort".to_owned(),
            Entry::Thaw(_) => "the end of its freeze".to_owned(),
            Entry::Change => "a change of its voters".to_owned(),
            Entry::Fence(store) => format!("the fence of node 3's store {store}"),
        };
        let now = |range: usize, place: u8| self.names(logs.spans[range][usize::from(place)]);
        match act {
            Act::Grow(node, range, what) => {
                let place = after.at[node][range] - 1;
                let (node, what) = (node + 1, entry(what));
                let is = now(range, place);
                format!(
                    "node {node} is the first to apply in {}: {what}. {0} is {is}",
                    name(range)
                )
            }
            Act::Commit(range, what) => format!("{} commits {}", name(range), entry(what)),
            Act::Apply(node, range) => {
                let what = entry(logs.entries[range][before.place(node, range)]);
                let is = now(range, after.at[node][range] - 1);
                format!(
                    "node {} applies in {}: {what}. {1} is {is}",
                    node + 1,
                    name(range)
                )
            }
            Act::Install(node, range, place, from) => {
                let by = if from == node {
                    String::new()
                } else {
                    format!(" from node {}", from + 1)
                };
                let mark = match after.word[range] {
                    _ if node != THIRD || before.holds(node, range) => "",
                    MARKED => ", with a mark",
                    _ => ", without a mark",
                };
                let is = now(range, place);
                format!(
                    "node {} gets {} by an install{by}, {is}{mark}",
                    node + 1,
                    name(range)
                )
            }
            Act::Told(range) => {
                let waits = if after.word[range] == SPEAKS {
                    ""
                } else {
                    ", and has yet to apply it"
                };
                format!(
                    "{} commits the fence of node 3's store, which gets its word{waits}",
                    name(range)
                )
            }
            Act::Word(range, place) => {
                format!("node 3 gets its word in {} with place {place}", name(range))
            }
            Act::Vote(range) => format!(
                "node 3 gives a vote in {}, which it holds nothing of",
                name(range)
            ),
            Act::Lose => format!(
                "node 3 loses its store {} and gets the next one",
                before.store
            ),
        }
    }

    fn names(&self, span: Span) -> String {
        let phase = match span.phase {
            Phase::Live => "",
            Phase::Merging(_) => ", merging",
            Phase::Frozen(_) => ", frozen",
        };
        let Span {
            start,
            end,
            generation,
            ..
        } = span;
        format!(
            "{} to {} at generation {generation}{phase}",
            letter(start),
            letter(end)
        )
    }

    /// What the rule says at the end of a course.
    fn verdict(&self, state: &State) -> String {
        let young = self.young(state);
        let Some(Wrong { range }) = self.wrong(state, young) else {
            return "nothing is wrong".to_owned();
        };
        let logs = &self.pages[state.logs as usize].logs;
        let name = |range: usize| ["L", "X", "R", "S", "T", "U"][range];
        let held = (0..logs.spans.len()).filter(|range| state.holds(THIRD, *range));
        let held = held.filter(|range| self.shows(state, *range));
        let held = held.map(|range| {
            format!(
                "{} here is {}",
                name(range),
                self.names(self.span(state, THIRD, range))
            )
        });
        let parts = state.parts[THIRD].iter().filter(|part| **part != 0);
        let parts = parts.map(|part| {
            let (range, start, end, generation) = parts_of(*part);
            format!(
                "{} had {} to {} at generation {generation}",
                name(range),
                letter(start),
                letter(end)
            )
        });
        let shown: Vec<_> = held.chain(parts).collect();
        let records = &self.pages[state.logs as usize].records[range];
        let records: Vec<_> = records
            .iter()
            .map(|record| format!("{} at generation {}", letter(record.key), record.generation))
            .collect();
        format!(
            "node 3 takes {} for younger than its store, and it was there before: {}; the records of it begin at {}",
            name(range),
            shown.join(", "),
            records.join(" or "),
        )
    }

    fn report(mut self) -> Found {
        let found = self.run();
        let (model, count) = (self.model, found.count);
        println!("{model:?}");
        let logs = self.pages.len();
        println!(
            "  {} states, {} events deep, {logs} logs",
            found.states, found.depth
        );
        println!("  {count:?}");
        for (number, line) in found.course.iter().enumerate() {
            println!("  {:2}. {line}", number + 1);
        }
        found
    }
}

fn letter(key: u8) -> char {
    char::from(b'a' + key)
}

/// Puts a part among the others, which are in order.
fn add(parts: &mut [Part; PARTS], part: Part) {
    if parts.contains(&part) {
        return;
    }
    let free = parts.iter().position(|part| *part == 0);
    parts[free.expect("room for the part")] = part;
    parts.sort_unstable_by_key(|part| std::cmp::Reverse(*part));
}

fn mix(h: u64, v: u64) -> u64 {
    let m = u128::from(h ^ v ^ 0x9e37_79b9_7f4a_7c15)
        * u128::from(0xd6e8_feb8_6659_fd93 ^ v.rotate_left(29));
    (m as u64) ^ ((m >> 64) as u64)
}

/// A number for a state. Two states with one number would be taken for one: with 44 million states
/// the odds of any such pair are about one in twenty thousand.
fn digest(bytes: &[u8]) -> u64 {
    let mut h = bytes.len() as u64;
    for part in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..part.len()].copy_from_slice(part);
        h = mix(h, u64::from_le_bytes(word));
    }
    mix(h, 7).max(1)
}

/// The numbers of the states that were found: a table that doubles when three quarters are taken.
struct Seen {
    slots: Vec<u64>,
    held: usize,
}

impl Seen {
    fn new() -> Seen {
        Seen {
            slots: vec![0; 1 << 12],
            held: 0,
        }
    }

    /// Puts a number in, and says whether it was not there.
    fn is_new(&mut self, number: u64) -> bool {
        if self.held * 4 >= self.slots.len() * 3 {
            let wider = vec![0; self.slots.len() * 2];
            let old = std::mem::replace(&mut self.slots, wider);
            for number in old.into_iter().filter(|&number| number != 0) {
                let slot = self.slot(number);
                self.slots[slot] = number;
            }
        }
        let slot = self.slot(number);
        let new = self.slots[slot] == 0;
        self.slots[slot] = number;
        self.held += usize::from(new);
        new
    }

    /// Where the number stands, or the free place for it.
    fn slot(&self, number: u64) -> usize {
        let mut slot = number as usize & (self.slots.len() - 1);
        while self.slots[slot] != 0 && self.slots[slot] != number {
            slot = (slot + 1) & (self.slots.len() - 1);
        }
        slot
    }
}

/// The search gives up beyond this.
const MOST: usize = 40_000_000;

/// Two keys, one split, one merge that can be taken back, and one loss.
const SMALL: Model = Model {
    rule: WHOLE,
    keys: 2,
    border: 1,
    splits: 1,
    merges: 1,
    back: true,
    changes: 0,
    losses: 1,
    harm: false,
    lean: true,
};

/// Three keys and two splits.
const SPLITS: Model = Model {
    keys: 3,
    splits: 2,
    merges: 0,
    ..SMALL
};

/// The same with two merges, which are not taken back.
const MERGES: Model = Model {
    merges: 2,
    back: false,
    ..SPLITS
};

/// Whether this tier has a thousand seeds or more. These build their tests optimized and have the time for the larger
/// worlds. Nothing here depends on a seed.
fn at_night() -> bool {
    let seeds = std::env::var("ANANKE_SEEDS");
    let seeds = seeds.map_or(20, |seeds| seeds.parse().expect("ANANKE_SEEDS is a number"));
    seeds >= 1_000
}

/// The whole rule in a world: no order is wrong. There are this many states: a search that leaves something out comes to
/// another number.
fn holds(model: Model, states: usize) {
    let found = Search::new(model).report();
    assert_eq!(found.wrong, None, "the whole rule is wrong in some order");
    assert_eq!(found.states, states, "the number of states");
}

/// The rule without one of its parts: the shortest order in which it lets a second vote go out has this many events.
fn breaks(rule: Rule, model: Model, events: usize) {
    let harm = true;
    let found = Search::new(Model {
        rule,
        harm,
        ..model
    })
    .report();
    assert!(found.wrong.is_some(), "no order shows what the part is for");
    assert_eq!(found.depth, events, "the shortest order");
}

#[test]
fn the_rule_holds_in_small_worlds() {
    holds(SMALL, 5_915);
    holds(Model { keys: 3, ..SMALL }, 96_423);
    holds(
        Model {
            merges: 1,
            losses: 2,
            ..SPLITS
        },
        266_554,
    );
}

#[test]
fn the_rule_holds_beside_two_merges() {
    holds(MERGES, 528_082);
    if at_night() {
        holds(
            Model {
                border: 2,
                ..MERGES
            },
            457_461,
        );
        holds(
            Model {
                losses: 2,
                ..MERGES
            },
            1_370_818,
        );
        holds(
            Model {
                back: true,
                ..MERGES
            },
            21_276_740,
        );
    }
}

#[test]
fn the_rule_holds_in_larger_worlds() {
    if at_night() {
        holds(
            Model {
                merges: 1,
                changes: 1,
                ..SPLITS
            },
            1_668_355,
        );
        holds(
            Model {
                keys: 4,
                splits: 3,
                merges: 1,
                ..SPLITS
            },
            2_355_701,
        );
        holds(Model { keys: 4, ..MERGES }, 8_581_927);
    }
}

#[test]
fn a_word_whose_index_is_not_applied_shows_a_range_from_before_the_loss() {
    breaks(
        Rule {
            applied: false,
            ..WHOLE
        },
        SPLITS,
        5,
    );
}

#[test]
fn without_the_generation_an_older_range_passes_for_a_young_one() {
    breaks(
        Rule {
            later: false,
            ..WHOLE
        },
        SPLITS,
        5,
    );
}

#[test]
fn a_replica_with_a_mark_shows_a_range_from_before_the_loss() {
    breaks(
        Rule {
            told: false,
            ..WHOLE
        },
        SPLITS,
        4,
    );
}

#[test]
fn a_record_of_a_range_that_gained_keys_begins_where_it_was_not_made() {
    breaks(
        Rule {
            since: false,
            ..WHOLE
        },
        MERGES,
        16,
    );
}

#[test]
fn a_part_that_another_store_wrote_down_tells_of_another_loss() {
    breaks(
        Rule {
            own: false,
            ..WHOLE
        },
        Model {
            losses: 2,
            ..SPLITS
        },
        8,
    );
}

/// Its keys went by an entry in the log of the left neighbour, which its own fence is not behind.
#[test]
fn a_replica_that_is_frozen_for_a_merge_shows_a_range_from_before_the_loss() {
    breaks(
        Rule {
            thawed: false,
            ..WHOLE
        },
        SMALL,
        12,
    );
}

/// The search with its shortcuts finds something wrong exactly where the one without them does, for the whole rule and for
/// each broken one. Whether they find the same is not asked.
#[test]
fn the_shortcuts_hide_no_fault() {
    let one = Model {
        back: false,
        ..SMALL
    };
    let mut sizes = vec![one];
    if at_night() {
        let two = Model { losses: 2, ..one };
        sizes.extend([
            SMALL,
            Model { keys: 3, ..one },
            two,
            Model {
                losses: 2,
                ..SPLITS
            },
        ]);
    }
    let broken = [
        WHOLE,
        Rule {
            applied: false,
            ..WHOLE
        },
        Rule {
            later: false,
            ..WHOLE
        },
        Rule {
            told: false,
            ..WHOLE
        },
        Rule {
            since: false,
            ..WHOLE
        },
        Rule {
            own: false,
            ..WHOLE
        },
        Rule {
            thawed: false,
            ..WHOLE
        },
    ];
    for size in sizes {
        for (rule, harm) in broken
            .into_iter()
            .flat_map(|rule| [(rule, false), (rule, true)])
        {
            let found = [true, false].map(|lean| {
                Search::new(Model {
                    rule,
                    harm,
                    lean,
                    ..size
                })
                .run()
            });
            let [lean, full] = found.map(|found| (found.wrong.is_some(), found.states));
            println!("{rule:?}, harm {harm}: {lean:?} with the shortcuts, {full:?} without");
            assert_eq!(
                lean.0, full.0,
                "a shortcut hides an order: {size:?} {rule:?} {harm}"
            );
        }
    }
}

//! A small model that runs the three rules of [`super`] against every order of events (D-249).
//!
//! **What stands for what.** One range on three nodes, one split of it, and one client with one
//! write, of a key that the split moves to the right half. Another client may write the same key
//! once. The range is a Raft log per node, with elections by the longest log, the copying of a
//! leader's log, and a commit by a majority in the leader's own term. The right half is led by the
//! node that applied the split first, and by it alone: what a second leader there would add is the
//! harm of one number, which the left half shows already.
//!
//! **The network** loses, doubles and delays: a message that was sent may arrive at any later
//! moment, any number of times, or never. So a state holds the messages ever sent, and a loss is
//! the state where nothing comes of one.
//!
//! **What decides.** The server asks [`may_stand`] and, when it gives the range up, [`is_gone`]. The
//! client asks [`counts`] and [`Sends::all_went_to`]. These are the functions that the code calls.
//! [`Rules`] takes each rule out and puts in what was there before.
//!
//! **What is asked.** In every state, that the write has not taken effect twice, and that a client
//! that was told "done" has its write in the range. A state with a harm is not followed further.
//!
//! **What bounds it.** The [`Budget`]: three sends, two elections, a log of four entries (six
//! where a write is refused for now and goes again), and at most one each of a compaction, a range
//! given up and a restart. The tests take these troubles in turn. Searches with a larger limit
//! have run two elections, a compaction and a range given up together (18,959,811 states), three
//! elections (9,011,835), four sends with two elections (2,489,860), and another client's write
//! with two (28,919,634), with the same verdict. Not in it: time, a second split, and a record
//! trimmed for its size. Its three voters never change. A range that was given up comes back only
//! where a search says so ([`Budget::returns`]), and no other snapshot replaces a log. Here an
//! entry that another one has replaced never commits, so the searches say nothing of [`Places`]. That
//! takes five voters: [`Five`] walks one order in which such an entry comes back, and the host's
//! tests have others.
//!
//! **A merge** (SHARD.md §6, D-259). In place of the split the range is frozen, so that its left
//! neighbour can take it in. The freeze ends if the merge is given up. If not, each server applies
//! the merge in its own time once all three are frozen, and has no replica of the range then. A
//! frozen range refuses every write, and [`Rules::frozen`] is what the client makes of that. Its
//! next number goes to one place that does every write at once: that stands for the range that
//! took this one in, or for this one once it is free. A range that gets back what a split took
//! from it is another setting ([`Budget::backs`]): the right half is frozen, and the range takes
//! it in by an entry of its own. A third begins behind such a merge, with a client that knows of
//! it before its leader does ([`Budget::ahead`]). Larger settings were searched once, with the
//! same verdict: one merge with a compaction and a range given up (93,106,273 states), with two
//! elections (47,142,879) and with four sends (7,242,324), and two tries to merge with an election
//! (12,891,614) or with a compaction and a range given up (19,178,204); and a node that gets the
//! range again from below, with a client that knows of the merge before its leader (8,071,072).
//!
//! **What waits for the night.** A debug build takes about 10 µs for a state. So a change runs the
//! searches that together have 4.0 million states, and a tier of a thousand seeds or more runs all
//! of them, 39.3 million ([`at_night`]). Every test asks its question at both. Each says what it
//! leaves to the night.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};

use ananke_env::RangeState;
use ananke_raft::apply::Outcome;
use bytes::Bytes;

use super::*;

const NODES: usize = 3;
/// The room of a log, of which a search uses [`Budget::log`] entries.
const LOG: usize = 6;
/// More states than this and a setting is too large, by day for a debug build.
const MOST: usize = 3_000_000;
const MOST_AT_NIGHT: usize = 5_000_000;

/// What a log entry is. It is stored as its term times [`KINDS`] and this, and zero is no entry.
const WRITE: u8 = 1;
const OTHER: u8 = 2;
const SPLIT: u8 = 3;
/// The range is frozen for a merge, and free again (SHARD.md §6).
const FREEZE: u8 = 4;
const THAW: u8 = 5;
/// An entry of a leader's own, with no effect: it commits what stands before it.
const OWN: u8 = 6;
/// The range takes in again what a [`SPLIT`] took from it.
const BACK: u8 = 7;
/// The write as [`entry`] makes it where the leader has applied the merge: with the generation that
/// the client named. Every other leader appends [`WRITE`], which counts as named at 0.
const NAMED: u8 = 8;
const KINDS: u8 = 9;

const fn kind(entry: u8) -> u8 {
    entry % KINDS
}

const fn term_of(entry: u8) -> u8 {
    entry / KINDS
}

/// The last entry of a merge in `log`: the range is frozen behind a [`FREEZE`].
fn last_of_merge(log: &[u8]) -> Option<u8> {
    let of_merge = |what: &u8| matches!(*what, FREEZE | THAW);
    log.iter().rev().map(|entry| kind(*entry)).find(of_merge)
}

/// Whether the key is away by `log`: the last entry that moved it.
fn last_split(log: &[u8]) -> Option<u8> {
    let moved = |entry: &&u8| matches!(kind(**entry), SPLIT | BACK);
    log.iter().rev().find(moved).map(|entry| kind(*entry))
}

/// The rules that a run has. Without one, the code before D-249 decides in its place.
#[derive(Clone, Copy, Debug)]
struct Rules {
    /// The server's: the record before the span.
    record: bool,
    /// The server's: the record outlives the replica, when the node gives the range up.
    kept: bool,
    /// The client's: a refusal from the last target alone.
    attributed: bool,
    /// The client's: no new number while a send to another server is open.
    closed: bool,
    /// In place of `closed`, a write that was refused with a send open goes to the right half under
    /// its old number: the other way that was looked at, and not taken.
    old_number: bool,
    /// The client's: what the refusal of a frozen range is to it.
    frozen: Frozen,
    /// The server's: [`is_from_before`] when it receives a write, and when the entry applies.
    fence: (bool, bool),
    /// The server's: an entry that applied with no effect leaves its record, unless the refusal is
    /// final.
    ends: bool,
    /// The node's (D-211): it gets a range that it gave up only from a state at or after its removal,
    /// which holds all that it had applied before.
    mark: bool,
}

/// What a client makes of a refusal by a range that is frozen for a merge (D-259).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Frozen {
    /// What [`is_final`] says: it is not final, and the write goes again, to the same range and
    /// under the same number. A new number waits for the refusal of a server that has applied the
    /// merge.
    AsksAgain,
    /// As final as the refusal of a range that has lost the key by a split.
    Final,
    /// Final as soon as meta names another range for the key.
    FinalOnceMerged,
}

const ALL: Rules = Rules {
    record: true,
    kept: true,
    attributed: true,
    closed: true,
    old_number: false,
    frozen: Frozen::AsksAgain,
    fence: (true, true),
    ends: true,
    mark: true,
};

/// How many of each trouble a run may meet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Budget {
    sends: u8,
    elections: u8,
    compactions: u8,
    given_up: u8,
    restarts: u8,
    others: u8,
    /// The range does not split. It is frozen for a merge, at most `freezes` times, and is freed
    /// again or taken in. A new leader begins with an entry of its own.
    merge: bool,
    freezes: u8,
    /// How often the right half may be frozen so that the range takes it in again.
    backs: u8,
    /// Before the run begins the range has split and taken its half back. Every log has that, one
    /// server has applied it, and the client knows of it: its write names the merge's generation.
    ahead: bool,
    /// How often a node that gave the range up gets it again.
    returns: u8,
    /// How many entries a log holds.
    log: u8,
}

impl Budget {
    /// The generation that the write names under its first number.
    fn names(self) -> u64 {
        if self.ahead { 3 } else { 1 }
    }
}

const QUIET: Budget = Budget {
    sends: 3,
    elections: 2,
    compactions: 1,
    given_up: 1,
    restarts: 0,
    others: 0,
    merge: false,
    freezes: 0,
    backs: 0,
    ahead: false,
    returns: 0,
    log: 4,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Node {
    term: u8,
    leads: bool,
    log: [u8; LOG],
    /// Applied up to here, and dropped from the log up to `snap`.
    applied: u8,
    snap: u8,
    /// Its record of the write: the entry's index and term.
    record: Option<(u8, u8)>,
    /// The entry whose apply it answers.
    owes: Option<(u8, u8)>,
    /// It gave the range up.
    gone: bool,
    /// It has applied the merge: the range is part of another one there.
    merged: bool,
}

impl Node {
    fn len(&self) -> usize {
        self.log.iter().take_while(|entry| **entry != 0).count()
    }

    fn last(&self) -> (u8, usize) {
        let len = self.len();
        (
            if len == 0 {
                0
            } else {
                term_of(self.log[len - 1])
            },
            len,
        )
    }

    /// What `Raft::term_at` answers.
    fn term_at(&self, index: u8) -> Option<Term> {
        (index >= self.snap && usize::from(index) <= self.len() && index > 0)
            .then(|| Term::from(term_of(self.log[usize::from(index) - 1])))
    }

    /// Whether the key is in the right half, by what it has applied.
    fn has_split(&self) -> bool {
        last_split(&self.log[..usize::from(self.applied)]) == Some(SPLIT)
    }

    /// Whether the fence refuses the write in the form `what`, by the merges that it has applied.
    /// [`NAMED`] names the generation of the first one.
    fn fences(&self, what: u8) -> bool {
        let applied = &self.log[..usize::from(self.applied)];
        let merges = applied.iter().filter(|entry| kind(**entry) == BACK);
        merges.count() > usize::from(what == NAMED)
    }

    fn has_applied(&self, what: u8) -> bool {
        self.log[..usize::from(self.applied)]
            .iter()
            .any(|entry| kind(*entry) == what)
    }

    /// Whether the range is frozen, by what it has applied.
    fn frozen(&self) -> bool {
        last_of_merge(&self.log[..usize::from(self.applied)]) == Some(FREEZE)
    }

    /// Whether it is frozen and its log has nothing that will free it.
    fn stays_frozen(&self) -> bool {
        self.frozen() && last_of_merge(&self.log[usize::from(self.applied)..]).is_none()
    }

    /// Whether it still has a replica of the range.
    fn has_range(&self) -> bool {
        !self.gone && !self.merged
    }

    fn stands(&self) -> bool {
        self.record.is_some_and(|(index, term)| {
            may_stand(
                (Index::from(index), Term::from(term)),
                self.term_at(index),
                Index::from(self.snap) + 1,
            )
        })
    }

    /// Whether its write is gone for good, for all that it knows. What it has applied is committed.
    fn is_gone(&self) -> bool {
        self.record.is_some_and(|(index, term)| {
            is_gone(
                (Index::from(index), Term::from(term)),
                self.term_at(index),
                Index::from(self.snap) + 1,
                Index::from(self.applied),
            )
        })
    }
}

/// What a server says. A replica's refusal for its span, which is also that of a node on which the
/// range is part of another one, a refusal of a node without the range, and one of a frozen range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Says {
    NotLeader,
    Span,
    Unheld,
    Done,
    Frozen,
    /// The range holds the key again, and the write is from before that.
    Fenced,
    /// A replica's refusal for its span, from before the merge that the client knows of.
    Behind,
}

const SAYS: [Says; 7] = [
    Says::NotLeader,
    Says::Span,
    Says::Unheld,
    Says::Done,
    Says::Frozen,
    Says::Fenced,
    Says::Behind,
];

/// How many things a server can say: that many bits of [`State::said`] belong to one slot.
const WAYS: u8 = SAYS.len() as u8;

/// The key of W, and the range that the client asks for, by a descriptor of generation 1.
const KEY: &[u8] = b"m";
const ASKED: RangeId = RangeId(2);

impl Says {
    /// The descriptors in the refusal of a server: its own of the range that was asked, and that of
    /// the range which has the key now, where it has them.
    fn refusal(self, left: Budget) -> Vec<RangeDescriptor> {
        let held = |range, start, end, generation| RangeDescriptor {
            range,
            start: Bytes::from_static(start),
            end: Bytes::from_static(end),
            generation,
            voters: Vec::new(),
            state: RangeState::Live,
            since: 0,
        };
        match self {
            Says::Span if left.merge => vec![held(RangeId(1), b"a", b"z", 2)],
            Says::Span if left.ahead => {
                vec![held(ASKED, b"g", KEY, 4), held(RangeId(4), KEY, b"z", 4)]
            }
            Says::Span | Says::Behind => {
                vec![held(ASKED, b"g", KEY, 2), held(RangeId(3), KEY, b"z", 2)]
            }
            Says::Frozen => vec![RangeDescriptor {
                state: RangeState::Subsumed {
                    into: 1,
                    into_start: Bytes::from_static(b"a"),
                    begun: 1,
                    index: 1,
                },
                ..held(ASKED, b"g", b"z", 1)
            }],
            Says::Fenced => vec![RangeDescriptor {
                since: 3,
                ..held(ASKED, b"g", b"z", 3)
            }],
            Says::NotLeader | Says::Unheld | Says::Done => Vec::new(),
        }
    }

    fn reply(self) -> Reply {
        match self {
            Says::NotLeader => Reply::NotLeader { leader: None },
            Says::Span | Says::Unheld | Says::Frozen | Says::Fenced | Says::Behind => {
                Reply::RangeMismatch {
                    descriptors: Vec::new(),
                }
            }
            Says::Done => Reply::Outcome(Outcome::Done),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Client {
    /// It waits for an answer, and goes on by it.
    Waits,
    /// It sends nothing more, and takes an outcome if one comes. At its deadline the write ends as
    /// unknown.
    Unknown,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct State {
    nodes: [Node; NODES],
    /// The committed log.
    done: [u8; LOG],
    /// The right half's leader and the writes that took effect there, by number. In a run with a
    /// merge it stands for the range that the client writes in next: the one that takes this one
    /// in, or this one once it is free again.
    right: Option<u8>,
    /// The right half is frozen, for the range to take it in.
    right_frozen: bool,
    applied_right: [u8; LOG],
    /// For each server, bit `number`: a request was sent to it. Number 0 names the left half, by
    /// which the client knows the range, and the others the right one.
    sent: [u8; NODES],
    /// For each server, bit `number * WAYS + what`: it has sent this answer.
    said: [u32; NODES],
    client: Client,
    number: u8,
    range_right: bool,
    target: u8,
    /// The sends of the current number, and how many of them a node without the range refused.
    under: (u8, u8),
    left: Budget,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Request {
        number: u8,
        to: u8,
    },
    Answer {
        number: u8,
        from: u8,
        says: Says,
        next: u8,
    },
    Split(u8),
    Freeze(u8),
    Thaw(u8),
    Merge(u8),
    FreezeRight,
    ThawRight,
    TakeBack(u8),
    Other(u8),
    Copy {
        from: u8,
        to: u8,
    },
    Apply(u8),
    Elect {
        who: u8,
        with: u8,
    },
    Compact(u8),
    GiveUp(u8),
    Return {
        from: u8,
        to: u8,
    },
    Restart(u8),
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |node: u8| ["A", "B", "C"][usize::from(node)];
        match *self {
            Step::Request { number, to } => write!(f, "W({number}) reaches {}", name(to)),
            Step::Answer {
                number,
                from,
                says,
                next,
            } => write!(
                f,
                "{}'s {says:?} to W({number}) reaches the client (its next send, if any, goes to {})",
                name(from),
                name(next)
            ),
            Step::Split(at) => write!(f, "{} proposes the split", name(at)),
            Step::Freeze(at) => write!(f, "{} proposes the freeze", name(at)),
            Step::Thaw(at) => write!(
                f,
                "the merge is given up, {} proposes to free the range",
                name(at)
            ),
            Step::Merge(at) => write!(f, "{} applies the merge", name(at)),
            Step::FreezeRight => write!(f, "the right half is frozen"),
            Step::ThawRight => write!(f, "the merge is given up, and the right half is free"),
            Step::TakeBack(at) => write!(f, "{} proposes to take the right half in", name(at)),
            Step::Other(at) => write!(f, "the other client's write is proposed by {}", name(at)),
            Step::Copy { from, to } => write!(f, "{}'s log reaches {}", name(from), name(to)),
            Step::Apply(at) => write!(f, "{} applies its next entry", name(at)),
            Step::Elect { who, with } => {
                write!(f, "{} is elected with {}'s vote", name(who), name(with))
            }
            Step::Compact(at) => write!(f, "{} drops its applied log", name(at)),
            Step::GiveUp(at) => write!(f, "{} gives the range up", name(at)),
            Step::Return { from, to } => {
                write!(f, "{} gets the range again from {}", name(to), name(from))
            }
            Step::Restart(at) => write!(f, "{} restarts", name(at)),
        }
    }
}

/// The harms, by what lets each happen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Harm {
    /// The write took effect under two numbers: what #327 is about.
    TwoNumbers,
    /// It took effect twice under one number in one range: a second server had no record of it (#21).
    OneNumber,
    /// The same, and one leader proposed both in one term. Its record is there to prevent that.
    OneLeader,
    /// It took effect in both halves under one number: the right half has no record of the left.
    BothHalves,
    /// The client was told that it is done, and it is nowhere.
    NotThere,
}

impl State {
    /// `A` leads in term 1, and the client sends its write to `first`.
    fn start(first: u8, left: Budget) -> Self {
        let mut nodes = [Node {
            term: 1,
            ..Node::default()
        }; NODES];
        nodes[0].leads = true;
        let mut state = State {
            nodes,
            done: [0; LOG],
            right: None,
            right_frozen: false,
            applied_right: [0; LOG],
            sent: [0; NODES],
            said: [0; NODES],
            client: Client::Waits,
            number: 0,
            range_right: false,
            target: first,
            under: (0, 0),
            left,
        };
        if left.ahead {
            for node in &mut state.nodes {
                node.log[..2].copy_from_slice(&[KINDS + SPLIT, KINDS + BACK]);
            }
            state.nodes[0].applied = 2;
            state.done = state.nodes[0].log;
        }
        state.send(first);
        state
    }

    /// The client's next send, or its end when it has none left.
    fn send(&mut self, to: u8) {
        if self.left.sends == 0 {
            self.client = Client::Unknown;
            return;
        }
        self.left.sends -= 1;
        self.target = to;
        self.under.0 += 1;
        self.sent[usize::from(to)] |= 1 << self.slot();
    }

    /// Where a request of the current number and range stands in `sent`: the old number at the right
    /// half has a slot of its own, the last.
    fn slot(&self) -> u8 {
        if self.number == 0 && self.range_right {
            3
        } else {
            self.number
        }
    }

    /// Whether the merge is done: a server has applied it.
    fn is_merged(&self) -> bool {
        self.nodes.iter().any(|node| node.merged)
    }

    fn says(&mut self, slot: u8, from: u8, says: Says) {
        self.said[usize::from(from)] |= 1 << (slot * WAYS + says as u8);
    }

    /// The effects of the client's write and of the other's on the key, in order: the committed
    /// entries before the split that did not find the range frozen, then the right half's, and those
    /// after the merge that took it in. Each with the term of its entry, which is 0 in the right half.
    fn effects(&self, rules: Rules) -> Vec<(u8, u8)> {
        let (mut frozen, mut away, mut later) = (false, false, Vec::new());
        let mut effects = Vec::new();
        let mut merges = 0;
        for entry in self.done.into_iter().take_while(|entry| *entry != 0) {
            match kind(entry) {
                SPLIT => away = true,
                BACK => (away, merges) = (false, merges + 1),
                _ if away => {}
                NAMED if merges > 1 && rules.fence.1 => {}
                NAMED => effects.push((10, term_of(entry))),
                // The write under its first number is from before the merge.
                WRITE
                    if self.done.iter().any(|entry| kind(*entry) == BACK) && !self.stood(entry) =>
                {
                    if !rules.fence.1 {
                        later.push((10, term_of(entry)));
                    }
                }
                FREEZE => frozen = true,
                THAW => frozen = false,
                WRITE if !frozen => effects.push((10, term_of(entry))),
                OTHER if !frozen => effects.push((OTHER, term_of(entry))),
                _ => {}
            }
        }
        let right = self.applied_right.into_iter().filter(|entry| *entry != 0);
        effects.extend(right.map(|entry| (entry, 0)));
        effects.extend(later);
        effects
    }

    /// Whether `entry` stands before the split in the committed log.
    fn stood(&self, entry: u8) -> bool {
        let before = self.done.iter().take_while(|own| kind(**own) != SPLIT);
        before.into_iter().any(|own| *own == entry)
    }

    fn harm(&self, rules: Rules) -> Option<Harm> {
        let mut writes = self.effects(rules);
        writes.retain(|(what, _)| *what >= 10);
        match writes.as_slice() {
            [] if self.client == Client::Done => Some(Harm::NotThere),
            [] | [_] => None,
            [(first, _), rest @ ..] if rest.iter().any(|(number, _)| number != first) => {
                Some(Harm::TwoNumbers)
            }
            _ if self.applied_right.contains(&10) => Some(Harm::BothHalves),
            // In the order of the log, so equal terms are neighbours.
            twice if twice.windows(2).any(|two| two[0].1 == two[1].1) => Some(Harm::OneLeader),
            _ => Some(Harm::OneNumber),
        }
    }

    /// Whether another client's write stands between two effects of this one: then a reader sees it.
    fn seen(&self, rules: Rules) -> bool {
        let effects = self.effects(rules);
        let first = effects.iter().position(|(what, _)| *what >= 10);
        let last = effects.iter().rposition(|(what, _)| *what >= 10);
        let other = |effects: &[(u8, u8)]| effects.iter().any(|(what, _)| *what == OTHER);
        matches!((first, last), (Some(a), Some(b)) if other(&effects[a..b]))
    }

    /// Commits what a leader's majority holds, in its own term.
    fn commit(&mut self) {
        for leader in self.nodes.iter().filter(|node| node.leads) {
            for len in (1..=leader.len()).rev() {
                let held = |node: &&Node| {
                    node.term == leader.term
                        && node.has_range()
                        && node.log[..len] == leader.log[..len]
                };
                if term_of(leader.log[len - 1]) == leader.term
                    && self.nodes.iter().filter(held).count() * 2 > NODES
                {
                    if self.done[len - 1] == 0 {
                        self.done = [0; LOG];
                        self.done[..len].copy_from_slice(&leader.log[..len]);
                    }
                    break;
                }
            }
        }
    }

    /// Drops what no later step can read, so that states which differ in nothing else are one. The
    /// client reads answers to its current number alone, and none once it is done; a client that
    /// sends nothing more reads outcomes alone. No order of events is lost by it.
    fn forget(&mut self) {
        let mut read = 0;
        for says in SAYS {
            if self.client == Client::Waits
                || (self.client == Client::Unknown && says == Says::Done)
            {
                read |= 1 << (self.slot() * WAYS + says as u8);
            }
        }
        for said in &mut self.said {
            *said &= read;
        }
        if self.client != Client::Waits {
            self.left.sends = 0;
            self.under = (0, 0);
            self.target = 0;
        }
    }

    /// Appends `what` to the log of `at`, which leads. `None` when the model's log is full.
    fn append(&mut self, at: usize, what: u8) -> Option<(u8, u8)> {
        let room = usize::from(self.left.log);
        let node = &mut self.nodes[at];
        let len = node.len();
        (len < room).then(|| {
            node.log[len] = node.term * KINDS + what;
            (len as u8 + 1, node.term)
        })
    }

    /// A request of slot `slot` reaches node `at`.
    fn request(&mut self, rules: Rules, slot: u8, at: u8) -> Option<()> {
        let n = usize::from(at);
        if slot > 0 {
            // The right half, whose one leader has a record of what it proposed.
            if self.right != Some(at) {
                self.says(slot, at, Says::NotLeader);
                return Some(());
            }
            if self.right_frozen && !self.nodes.iter().any(|node| node.has_applied(BACK)) {
                self.says(slot, at, Says::Frozen);
                return Some(());
            }
            let number = 10 + slot % 3;
            let free = self.applied_right.iter().position(|entry| *entry == 0)?;
            if self.applied_right.contains(&number) {
                return None;
            }
            self.applied_right[free] = number;
            self.says(slot, at, Says::Done);
            return Some(());
        }
        let node = self.nodes[n];
        if !node.has_range() {
            if rules.kept && node.record.is_some() {
                return None;
            }
            // After the merge the answer names the range that has the key now.
            let says = if node.merged {
                Says::Span
            } else {
                Says::Unheld
            };
            self.says(slot, at, says);
            return Some(());
        }
        // In a frozen range every record stands: the freeze can end, and the entry come back then.
        if rules.record && (node.stands() || node.frozen() && node.record.is_some()) {
            return None;
        }
        let knows = node.has_applied(BACK);
        if node.has_split() {
            let behind = self.left.ahead && !knows;
            self.says(slot, at, if behind { Says::Behind } else { Says::Span });
            return Some(());
        }
        if node.frozen() {
            self.says(slot, at, Says::Frozen);
            return Some(());
        }
        let named = if self.left.ahead { NAMED } else { WRITE };
        if rules.fence.0 && node.fences(named) {
            self.says(slot, at, Says::Fenced);
            return Some(());
        }
        // Before D-249: after the span, and only while the entry is in the log.
        if node
            .record
            .is_some_and(|(index, term)| node.term_at(index) == Some(Term::from(term)))
        {
            return None;
        }
        if !node.leads {
            self.says(slot, at, Says::NotLeader);
            return Some(());
        }
        let place = self.append(n, if knows { named } else { WRITE })?;
        self.nodes[n].record = Some(place);
        self.nodes[n].owes = Some(place);
        Some(())
    }

    /// An answer reaches the client, whose next send, if it makes one, goes to `next`.
    fn answer(&mut self, rules: Rules, slot: u8, from: u8, says: Says, next: u8) -> Option<()> {
        if self.client == Client::Done || slot != self.slot() {
            return None;
        }
        let from_target = from == self.target;
        let met = self.under.1 > 0;
        // Before D-249 a refusal was tied to its sender only from the first one of a node without
        // the range on (D-195, K1).
        let any = !rules.attributed && !met && says != Says::Unheld;
        if !any && !counts(&says.reply(), from_target, true) {
            return None;
        }
        if says == Says::Done {
            self.client = Client::Done;
            return Some(());
        }
        // A server that does not lead names another one, and one without the range is not asked
        // again. The right half can be led by the server that refused, and a frozen range serves
        // again at the server that said so.
        let may_stay = matches!(
            says,
            Says::Span | Says::Frozen | Says::Fenced | Says::Behind
        );
        if self.client != Client::Waits || (from_target && next == from && !may_stay) {
            return None;
        }
        let is_last = match (says, rules.frozen) {
            (Says::Frozen, Frozen::Final) => true,
            (Says::Frozen, Frozen::FinalOnceMerged) => self.is_merged(),
            _ => is_final(&says.refusal(self.left), ASKED, self.left.names(), KEY),
        };
        match says {
            Says::NotLeader => self.send(next),
            Says::Unheld => {
                self.under.1 += 1;
                if self.under.0 == self.under.1 {
                    self.send(next);
                } else {
                    self.client = Client::Unknown;
                }
            }
            // Neither the write's number nor its range changes.
            _ if !is_last => self.send(next),
            _ => {
                let mut sends = Sends::default();
                for to in (0..NODES).filter(|to| self.sent[*to] & (1 << slot) != 0) {
                    sends.sent(0, to as u64);
                }
                if met || (rules.closed && !sends.all_went_to(u64::from(self.target))) {
                    self.client = Client::Unknown;
                } else {
                    let open = !sends.all_went_to(u64::from(self.target));
                    self.range_right = true;
                    self.under = (0, 0);
                    if !(rules.old_number && open) {
                        self.number += 1;
                    }
                    self.send(next);
                }
            }
        }
        Some(())
    }

    fn after(&self, rules: Rules, step: Step) -> Option<State> {
        let mut state = *self;
        match step {
            Step::Request { number, to } => state.request(rules, number, to)?,
            Step::Answer {
                number,
                from,
                says,
                next,
            } => {
                state.answer(rules, number, from, says, next)?;
            }
            Step::Split(at) => {
                let node = self.nodes[usize::from(at)];
                if self.left.merge
                    || !node.leads
                    || last_split(&node.log) == Some(SPLIT)
                    || (!self.left.ahead && last_split(&node.log).is_some())
                {
                    return None;
                }
                state.append(usize::from(at), SPLIT)?;
            }
            Step::Freeze(at) => {
                state.left.freezes = self.left.freezes.checked_sub(1)?;
                let node = self.nodes[usize::from(at)];
                if !node.leads || last_of_merge(&node.log) == Some(FREEZE) {
                    return None;
                }
                state.append(usize::from(at), FREEZE)?;
            }
            Step::Thaw(at) => {
                let node = self.nodes[usize::from(at)];
                if !node.leads || !node.stays_frozen() || self.is_merged() {
                    return None;
                }
                state.append(usize::from(at), THAW)?;
            }
            // The first server applies it once every replica is frozen, and only where nobody has
            // begun to free the range: a merge is given up or done, never both.
            Step::Merge(at) => {
                let mut replicas = self.nodes.iter().filter(|node| node.has_range());
                let node = &mut state.nodes[usize::from(at)];
                if !node.has_range()
                    || !(self.is_merged() || replicas.all(|node| node.stays_frozen()))
                {
                    return None;
                }
                node.record = node.record.filter(|_| !node.is_gone());
                node.merged = true;
                node.leads = false;
                node.owes = None;
                state.right = self.right.or(Some(at));
            }
            Step::FreezeRight => {
                state.left.backs = self.left.backs.checked_sub(1)?;
                if self.right.is_none() || self.right_frozen {
                    return None;
                }
                state.right_frozen = true;
            }
            // A merge is given up only where no log has it.
            Step::ThawRight => {
                let mut entries = self.nodes.iter().flat_map(|node| node.log);
                if !self.right_frozen || entries.any(|entry| kind(entry) == BACK) {
                    return None;
                }
                state.right_frozen = false;
            }
            Step::TakeBack(at) => {
                let node = self.nodes[usize::from(at)];
                if !node.leads
                    || !node.has_split()
                    || !self.right_frozen
                    || node.log.iter().any(|entry| kind(*entry) == BACK)
                {
                    return None;
                }
                state.append(usize::from(at), BACK)?;
            }
            Step::Other(at) => {
                state.left.others = self.left.others.checked_sub(1)?;
                let node = self.nodes[usize::from(at)];
                if self.right == Some(at) {
                    let free = self.applied_right.iter().position(|entry| *entry == 0)?;
                    state.applied_right[free] = OTHER;
                } else if node.leads && !node.has_split() && !node.frozen() {
                    state.append(usize::from(at), OTHER)?;
                } else {
                    return None;
                }
            }
            Step::Copy { from, to } => {
                let leader = self.nodes[usize::from(from)];
                let node = &mut state.nodes[usize::from(to)];
                if !leader.leads || !node.has_range() || node.term > leader.term || from == to {
                    return None;
                }
                node.term = leader.term;
                node.leads = false;
                // What it had proposed and a leader replaces is answered by nobody.
                node.owes = node.owes.filter(|(index, _)| {
                    let at = usize::from(*index) - 1;
                    node.log[at] == leader.log[at]
                });
                node.log = leader.log;
            }
            Step::Apply(at) => {
                let node = &mut state.nodes[usize::from(at)];
                let next = usize::from(node.applied);
                if !node.has_range()
                    || next >= LOG
                    || self.done[next] == 0
                    || node.log[next] != self.done[next]
                {
                    return None;
                }
                let (split, frozen) = (node.has_split(), node.frozen());
                let fenced = rules.fence.1 && node.fences(kind(self.done[next]));
                node.applied += 1;
                let entry = self.done[next];
                let owed = node
                    .owes
                    .take_if(|(index, _)| usize::from(*index) == next + 1);
                // The half of the split from before the run has been taken in.
                let past = self.left.ahead && next == 0;
                if matches!(kind(entry), SPLIT | THAW) && self.right.is_none() && !past {
                    state.right = Some(at);
                }
                if owed.is_some_and(|(_, term)| term == term_of(entry)) {
                    let says = match (split, frozen) {
                        (true, _) => Says::Span,
                        (_, true) => Says::Frozen,
                        _ if fenced => Says::Fenced,
                        _ => Says::Done,
                    };
                    let refusal = says.refusal(self.left);
                    if rules.ends
                        && says != Says::Done
                        && !is_final(&refusal, ASKED, self.left.names(), KEY)
                    {
                        node.record = node.record.filter(|place| owed != Some(*place));
                    }
                    state.says(0, at, says);
                }
            }
            Step::Elect { who, with } => {
                state.left.elections = self.left.elections.checked_sub(1)?;
                let (one, other) = (self.nodes[usize::from(who)], self.nodes[usize::from(with)]);
                if who == with
                    || !one.has_range()
                    || !other.has_range()
                    || one.leads
                    || one.last() < other.last()
                {
                    return None;
                }
                let term = 1 + self.nodes.iter().map(|node| node.term).max()?;
                for at in [who, with] {
                    state.nodes[usize::from(at)].term = term;
                    state.nodes[usize::from(at)].leads = at == who;
                }
                if self.left.merge {
                    // It commits what stands before it. A full log has no room for it.
                    let _ = state.append(usize::from(who), OWN);
                }
            }
            Step::Compact(at) => {
                state.left.compactions = self.left.compactions.checked_sub(1)?;
                let node = &mut state.nodes[usize::from(at)];
                if node.applied == node.snap || !node.has_range() {
                    return None;
                }
                node.snap = node.applied;
            }
            Step::GiveUp(at) => {
                state.left.given_up = self.left.given_up.checked_sub(1)?;
                let node = &mut state.nodes[usize::from(at)];
                if node.leads || !node.has_range() {
                    return None;
                }
                // The record that a node keeps of a range that it gave up (`keep_record`).
                node.record = node.record.filter(|_| !node.is_gone());
                node.gone = true;
                node.owes = None;
            }
            // The node begins with a take of the leader's and has the leader's log above it. Its own
            // record of the range comes back with the range (`ServerHost::left_records`). The leader
            // is the last one elected: it has committed that the node is a voter again.
            Step::Return { from, to } => {
                state.left.returns = self.left.returns.checked_sub(1)?;
                let leader = self.nodes[usize::from(from)];
                let node = &mut state.nodes[usize::from(to)];
                if !leader.leads
                    || !node.gone
                    || self.nodes.iter().any(|node| node.term > leader.term)
                {
                    return None;
                }
                let least = if rules.mark { node.applied } else { 0 };
                let take = leader.snap.max(least);
                *node = Node {
                    term: leader.term,
                    log: leader.log,
                    applied: take,
                    snap: take,
                    record: node.record.filter(|_| rules.kept),
                    ..Node::default()
                };
            }
            Step::Restart(at) => {
                state.left.restarts = self.left.restarts.checked_sub(1)?;
                let node = &mut state.nodes[usize::from(at)];
                node.leads = false;
                node.record = None;
                node.owes = None;
            }
        }
        state.commit();
        Some(state)
    }

    /// Whether the client has ended the write under its first number, so that it sends no second
    /// one. What can still come is a second effect of the first number.
    fn over(&self) -> bool {
        self.client != Client::Waits && self.slot() == 0
    }

    fn steps(&self) -> Vec<Step> {
        let nodes = 0..NODES as u8;
        let mut steps = Vec::new();
        if self.left.backs > 0 || self.right_frozen {
            steps.extend([Step::FreezeRight, Step::ThawRight]);
        }
        for at in nodes.clone() {
            steps.extend([Step::Split(at), Step::Other(at), Step::Apply(at)]);
            if self.left.merge {
                steps.extend([Step::Freeze(at), Step::Thaw(at), Step::Merge(at)]);
            }
            steps.extend([Step::Compact(at), Step::GiveUp(at), Step::Restart(at)]);
            if self.left.backs > 0 || self.right_frozen {
                steps.push(Step::TakeBack(at));
            }
            for other in nodes.clone() {
                steps.push(Step::Copy {
                    from: at,
                    to: other,
                });
                steps.push(Step::Elect {
                    who: at,
                    with: other,
                });
                if self.left.returns > 0 {
                    steps.push(Step::Return {
                        from: at,
                        to: other,
                    });
                }
            }
            for number in 0..4 {
                if self.sent[usize::from(at)] & (1 << number) != 0 {
                    steps.push(Step::Request { number, to: at });
                }
                for says in SAYS {
                    if self.said[usize::from(at)] & (1 << (number * WAYS + says as u8)) != 0 {
                        steps.extend(nodes.clone().map(|next| Step::Answer {
                            number,
                            from: at,
                            says,
                            next,
                        }));
                    }
                }
            }
        }
        steps
    }
}

/// An order of events: the client's first send, and then each step with the state before it.
type Order = Vec<(State, Step)>;

/// What a run of the model found: how many states it saw, and for each harm the shortest order of
/// events that leads to it.
struct Found {
    states: usize,
    harms: BTreeMap<Harm, Order>,
}

impl Found {
    fn show(&self, what: &str) {
        println!("{what}: {} states", self.states);
        for (harm, order) in &self.harms {
            println!("  {harm:?}, in {} events:", order.len() + 1);
            let first = usize::from(order[0].0.target);
            println!("    1. the client sends W(0) to {}", ["A", "B", "C"][first]);
            for (n, (_, step)) in order.iter().enumerate() {
                println!("    {}. {step}", n + 2);
            }
        }
    }

    fn finds(&self, harm: Harm) -> bool {
        self.harms.contains_key(&harm)
    }

    /// How many events the shortest order of `harm` has.
    fn events(&self, harm: Harm) -> Option<usize> {
        self.harms.get(&harm).map(Vec::len)
    }
}

/// Which hole an order goes through: what is true of the server whose refusal for its span sends
/// the client on to a second number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hole {
    /// It had proposed the write itself (rule 1).
    Proposer,
    /// It had not, and the client's last send went to another server (rule 2).
    NotTheTarget,
    /// It had not, the last send went to it, and an earlier one went elsewhere (rule 3).
    OpenSend,
}

fn hole(order: &Order) -> Hole {
    let (before, from) = order
        .iter()
        .rev()
        .find_map(|(before, step)| match step {
            Step::Answer {
                number: 0,
                from,
                says: Says::Span,
                ..
            } => Some((before, *from)),
            _ => None,
        })
        .expect("a refusal sends the client on");
    if before.nodes[usize::from(from)].record.is_some() {
        Hole::Proposer
    } else if from != before.target {
        Hole::NotTheTarget
    } else {
        Hole::OpenSend
    }
}

/// A state that a search has met, the place in the list of the one that it came from, and the step.
type Met = (State, u32, Option<Step>);

/// Finds a state among those that a search has met. The maps of the standard library are not used
/// here (D-014), and [`ananke_env::DetHashMap`] is slow without optimization. Nothing walks this
/// table, so no order of it shows anywhere.
struct Known {
    /// A place in the search's list and one more, or zero where there is none.
    places: Vec<u32>,
}

impl Known {
    /// How many bits of a state's hash name a place. [`MOST`] states fill a third of the table, and
    /// [`MOST_AT_NIGHT`] six tenths.
    const BITS: u32 = 23;

    fn new() -> Self {
        Known {
            places: vec![0; 1 << Self::BITS],
        }
    }

    /// Whether `state` is not in `met` yet. Then its place is the next one there.
    fn is_new(&mut self, state: &State, met: &[Met]) -> bool {
        let mut hash = Folded(0);
        state.hash(&mut hash);
        let mut at = (hash.finish() >> (u64::BITS - Self::BITS)) as usize;
        while self.places[at] != 0 {
            if met[self.places[at] as usize - 1].0 == *state {
                return false;
            }
            at = (at + 1) % self.places.len();
        }
        self.places[at] = met.len() as u32 + 1;
        true
    }
}

/// A quick hash: each word is mixed in by a multiplication, whose high bits hang on all of them.
struct Folded(u64);

impl Hasher for Folded {
    fn write(&mut self, bytes: &[u8]) {
        for bytes in bytes.chunks(8) {
            let word = bytes
                .iter()
                .fold(0, |word, byte| (word << 8) | u64::from(*byte));
            self.write_u64(word);
        }
    }

    fn write_u8(&mut self, byte: u8) {
        self.write_u64(byte.into());
    }

    fn write_u64(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    fn write_usize(&mut self, word: usize) {
        self.write_u64(word as u64);
    }

    fn write_isize(&mut self, word: isize) {
        self.write_u64(word as u64);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// One search: every state that `rules` and `left` allow, breadth first.
#[derive(Clone, Copy, Debug)]
struct Search {
    rules: Rules,
    left: Budget,
    /// The servers that the write may be sent to first. `A` leads.
    first: &'static [u8],
    /// Only a harm that another client's write makes visible is one.
    seen: bool,
    /// Ends when it has found this harm, for a test that asks only whether there is one.
    until: Option<Harm>,
    /// Follows a client that has ended the write under its first number ([`State::over`]).
    past_the_end: bool,
    /// Drops what no later step reads ([`State::forget`]).
    forgets: bool,
}

impl Search {
    fn of(rules: Rules, left: Budget) -> Self {
        Search {
            rules,
            left,
            first: &[0, 1, 2],
            seen: false,
            until: None,
            past_the_end: false,
            forgets: true,
        }
    }

    fn run(self, what: &str) -> Found {
        let most = if at_night() { MOST_AT_NIGHT } else { MOST };
        let mut known = Known::new();
        let mut states: Vec<Met> = Vec::new();
        let mut queue = VecDeque::new();
        for first in self.first {
            let state = State::start(*first, self.left);
            if known.is_new(&state, &states) {
                queue.push_back(states.len() as u32);
                states.push((state, u32::MAX, None));
            }
        }
        let mut harms = BTreeMap::new();
        while let Some(at) = queue.pop_front() {
            let state = states[at as usize].0;
            if let Some(harm) = state.harm(self.rules) {
                if !self.seen || state.seen(self.rules) || harm == Harm::NotThere {
                    harms.entry(harm).or_insert_with(|| order(&states, at));
                    if self.until == Some(harm) {
                        break;
                    }
                }
                continue;
            }
            if state.over() && !self.past_the_end {
                continue;
            }
            for step in state.steps() {
                let Some(mut next) = state.after(self.rules, step) else {
                    continue;
                };
                if self.forgets {
                    next.forget();
                }
                if known.is_new(&next, &states) {
                    assert!(states.len() < most, "more than {most} states: {self:?}");
                    queue.push_back(states.len() as u32);
                    states.push((next, at, Some(step)));
                }
            }
        }
        let found = Found {
            states: states.len(),
            harms,
        };
        found.show(what);
        found
    }
}

/// The events that lead to the state `at`.
fn order(states: &[Met], mut at: u32) -> Order {
    let mut steps = Vec::new();
    while let (_, before, Some(step)) = states[at as usize] {
        steps.push((states[before as usize].0, step));
        at = before;
    }
    steps.reverse();
    steps
}

/// Whether this tier has a thousand seeds or more. The nightly has, in both of its tiers, and
/// builds its tests optimized.
fn at_night() -> bool {
    std::env::var("ANANKE_SEEDS")
        .is_ok_and(|seeds| seeds.parse().is_ok_and(|seeds: u64| seeds >= 1_000))
}

/// Two changes of leader, and nothing else that goes wrong.
const ELECTIONS: Budget = Budget {
    compactions: 0,
    given_up: 0,
    ..QUIET
};

/// One change of leader, a compaction and a range given up.
const TROUBLES: Budget = Budget {
    elections: 1,
    ..QUIET
};

/// One change of leader alone.
const SMALL: Budget = Budget {
    elections: 1,
    ..ELECTIONS
};

/// Every trouble of [`TROUBLES`] for a client that sends twice.
const TWO_SENDS: Budget = Budget {
    sends: 2,
    ..TROUBLES
};

/// A range that is frozen once and is freed again or taken in, and nothing that goes wrong.
const MERGE: Budget = Budget {
    elections: 0,
    merge: true,
    freezes: 1,
    ..ELECTIONS
};

/// The same with a second try: a freeze, its end, and another freeze.
const TWO_TRIES: Budget = Budget {
    freezes: 2,
    ..MERGE
};

/// Without the server's rule, the client's second and its third.
const NO_RECORD: Rules = Rules {
    record: false,
    ..ALL
};
const ANY_SERVER: Rules = Rules {
    attributed: false,
    ..ALL
};
const OPEN_SENDS: Rules = Rules {
    closed: false,
    ..ALL
};
/// The client before D-249: without its two rules.
const OLD_CLIENT: Rules = Rules {
    attributed: false,
    ..OPEN_SENDS
};

/// With the three rules a write never takes effect under two numbers, and a client that is told
/// "done" has its write, in every order of events without a restart. What is left is a second effect
/// under one number: a server that has no record of the write proposes a late copy of it, or is sent
/// it by a late answer (#21). It needs no split.
///
/// With every change: one election and three sends, and two sends with every trouble. At night also
/// three sends with every trouble, and with two elections.
#[test]
fn no_order_of_events_writes_twice_under_two_numbers() {
    let settings = [
        ("all rules, an election", SMALL),
        (
            "all rules, two sends, an election, a compaction and a range given up",
            TWO_SENDS,
        ),
        ("all rules, two elections", ELECTIONS),
        (
            "all rules, an election, a compaction and a range given up",
            TROUBLES,
        ),
    ];
    let of_this_tier = if at_night() { settings.len() } else { 2 };
    for (what, left) in settings.into_iter().take(of_this_tier) {
        let found = Search::of(ALL, left).run(what);
        assert!(!found.finds(Harm::TwoNumbers), "{what}: two numbers");
        assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
        assert!(
            !found.harms[&Harm::OneNumber]
                .iter()
                .any(|(_, step)| matches!(step, Step::Split(_))),
            "{what}: the shortest order that writes twice under one number has a split"
        );
    }
}

/// Without the first rule, or without the third, the write takes effect under two numbers though
/// the others hold, and the order goes through the hole that the rule closes.
///
/// Without the second alone it does not. A refusal from a server that the last send did not go to
/// says that an earlier send went there, so the third rule ends the write as unknown. The second
/// spares the client that end: the server that has the last send can still do the write, or name
/// another one. Without both, the shortest order goes through the second rule's hole.
///
/// With every change a search ends at the first write under two numbers, which is one of the
/// shortest. Only at night does it go on to the end. Then it shows as well that no write is done and
/// nowhere, and that the third rule covers the second, for which nothing is to be found.
#[test]
fn each_rule_closes_a_hole_of_its_own() {
    for (what, rules, through) in [
        (
            "without the record before the span",
            NO_RECORD,
            Hole::Proposer,
        ),
        ("without the open sends", OPEN_SENDS, Hole::OpenSend),
        (
            "without the last target and the open sends",
            OLD_CLIENT,
            Hole::NotTheTarget,
        ),
    ] {
        let search = Search {
            until: (!at_night()).then_some(Harm::TwoNumbers),
            ..Search::of(rules, SMALL)
        };
        let found = search.run(what);
        let order = found.harms.get(&Harm::TwoNumbers);
        assert_eq!(order.map(hole), Some(through), "{what}");
        assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
    }
    if at_night() {
        let found = Search::of(ANY_SERVER, SMALL).run("without the last target alone");
        assert!(!found.finds(Harm::TwoNumbers), "the third rule covers it");
    }
}

/// The record has to outlive the replica, too. Without it a node that gave the range up answers a
/// copy of a write that it proposed as a node that never had the range, and the client goes on to
/// another server under the number that it has. The write is sent to the proposer first, so nothing
/// else can lead to a second effect. The client sends twice, and at night three times.
#[test]
fn a_node_that_gave_the_range_up_still_knows_what_it_proposed() {
    let left = Budget {
        compactions: 0,
        ..if at_night() { TROUBLES } else { TWO_SENDS }
    };
    let from_the_leader = |rules| Search {
        first: &[0],
        past_the_end: true,
        ..Search::of(rules, left)
    };
    let kept = from_the_leader(ALL).run("sent to the leader, all rules");
    assert!(kept.harms.is_empty(), "with the record kept");
    let lost = from_the_leader(Rules { kept: false, ..ALL })
        .run("sent to the leader, the record gone with the replica");
    assert!(
        lost.harms[&Harm::OneNumber]
            .iter()
            .any(|(_, step)| matches!(step, Step::GiveUp(0))),
        "the order has a part for the node that left"
    );
}

/// The other way with an open send, to go on at the right half under the old number, writes twice as
/// well: that range has no record of what the left half did. So the write ends as unknown.
#[test]
fn the_old_number_at_the_right_half_writes_twice() {
    let rules = Rules {
        old_number: true,
        ..OPEN_SENDS
    };
    let search = Search {
        until: Some(Harm::BothHalves),
        ..Search::of(rules, SMALL)
    };
    let found = search.run("the old number at the right half");
    assert!(found.finds(Harm::BothHalves));
}

/// What stays open: a restart loses the record, and with it what the first rule stands on. The
/// order is printed, and the decision's entry has it. The rest of the search, in which no write is
/// done and nowhere, waits for the night.
#[test]
fn a_restart_loses_the_record_and_leaves_one_order_open() {
    let left = Budget {
        restarts: 1,
        ..SMALL
    };
    let search = Search {
        until: (!at_night()).then_some(Harm::TwoNumbers),
        ..Search::of(ALL, left)
    };
    let found = search.run("all rules and a restart");
    assert!(
        found.harms[&Harm::TwoNumbers]
            .iter()
            .any(|(_, step)| matches!(step, Step::Restart(_))),
        "the order has a restart"
    );
    assert!(!found.finds(Harm::NotThere));
}

/// Another client's write can stand between the two effects, so a reader sees the first one come
/// back: the harm is not only a count. One rule shows it with every change, and all of them at night.
#[test]
fn another_clients_write_can_stand_between_the_two_effects() {
    let left = Budget { others: 1, ..SMALL };
    let settings = [
        ("seen, without the record before the span", NO_RECORD),
        ("seen, without the open sends", OPEN_SENDS),
        (
            "seen, without the last target and the open sends",
            OLD_CLIENT,
        ),
    ];
    let of_this_tier = if at_night() { settings.len() } else { 1 };
    for (what, rules) in settings.into_iter().take(of_this_tier) {
        let search = Search {
            seen: true,
            until: Some(Harm::TwoNumbers),
            ..Search::of(rules, left)
        };
        let found = search.run(what);
        assert!(
            found.finds(Harm::TwoNumbers),
            "{what}: nobody can see the harm"
        );
    }
}

/// The search makes two savings: it drops what no later step reads, and it does not follow a client
/// that has ended the write under its first number. Neither changes a verdict or a shortest order.
///
/// With every change that is seen for a client that sends twice and a server without the first rule,
/// where a write takes effect twice under one number and under two. The other rules wait for the
/// night: the harms that the client's two prevent need a third send.
#[test]
fn the_two_savings_change_no_verdict() {
    let settings = [
        ("without the record before the span", NO_RECORD),
        ("all rules", ALL),
        ("without the open sends", OPEN_SENDS),
        ("without the last target and the open sends", OLD_CLIENT),
    ];
    let (of_this_tier, sends) = if at_night() {
        (settings.len(), SMALL.sends)
    } else {
        (1, TWO_SENDS.sends)
    };
    for (what, rules) in settings.into_iter().take(of_this_tier) {
        let short = Search::of(rules, Budget { sends, ..SMALL });
        let whole = Search {
            past_the_end: true,
            forgets: false,
            ..short
        };
        let (short, whole) = (short.run(what), whole.run(what));
        for harm in [Harm::TwoNumbers, Harm::OneNumber, Harm::NotThere] {
            assert_eq!(short.events(harm), whole.events(harm), "{what}, {harm:?}");
        }
        assert!(short.states < whole.states);
    }
}

/// A merge writes nothing twice under two numbers either, given up or not, and no write is done and
/// nowhere. A client that a frozen range has refused goes on under the number that it has.
///
/// With every change the leader stays: one try to merge, and two. At night also a change of leader:
/// with one try, and with two for a client that sends twice. The second effects under one number that
/// are found there need no freeze (#21).
#[test]
fn a_merge_writes_nothing_twice_under_two_numbers() {
    let settings = [
        ("a merge", MERGE),
        ("two tries to merge", TWO_TRIES),
        (
            "a merge and an election",
            Budget {
                elections: 1,
                ..MERGE
            },
        ),
        (
            "two tries to merge and an election, two sends",
            Budget {
                sends: 2,
                elections: 1,
                ..TWO_TRIES
            },
        ),
    ];
    let of_this_tier = if at_night() { settings.len() } else { 2 };
    for (what, left) in settings.into_iter().take(of_this_tier) {
        let found = Search::of(ALL, left).run(what);
        assert!(!found.finds(Harm::TwoNumbers), "{what}: two numbers");
        assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
        if left.elections == 0 {
            assert!(found.harms.is_empty(), "{what}: one leader has the record");
        } else {
            assert!(
                !found.harms[&Harm::OneNumber]
                    .iter()
                    .any(|(_, step)| matches!(step, Step::Freeze(_))),
                "{what}: the shortest order that writes twice under one number has a freeze"
            );
        }
    }
}

/// The refusal of a frozen range is not final, as that of a range which has split is. The freeze can
/// end, and a second copy of the request that was refused is a new write to the server then. Were it
/// final, W would take effect under two numbers with no change of leader and nothing lost, by one
/// copy that the network makes (12 events).
///
/// That meta names another range for the key by then does not make it final. The merge that is done
/// can be a second try, and the copy have come in between the two (21 events). So the client asks the
/// server that refused it once more after the merge.
#[test]
fn the_refusal_of_a_frozen_range_is_not_final() {
    let tries = |order: &Order| {
        let freezes = order
            .iter()
            .filter(|(_, step)| matches!(step, Step::Freeze(_)));
        let merged = order.iter().any(|(_, step)| matches!(step, Step::Merge(_)));
        (freezes.count(), merged)
    };
    for (what, frozen, left, through) in [
        ("a refusal that is final", Frozen::Final, MERGE, (1, false)),
        (
            "a refusal that is final once the range is merged",
            Frozen::FinalOnceMerged,
            TWO_TRIES,
            (2, true),
        ),
    ] {
        let search = Search {
            until: (!at_night()).then_some(Harm::TwoNumbers),
            ..Search::of(Rules { frozen, ..ALL }, left)
        };
        let found = search.run(what);
        let order = found.harms.get(&Harm::TwoNumbers);
        assert_eq!(order.map(tries), Some(through), "{what}");
        assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
    }
}

/// A split that a merge takes back, and nothing that goes wrong.
const TAKEN_BACK: Budget = Budget {
    elections: 0,
    backs: 1,
    ..ELECTIONS
};

/// A range that takes back what a split took from it refuses the writes from before, and none takes
/// effect under two numbers. That refusal is final: the client goes on under a new number.
///
/// Without the fence one late copy is enough, with no change of leader and nothing lost (13 events).
/// Either of its two looks alone finds no such order, for a client that sends twice and with one
/// change of leader. What the look at the apply adds is in
/// [`a_node_that_gets_the_range_again_does_not_do_the_write_twice`]. Those two wait for the night,
/// and so do both looks with a change of leader, for a client that sends three times and for a merge
/// that comes to its end at the second try.
#[test]
fn a_range_that_takes_its_right_half_back_refuses_what_came_before() {
    let twice = Budget {
        backs: 2,
        ..TAKEN_BACK
    };
    for (what, left) in [
        ("taken back", TAKEN_BACK),
        ("taken back at the second try", twice),
    ] {
        let found = Search::of(ALL, left).run(what);
        assert!(found.harms.is_empty(), "{what}: one leader has the record");
    }
    let without = |fence, left| Search {
        until: Some(Harm::TwoNumbers),
        ..Search::of(Rules { fence, ..ALL }, left)
    };
    let found = without((false, false), TAKEN_BACK).run("taken back without the fence");
    assert_eq!(found.events(Harm::TwoNumbers), Some(12), "after the first");
    assert!(
        found.harms[&Harm::TwoNumbers]
            .iter()
            .any(|(_, step)| matches!(step, Step::TakeBack(_))),
        "the order has the merge"
    );
    if at_night() {
        let elected = Budget {
            sends: 2,
            elections: 1,
            ..TAKEN_BACK
        };
        for (what, fence) in [
            ("taken back, no look at the receipt", (false, true)),
            ("taken back, no look at the apply", (true, false)),
        ] {
            let found = without(fence, elected).run(what);
            assert!(!found.finds(Harm::TwoNumbers), "{what}");
        }
        for (what, left) in [
            (
                "taken back, an election, three sends",
                Budget {
                    sends: 3,
                    ..elected
                },
            ),
            (
                "taken back at the second try, an election, two sends",
                Budget {
                    backs: 2,
                    ..elected
                },
            ),
        ] {
            let found = Search::of(ALL, left).run(what);
            assert!(!found.finds(Harm::TwoNumbers), "{what}: two numbers");
            assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
            assert!(!found.finds(Harm::OneLeader), "{what}: its record holds");
        }
    }
}

/// A node gives the range up and gets it again, and leads after that.
const AGAIN: Budget = Budget {
    sends: 2,
    elections: 1,
    given_up: 1,
    returns: 1,
    ..TAKEN_BACK
};

/// The look at the apply is a second line behind D-211's mark. B refused the write when it had applied
/// the split, so the client has written again in the right half. Then B gives the range up and gets
/// it again. With the mark it comes back with the split applied, and refuses the late copy as before.
/// Without the mark a take from below the split will do. B leads before it has applied the split and
/// the merge a second time, sees a range that still has the key, and takes the late copy in. The
/// entry stands behind the merge, and only the look at the apply refuses it.
///
/// By day this walks that one order. The night searches every order, with the mark and without it.
/// B and C are alike at the start, so the first send goes to A or to B.
#[test]
fn a_node_that_gets_the_range_again_does_not_do_the_write_twice() {
    let unmarked = Rules { mark: false, ..ALL };
    let receipt_alone = |rules| Rules {
        fence: (true, false),
        ..rules
    };
    let (number, a, b) = (0, 0, 1);
    let steps = [
        Step::Split(a),
        Step::Copy { from: a, to: b },
        Step::Apply(a),
        Step::Apply(b),
        Step::Request { number, to: b },
        Step::GiveUp(b),
        Step::Answer {
            number,
            from: b,
            says: Says::Span,
            next: a,
        },
        Step::Request { number: 1, to: a },
        Step::FreezeRight,
        Step::TakeBack(a),
        Step::Return { from: a, to: b },
        Step::Elect { who: b, with: a },
        Step::Request { number, to: b },
        Step::Copy { from: b, to: a },
    ];
    let after = |rules| walk(rules, State::start(b, AGAIN), &steps).harm(rules);
    assert_eq!(after(receipt_alone(unmarked)), Some(Harm::TwoNumbers));
    assert_eq!(after(unmarked), None, "the entry applies as nothing");
    assert_eq!(after(receipt_alone(ALL)), None, "B refuses the late copy");
    if !at_night() {
        return;
    }
    let search = |rules, until| Search {
        first: &[0, 1],
        until,
        ..Search::of(rules, AGAIN)
    };
    for (what, rules) in [
        ("the range again", ALL),
        ("the range again, no look at the apply", receipt_alone(ALL)),
        ("the range again from below", unmarked),
    ] {
        let found = search(rules, None).run(what);
        assert!(!found.finds(Harm::TwoNumbers), "{what}: two numbers");
        assert!(!found.finds(Harm::NotThere), "{what}: done, and nowhere");
        assert!(!found.finds(Harm::OneLeader), "{what}: its record holds");
    }
    let found = search(receipt_alone(unmarked), Some(Harm::TwoNumbers))
        .run("the range again from below, no look at the apply");
    assert_eq!(found.events(Harm::TwoNumbers), Some(steps.len()));
}

/// The merge is over, and the write's client knows of it. A server that has not applied it can lead.
const AHEAD: Budget = Budget {
    sends: 2,
    elections: 1,
    compactions: 0,
    given_up: 0,
    ahead: true,
    log: 6,
    ..QUIET
};

/// The state after `steps`, each of which has to be possible.
fn walk(rules: Rules, mut state: State, steps: &[Step]) -> State {
    for step in steps {
        state = state
            .after(rules, *step)
            .unwrap_or_else(|| panic!("{step}"));
    }
    state
}

/// Without a generation in its entry a write is refused behind the merge, also one whose client
/// knew of the merge before the leader had applied it. That refusal is not final, so the client
/// keeps the number. No order of events gives the write an effect under two numbers. Two servers can
/// each propose it under its one number after a change of leader, as they can without a merge (#21).
#[test]
fn a_client_ahead_of_a_leader_that_lags_keeps_its_number() {
    let (number, to) = (0, 1);
    let refused = walk(
        ALL,
        State::start(to, AHEAD),
        &[
            Step::Elect { who: to, with: 2 },
            Step::Request { number, to },
            Step::Copy { from: to, to: 2 },
            Step::Apply(to),
            Step::Apply(to),
            Step::Apply(to),
        ],
    );
    assert_eq!(
        kind(refused.done[2]),
        WRITE,
        "the leader left the generation out"
    );
    assert!(
        refused.effects(ALL).is_empty(),
        "the entry applied as nothing"
    );
    let (says, from, next) = (Says::Fenced, to, to);
    let answered = Step::Answer {
        number,
        from,
        says,
        next,
    };
    let again = walk(ALL, refused, &[answered]);
    assert_eq!(
        (again.client, again.number, again.range_right),
        (Client::Waits, 0, false)
    );

    let found = Search::of(ALL, AHEAD).run("a client ahead of its leader");
    assert!(!found.finds(Harm::TwoNumbers) && !found.finds(Harm::NotThere));
    assert!(!found.finds(Harm::OneLeader), "one leader has the record");
    assert!(found.finds(Harm::OneNumber), "two servers propose it (#21)");
}

/// The server's record of a refused entry stands, whatever the refusal says.
const KEEPS: Rules = Rules { ends: false, ..ALL };

/// An entry that applied with no effect leaves the record, unless the refusal is final. So the
/// client's next try is proposed, or a late copy that comes before it, and only one of the two:
/// the write takes effect once, and the client hears that it is done. If the record stood, the next
/// try would meet silence.
///
/// The searches ask it of every order of events with one leader and a freeze, in logs with room for
/// the tries behind the freeze's end. Those behind a merge are in
/// [`a_client_ahead_of_a_leader_that_lags_keeps_its_number`].
#[test]
fn a_write_that_is_refused_for_now_goes_again_under_its_number() {
    let (number, to) = (0, 0);
    let long = Budget { log: 6, ..MERGE };
    let frozen = [
        Step::Freeze(to),
        Step::Request { number, to },
        Step::Copy { from: to, to: 1 },
        Step::Apply(to),
        Step::Apply(to),
        Step::Thaw(to),
        Step::Copy { from: to, to: 1 },
        Step::Apply(to),
    ];
    // The leader is C, which has not applied the merge that the client knows of.
    let behind = [
        Step::Elect { who: 2, with: 1 },
        Step::Request { number, to: 2 },
        Step::Copy { from: 2, to: 1 },
        Step::Apply(2),
        Step::Apply(2),
        Step::Apply(2),
    ];
    for (left, to, steps, says) in [
        (long, to, &frozen[..], Says::Frozen),
        (AHEAD, 2, &behind[..], Says::Fenced),
    ] {
        let (from, next) = (to, to);
        let answered = Step::Answer {
            number,
            from,
            says,
            next,
        };
        let comes = Step::Request { number, to };
        let kept = walk(KEEPS, State::start(to, left), steps);
        let kept = walk(KEEPS, kept, &[answered]);
        assert!(kept.after(KEEPS, comes).is_none(), "{says:?}: silence");

        let refused = walk(ALL, State::start(to, left), steps);
        assert!(refused.effects(ALL).is_empty(), "{says:?}");
        // The client's try is the first to come, or the second behind a late copy.
        for order in [[answered, comes], [comes, answered]] {
            let again = walk(ALL, refused, &order);
            assert!(again.after(ALL, comes).is_none(), "{says:?}: one entry");
            let end = [Step::Copy { from: to, to: 1 }, Step::Apply(to)];
            let done = walk(ALL, again, &end);
            assert_eq!(done.effects(ALL).len(), 1, "{says:?}");
            let says = Says::Done;
            let heard = Step::Answer {
                number,
                from,
                says,
                next,
            };
            assert_eq!(walk(ALL, done, &[heard]).client, Client::Done);
        }
    }

    let found = Search::of(ALL, long).run("a merge, and room for the tries behind it");
    assert!(found.harms.is_empty(), "one leader has the record");
}

/// The client of a late copy goes on under a new number once the fence has refused its write.
#[test]
fn the_refusal_of_the_fence_ends_the_number() {
    let (number, to) = (0, 0);
    let (says, from, next) = (Says::Fenced, to, to);
    let state = walk(
        ALL,
        State::start(to, TAKEN_BACK),
        &[
            Step::Split(to),
            Step::Copy { from: to, to: 1 },
            Step::Apply(to),
            Step::FreezeRight,
            Step::TakeBack(to),
            Step::Copy { from: to, to: 1 },
            Step::Apply(to),
            Step::Request { number, to },
            Step::Answer {
                number,
                from,
                says,
                next,
            },
        ],
    );
    assert_eq!(
        (state.client, state.number, state.range_right),
        (Client::Waits, 1, true)
    );
}

/// Five voters with a log each. Among them an entry that another one has replaced can commit after
/// all, by a server that still has it. In [`State`], with three, it never does.
#[derive(Default)]
struct Five {
    nodes: [Node; 5],
    term: u8,
}

impl Five {
    /// `who` leads in the next term by the votes of `with`, and puts `entries` behind its log.
    fn leads(&mut self, who: usize, with: [usize; 2], entries: &[u8]) {
        self.term += 1;
        for voter in with {
            let (own, other) = (self.nodes[who].last(), self.nodes[voter].last());
            assert!(own >= other, "{voter} votes for {who} in {}", self.term);
        }
        for (at, what) in (self.nodes[who].len()..).zip(entries) {
            self.nodes[who].log[at] = self.term * KINDS + what;
        }
    }

    /// `to` takes the log of the leader `from`, and drops what differs from it.
    fn copies(&mut self, from: usize, to: usize) {
        self.nodes[to].log = self.nodes[from].log;
    }
}

/// A server proposes a write. Another leader's entry takes its place there, so a copy that the
/// network brings is proposed again, higher up. Then a server leads that has the first entry still,
/// and that one commits, with the freeze for a merge behind it. The second entry stands above the
/// freeze and never commits. But a refusal for good would be false of this write: its client would
/// go on under a new number, and it would be written twice. So the server that has it waiting asks
/// for both of its places, and says nothing.
// D-267, D-249
#[test]
fn a_write_that_was_proposed_twice_can_take_effect_by_its_first_entry() {
    let [a, b, c, d, e] = [0, 1, 2, 3, 4];
    let mut five = Five::default();
    five.leads(a, [b, c], &[WRITE]);
    let mut places = Places::of((1, 1));
    five.copies(a, b);
    five.leads(c, [d, e], &[OWN]);
    five.copies(c, a);
    let found = five.nodes[a].term_at(1);
    assert!(
        !places.any(|place| may_stand(place, found, 1)),
        "a copy is proposed again"
    );
    five.leads(a, [c, d], &[OWN, OWN, WRITE]);
    places.again((4, 3), 0);
    five.leads(b, [d, e], &[OWN, FREEZE]);
    five.copies(b, d);
    five.copies(b, e);
    let done = five.nodes[b].log;
    let have = five.nodes.iter().filter(|node| node.log == done).count();
    assert_eq!((have, term_of(done[2])), (3, five.term), "it is committed");
    assert_eq!((kind(done[0]), kind(done[2])), (WRITE, FREEZE));
    let frozen_at = 3;
    assert!(places.last().0 > frozen_at, "the last entry has no effect");
    assert!(
        places.any(|place| place.0 <= frozen_at),
        "the first one has, and the record still names it"
    );
}

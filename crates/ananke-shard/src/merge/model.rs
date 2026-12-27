//! A small model that runs the merge's rules in every order that its bounds allow (D-243).
//!
//! **What stands for what.** Up to five ranges on up to five nodes. A range is one Raft log with a
//! committed part, a tail that a new leader can cut, and for one setting a cut tail that a later
//! leader can bring back. The entries of a merge are decided by the functions of [`super`], and by
//! nothing else. So are the coordinator's steps, the answers to it, the abort records, a collector's
//! second proof and what a snapshot may replace. Elections, commits, a change of the voters, splits
//! and meta are modelled here, as SHARD.md §1, §5 and §7 have them.
//!
//! **Two kinds of steps.** *Progress* is what the system does by itself: elect, commit, ask, install,
//! collect, catch up, come back up. *Trouble* is what the setting's budget pays for: an office lost, a
//! replica that applies late, a node down for a time or for good or with its store lost, a snapshot from
//! before the last state of its range, a copy of a command, an operator's request. A wait's bound may pass at any moment, since no safety rests on it.
//!
//! **What is asked.** In every state, that no harm of the first half of [`Harm`] has happened. And
//! wherever no progress is left, which is called a *rest*, that every range has a leader, all its voters
//! and its place in meta, and that nothing is frozen or left over. From each state some progress leads
//! to a rest, so nothing goes round for ever.
//!
//! **A node that lost its store** gets every range back by a snapshot, through a placeholder that gives no
//! vote and answers for nothing (D-225). The snapshot can be older than a merge, whose entry then comes by
//! the log.
//!
//! **What bounds it.** The budget and the short lists of a [`Setting`]. Not in it: time, reads and
//! writes of keys, the holds and the installs that cross (D-220), quarantine
//! (D-035, D-212), and a leader that still acts after a new one was elected. What such a leader can do is
//! covered where it matters: its messages can come late, and its entries can come back.

use std::collections::VecDeque;
use std::fmt;

use super::*;

const NODES: usize = 5;
const RANGES: usize = 5;
const LOG: usize = 16;
/// More states than this and a setting is too large for a debug build.
const MOST: usize = 700_000;
const FORK: usize = 3;
const SEGMENTS: usize = 6;
const NONE: u8 = u8::MAX;

/// The ranges of the settings: K, L and R lie side by side, and N and O are born of splits.
const K: usize = 0;
const L: usize = 1;
const R: usize = 2;
const N: usize = 3;

static KEYS: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

fn key(at: u8) -> Bytes {
    Bytes::from_static(&KEYS[usize::from(at)..=usize::from(at)])
}

fn small(number: u64) -> u8 {
    u8::try_from(number).expect("the model's numbers are small")
}

fn bit(node: usize) -> u8 {
    1 << node
}

fn nodes(mask: u8) -> impl Iterator<Item = usize> {
    (0..NODES).filter(move |node| mask & bit(*node) != 0)
}

fn servers(mask: u8) -> Vec<ServerId> {
    nodes(mask).map(|node| ServerId(node as u64)).collect()
}

fn mask(servers: &[ServerId]) -> u8 {
    servers.iter().fold(0, |mask, server| mask | 1 << server.0)
}

fn majority(of: u8, have: u8) -> bool {
    (of & have).count_ones() * 2 > of.count_ones()
}

/// Whether `have` is enough to commit or to elect under a configuration, joint or plain.
fn quorum((old, new): (u8, u8), have: u8) -> bool {
    majority(old, have) && (new == 0 || majority(new, have))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Live,
    Merging {
        right: u8,
        generation: u8,
        begun: u8,
    },
    Frozen {
        into: u8,
        start: u8,
        begun: u8,
        index: u8,
    },
}

/// A [`RangeDescriptor`] in few bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Desc {
    range: u8,
    start: u8,
    end: u8,
    generation: u8,
    voters: u8,
    state: State,
}

impl Desc {
    fn real(self) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(self.range.into()),
            start: key(self.start),
            end: key(self.end),
            generation: self.generation.into(),
            voters: servers(self.voters),
            state: match self.state {
                State::Live => RangeState::Live,
                State::Merging {
                    right,
                    generation,
                    begun,
                } => RangeState::Merging {
                    right: right.into(),
                    right_generation: generation.into(),
                    begun: begun.into(),
                },
                State::Frozen {
                    into,
                    start,
                    begun,
                    index,
                } => RangeState::Subsumed {
                    into: into.into(),
                    into_start: key(start),
                    begun: begun.into(),
                    index: index.into(),
                },
            },
            since: 0,
        }
    }

    fn of(real: &RangeDescriptor) -> Self {
        Self {
            range: small(real.range.get()),
            start: real.start[0],
            end: real.end[0],
            generation: small(real.generation),
            voters: mask(&real.voters),
            state: match &real.state {
                RangeState::Live => State::Live,
                RangeState::Merging {
                    right,
                    right_generation,
                    begun,
                } => State::Merging {
                    right: small(*right),
                    generation: small(*right_generation),
                    begun: small(*begun),
                },
                RangeState::Subsumed {
                    into,
                    into_start,
                    begun,
                    index,
                } => State::Frozen {
                    into: small(*into),
                    start: into_start[0],
                    begun: small(*begun),
                    index: small(*index),
                },
                other => panic!("the model has no state {other:?}"),
            },
        }
    }
}

/// Up to three abort records: L's id, its start key and `h`.
type Records = [Option<(u8, u8, u8)>; 3];

fn real_records(records: &Records) -> Vec<AbortRecord> {
    let real = |(left, start, begun): (u8, u8, u8)| AbortRecord {
        left: left.into(),
        left_start: key(start),
        begun: begun.into(),
    };
    records.iter().flatten().copied().map(real).collect()
}

fn records_of(real: &[AbortRecord]) -> Records {
    assert!(
        real.len() <= 3,
        "more abort records than the model has room for"
    );
    let mut records = [None; 3];
    for (place, record) in records.iter_mut().zip(real) {
        *place = Some((
            small(record.left),
            record.left_start[0],
            small(record.begun),
        ));
    }
    records
}

/// What every replica of a range has at one index of its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Shared {
    desc: Desc,
    records: Records,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    /// The first entry of a leader's term.
    Office,
    Begin {
        right: u8,
        generation: u8,
        boundary: u8,
        voters: u8,
    },
    Subsume {
        into: u8,
        start: u8,
        begun: u8,
        generation: u8,
        voters: u8,
    },
    Merge {
        right: Desc,
        begun: u8,
        index: u8,
    },
    Abort {
        right: u8,
        begun: u8,
    },
    Unfreeze {
        from: u8,
        begun: u8,
        index: u8,
    },
    Split {
        key: u8,
        right: u8,
    },
    Joint {
        old: u8,
        new: u8,
    },
    Final {
        voters: u8,
    },
}

impl Entry {
    fn subsume(real: &Subsume) -> Self {
        Self::Subsume {
            into: small(real.into),
            start: real.into_start[0],
            begun: small(real.begun),
            generation: small(real.right_generation),
            voters: mask(&real.voters),
        }
    }

    fn unfreeze(real: &Unfreeze) -> Self {
        Self::Unfreeze {
            from: small(real.from),
            begun: small(real.begun),
            index: small(real.index),
        }
    }

    fn code(self, out: &mut Vec<u8>) {
        match self {
            Self::Office => out.push(1),
            Self::Begin {
                right,
                generation,
                boundary,
                voters,
            } => {
                out.extend([2, right, generation, boundary, voters]);
            }
            Self::Subsume {
                into,
                start,
                begun,
                generation,
                voters,
            } => {
                out.extend([3, into, start, begun, generation, voters]);
            }
            Self::Merge {
                right,
                begun,
                index,
            } => {
                out.extend([
                    4,
                    right.range,
                    right.generation,
                    right.voters,
                    right.end,
                    begun,
                    index,
                ]);
            }
            Self::Abort { right, begun } => out.extend([5, right, begun]),
            Self::Unfreeze { from, begun, index } => out.extend([6, from, begun, index]),
            Self::Split { key, right } => out.extend([7, key, right]),
            Self::Joint { old, new } => out.extend([8, old, new]),
            Self::Final { voters } => out.extend([9, voters]),
        }
    }
}

/// A [`Coordinator`] in few bytes. `begun` is zero where there is none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Coord {
    begun: u8,
    asked: bool,
    index: u8,
    goes_on: bool,
    refused: bool,
    merge: bool,
    abort: bool,
    /// A [`Question`] on its way: what the leader of R has seen, which node that was, and in which office. It
    /// is in that node's memory. The coordinator knows nothing of it.
    frozen: Option<bool>,
    changing: Option<bool>,
    by: u8,
    office: u8,
}

impl Coord {
    /// Whether R's leader has begun to look.
    fn looked(&self) -> bool {
        self.frozen.is_some() || self.changing.is_some()
    }

    fn forget_looks(&mut self) {
        self.frozen = None;
        self.changing = None;
    }
}

#[derive(Clone, Copy, Debug)]
struct Group {
    born: bool,
    /// Another range has taken this one in.
    ended: bool,
    log: [Entry; LOG],
    len: u8,
    committed: u8,
    /// The shared state after each committed entry. The place 0 holds what the range starts with.
    at: [Shared; LOG + 1],
    /// A tail that an election cut, and that a later one can bring back until an entry commits.
    fork: [Entry; FORK],
    fork_len: u8,
    leader: u8,
    /// How many leaders the range had before this one. It stands for the term.
    office: u8,
    /// The index of the leader's first entry.
    first: u8,
    /// The voters that the leader is catching up for, or zero.
    change: u8,
    coord: Coord,
    /// Under the run without [`Rule::AskAgain`]: this leader has asked.
    asked: bool,
}

impl Group {
    fn push(&mut self, entry: Entry) {
        assert!(usize::from(self.len) < LOG, "the model's log is too short");
        self.log[usize::from(self.len)] = entry;
        self.len += 1;
    }

    fn entry(&self, index: u8) -> Entry {
        self.log[usize::from(index) - 1]
    }

    fn now(&self) -> Shared {
        self.at[usize::from(self.committed)]
    }

    /// The configuration at an index: the latest at or below it.
    fn config(&self, index: u8) -> (u8, u8) {
        for index in (1..=index).rev() {
            match self.entry(index) {
                Entry::Joint { old, new } => return (old, new),
                Entry::Final { voters } => return (voters, 0),
                _ => {}
            }
        }
        (self.at[0].desc.voters, 0)
    }

    /// Whether a change is in flight, as the core says it (`Raft::changing`): from its acceptance until
    /// the last entry of it has committed.
    fn changing(&self) -> bool {
        let changes = |entry: &Entry| matches!(entry, Entry::Joint { .. } | Entry::Final { .. });
        self.change != 0 || self.config(self.len).1 != 0 || self.tail().iter().any(changes)
    }

    fn tail(&self) -> &[Entry] {
        &self.log[usize::from(self.committed)..usize::from(self.len)]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Absent,
    /// It has no data and waits for a snapshot.
    Placeholder,
    /// It applies each entry as it commits.
    Eager,
    /// It has the log and votes, and applies later.
    Slow,
    /// Its leader has compacted what it lacks, so only a snapshot brings it on.
    Behind,
    /// It cannot apply a `Merge`, and waits for a snapshot of L.
    Stalled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Replica {
    kind: Kind,
    applied: u8,
}

const ABSENT: Replica = Replica {
    kind: Kind::Absent,
    applied: 0,
};

/// What can go wrong. The first half is asked in every state, the second at every rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Harm {
    /// A merge of ranges with different voters.
    DifferentVoters,
    /// A node merged without all the writes that R committed below `f`.
    LostWrites,
    /// R's generation is not below the merged range's when they merge.
    GenerationNotAbove,
    /// Or R comes up to it afterwards, by an entry that was still in its log.
    GenerationCaughtUp,
    /// R was unfrozen before an abort of the attempt had taken effect.
    UnfrozenBeforeAbort,
    /// R and the merged range both own R's keys.
    TwoOwners,
    /// Two replicas with data on one node share a key.
    TwoOnOneNode,
    /// A voter of a range that lives has deleted its replica.
    VoterDeleted,
    /// A voter on a node that lost no data cannot apply a `Merge`.
    NeedlessStall,
    /// A split finds a replica in the place of its right half (D-214). That does no harm by itself. D-225
    /// says that no node comes to it, and asks whether a merge changes that.
    SplitFindsHalf,
    FrozenForGood,
    MergingForGood,
    NoLeader,
    /// A voter never gets its range.
    NeverInstalled,
    LeftOver,
    MoveNeverEnds,
    /// Meta names a range that does not own the key, or an older state of it.
    WrongInMeta,
}

const HARMS: [Harm; 17] = [
    Harm::DifferentVoters,
    Harm::LostWrites,
    Harm::GenerationNotAbove,
    Harm::GenerationCaughtUp,
    Harm::UnfrozenBeforeAbort,
    Harm::TwoOwners,
    Harm::TwoOnOneNode,
    Harm::VoterDeleted,
    Harm::NeedlessStall,
    Harm::SplitFindsHalf,
    Harm::FrozenForGood,
    Harm::MergingForGood,
    Harm::NoLeader,
    Harm::NeverInstalled,
    Harm::LeftOver,
    Harm::MoveNeverEnds,
    Harm::WrongInMeta,
];

/// How much trouble is left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Budget {
    /// Offices lost, by range.
    offices: [u8; RANGES],
    slow: u8,
    down: u8,
    lost: u8,
    copies: u8,
    requests: u8,
    splits: u8,
    changes: u8,
    /// Snapshots from before the last state of their range.
    old: u8,
    /// Nodes that go down and never come back.
    dead: u8,
}

impl fmt::Display for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let offices = "KLRNO".chars().zip(self.offices);
        let offices = offices.map(|(range, count)| (count, format!("offices of {range}")));
        let rest = [
            (self.slow, "late"),
            (self.down, "down"),
            (self.lost, "stores lost"),
            (self.copies, "copies"),
            (self.requests, "requests"),
            (self.splits, "splits"),
            (self.changes, "changes"),
            (self.old, "old snapshots"),
            (self.dead, "dead"),
        ];
        let rest = rest.map(|(count, name)| (count, name.to_owned()));
        let some: Vec<String> = offices
            .chain(rest)
            .filter(|(count, _)| *count > 0)
            .map(|(count, name)| format!("{count} {name}"))
            .collect();
        f.write_str(&some.join(", "))
    }
}

#[derive(Clone, Copy, Debug)]
struct World {
    groups: [Group; RANGES],
    replicas: [[Replica; RANGES]; NODES],
    up: u8,
    /// The nodes that lost their store once.
    lost: u8,
    /// The nodes that never come back.
    dead: u8,
    /// Below which generation a node takes no state of a range it has removed; all ones: none at all
    /// (D-211). Only an old snapshot can come from below.
    marks: [[u8; RANGES]; NODES],
    /// For each piece of the keys, the range that meta names and its generation.
    meta: [(u8, u8); SEGMENTS],
    left: Budget,
    harms: u32,
}

/// One step, by the names of the ranges and nodes that take part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The node leads the range, whose log keeps so many entries; the flag says of the cut tail.
    Elect(usize, usize, u8, bool),
    /// The range commits up to this index.
    Commit(usize, u8),
    /// The range's leader appends the joint entry.
    Joint(usize),
    Tell(usize),
    CatchUp(usize, usize),
    Install(usize, usize),
    /// The node deletes its replica of the first range on the word of the second's leader.
    Collect(usize, usize, usize),
    /// The coordinator sends `Subsume`; the flag says whether R's leader takes it.
    Send(usize, bool),
    LookFreeze(usize),
    LookChange(usize),
    Answer(usize),
    Propose(usize),
    GiveUp(usize),
    Unfreeze(usize),
    /// A frozen range's leader asks for the abort record.
    Ask(usize),
    /// The node is back. The mask says which of its replicas need a snapshot; all ones: all of them,
    /// since its store is lost.
    Up(usize, u8),
    /// Under [`Setting::restless`] alone.
    Stir,
    // Trouble.
    Request(usize, usize),
    CopyBegin(usize),
    CopySubsume(usize, u8),
    Split(usize, u8),
    Change(usize, u8),
    Lose(usize),
    Slow(usize, usize),
    Down(usize),
    Die(usize),
    /// The node takes a snapshot of the range as it was at this index.
    Old(usize, usize, u8),
}

/// What a run may do beyond the budget: the operator's requests by name.
#[derive(Clone, Copy, Debug)]
struct Setting {
    name: &'static str,
    start: World,
    merges: &'static [(usize, usize)],
    splits: &'static [(usize, u8)],
    changes: &'static [(usize, u8)],
    /// The replicas that may apply late, by range and mask of nodes.
    slow: &'static [(usize, u8)],
    /// The nodes that may go down, and those that may do so for good.
    down: u8,
    dead: u8,
    /// Whether a tail that an election cut can come back.
    forks: bool,
    /// For the test of the search: something goes to and fro by itself and never rests.
    restless: bool,
}

/// A range as a setting begins: which one, its span, its generation, its voters and its leader.
type Start = (usize, (u8, u8), u8, u8, usize);

struct Model {
    rules: Rules,
    setting: Setting,
}

impl World {
    /// Ranges with a leader that has applied its first entry.
    fn new(ranges: &[Start], left: Budget) -> Self {
        let desc = Desc {
            range: 0,
            start: 0,
            end: 0,
            generation: 0,
            voters: 0,
            state: State::Live,
        };
        let nothing = Shared {
            desc,
            records: [None; 3],
        };
        let mut world = Self {
            groups: [Group {
                born: false,
                ended: false,
                log: [Entry::Office; LOG],
                len: 0,
                committed: 0,
                at: [nothing; LOG + 1],
                fork: [Entry::Office; FORK],
                fork_len: 0,
                leader: NONE,
                office: 0,
                first: 0,
                change: 0,
                coord: Coord::default(),
                asked: false,
            }; RANGES],
            replicas: [[ABSENT; RANGES]; NODES],
            up: bit(NODES) - 1,
            lost: 0,
            dead: 0,
            marks: [[0; RANGES]; NODES],
            meta: [(NONE, 0); SEGMENTS],
            left,
            harms: 0,
        };
        for &(range, (start, end), generation, voters, leader) in ranges {
            let desc = Desc {
                range: range as u8,
                start,
                end,
                generation,
                voters,
                state: State::Live,
            };
            let group = &mut world.groups[range];
            group.born = true;
            group.at[0].desc = desc;
            group.at[1].desc = desc;
            group.push(Entry::Office);
            group.committed = 1;
            group.first = 1;
            group.leader = leader as u8;
            for node in nodes(voters) {
                world.replicas[node][range] = Replica {
                    kind: Kind::Eager,
                    applied: 1,
                };
            }
            for piece in start..end {
                world.meta[usize::from(piece)] = (range as u8, generation);
            }
        }
        world
    }

    fn harm(&mut self, harm: Harm) {
        self.harms |= 1 << harm as u8;
    }

    /// The nodes that run and whose replica of the range is of one of these kinds.
    fn with(&self, range: usize, kinds: &[Kind]) -> u8 {
        nodes(self.up)
            .filter(|node| kinds.contains(&self.replicas[*node][range].kind))
            .fold(0, |mask, node| mask | bit(node))
    }

    fn state_on(&self, node: usize, range: usize) -> Shared {
        self.groups[range].at[usize::from(self.replicas[node][range].applied)]
    }

    /// The range's leader, and the state that it has applied.
    fn led(&self, range: usize) -> Option<(usize, Shared)> {
        let leader = self.groups[range].leader;
        (leader != NONE).then(|| {
            (
                usize::from(leader),
                self.state_on(usize::from(leader), range),
            )
        })
    }

    /// The index of the range's last merge, as its leader has it. The merge's batch keeps it in the
    /// range's table, so a replica has it by what it has applied, and by a snapshot too (D-208, point 6).
    /// While there is no leader it is the range's own.
    fn merged(&self, range: usize) -> Option<u64> {
        let group = &self.groups[range];
        let applied = self.led(range).map_or(group.committed, |(leader, _)| {
            self.replicas[leader][range].applied
        });
        let ends = |index: u8| group.at[usize::from(index)].desc.end;
        let last = (1..=applied).rfind(|index| ends(*index) > ends(index - 1));
        last.map(u64::from)
    }

    /// Whether the range's leader has applied an entry of its own term.
    fn own_term(&self, range: usize) -> bool {
        let group = &self.groups[range];
        group.leader != NONE
            && self.replicas[usize::from(group.leader)][range].applied >= group.first
    }

    fn held(&self, node: usize) -> Vec<Held> {
        (0..RANGES)
            .filter(|range| self.replicas[node][*range].kind != Kind::Absent)
            .map(|range| {
                let replica = self.replicas[node][range];
                let initialised = replica.kind != Kind::Placeholder;
                Held {
                    descriptor: self.state_on(node, range).desc.real(),
                    initialised,
                    applied: replica.applied.into(),
                }
            })
            .collect()
    }

    /// The range's leader has lost its office, and what goes with that:
    ///
    /// - The change that it was catching up for. The core keeps it for one term (`Change` in
    ///   `ananke_raft::core`, D-032), and a later leader starts with none.
    /// - Its coordinator, which a node drops with the office ([`Coordinator`]), and with it the question that
    ///   this one had on its way. An answer that still came would do no harm: it says what stays true of R
    ///   for as long as R is frozen, and a later coordinator asks for itself.
    /// - Without [`Rule::AskAgain`], that it has asked: its ticks count from when it took office.
    ///
    /// A [`Question`] that came to it does not go. It stays in the node's memory, and only
    /// [`Rule::LooksInOneTerm`] says what becomes of it.
    fn unseat(&mut self, range: usize) {
        let group = &mut self.groups[range];
        // Nobody else knows of a server that only this leader was catching up.
        let (old, new) = group.config(group.len);
        for node in nodes(group.change & !(old | new)) {
            let replica = &mut self.replicas[node][range];
            if replica.kind == Kind::Eager {
                replica.kind = Kind::Slow;
            }
        }
        group.leader = NONE;
        group.change = 0;
        group.coord = Coord::default();
        group.asked = false;
    }

    /// The range that a question of L's coordinator is about, where one is on its way.
    fn asked_range(&self, left: usize) -> Option<usize> {
        let group = &self.groups[left];
        match group.at[usize::from(group.coord.begun)].desc.state {
            State::Merging { right, .. } if group.coord.looked() => Some(usize::from(right)),
            _ => None,
        }
    }

    /// The node has no memory any more of its replica of this range, and so of no question about it.
    fn forgets(&mut self, node: usize, range: usize) {
        for left in 0..RANGES {
            if self.asked_range(left) == Some(range)
                && usize::from(self.groups[left].coord.by) == node
            {
                self.groups[left].coord.forget_looks();
            }
        }
    }

    /// The node's replica ends. `mark` is what it takes back from now on: [`NONE`] is nothing.
    fn drop_replica(&mut self, node: usize, range: usize, mark: u8) {
        self.replicas[node][range] = ABSENT;
        self.marks[node][range] = mark;
        self.forgets(node, range);
        if usize::from(self.groups[range].leader) == node {
            self.unseat(range);
        }
        if self
            .replicas
            .iter()
            .all(|held| held[range].kind == Kind::Absent)
        {
            let group = &mut self.groups[range];
            group.len = group.committed;
            group.fork_len = 0;
            group.change = 0;
        }
    }

    /// What a leader does by itself after a commit or at its start: it finishes a change whose joint
    /// entry has committed, and it steps down once a configuration without it has.
    fn settle(&mut self, range: usize) {
        let group = &mut self.groups[range];
        if group.leader == NONE {
            return;
        }
        for index in (1..=group.len).rev() {
            match group.entry(index) {
                Entry::Joint { new, .. } => {
                    if index <= group.committed {
                        group.push(Entry::Final { voters: new });
                    }
                    return;
                }
                Entry::Final { voters } => {
                    if index <= group.committed && voters & bit(usize::from(group.leader)) == 0 {
                        self.unseat(range);
                    }
                    return;
                }
                _ => {}
            }
        }
    }

    /// Whether the attempt `begun` of the range has ended in an abort.
    fn aborted(&self, range: usize, begun: u8) -> bool {
        let group = &self.groups[range];
        let states = &group.at[..=usize::from(group.committed)];
        states.windows(2).any(|pair| {
            matches!(pair[0].desc.state, State::Merging { begun: h, .. } if h == begun)
                && pair[1].desc.state == State::Live
                && pair[1].desc.end == pair[0].desc.end
        })
    }

    /// Commits the range's next entry: what it does is decided once for all replicas, and those
    /// that keep up apply it.
    fn commit_one(&mut self, range: usize, rules: Rules) {
        let group = self.groups[range];
        let index = group.committed + 1;
        let before = group.now();
        let (old, new) = group.config(index);
        let at = Configuration {
            new_voters: (new != 0).then(|| servers(new)),
            ..Configuration::of(&servers(old))
        };
        let left = before.desc.real();
        let mut after = before;
        let mut take = |desc: Option<RangeDescriptor>| {
            if let Some(desc) = desc {
                after.desc = Desc::of(&desc);
            }
        };
        match group.entry(index) {
            Entry::Office | Entry::Joint { .. } => {}
            Entry::Begin {
                right,
                generation,
                boundary,
                voters,
            } => {
                let entry = MergeBegin {
                    right: right.into(),
                    right_generation: generation.into(),
                    boundary: key(boundary),
                    voters: servers(voters),
                };
                take(begin(&left, &at, &entry, index.into(), rules));
            }
            Entry::Subsume {
                into,
                start,
                begun,
                generation,
                voters,
            } => {
                let entry = Subsume {
                    into: into.into(),
                    into_start: key(start),
                    begun: begun.into(),
                    right_generation: generation.into(),
                    voters: servers(voters),
                };
                take(subsume(&left, &at, &entry, index.into(), rules));
            }
            Entry::Merge {
                right,
                begun,
                index: f,
            } => {
                let entry = Merge {
                    right: right.real(),
                    begun: begun.into(),
                    right_index: f.into(),
                };
                match merge(&left, &at, &entry, rules) {
                    MergeEffect::Nothing => {}
                    MergeEffect::Aborts(desc, record) => {
                        take(Some(desc));
                        after.records = records_after_merge_of(&before.records, &[record]);
                    }
                    MergeEffect::Merges(desc) => {
                        take(Some(desc));
                        let taken = self.groups[usize::from(right.range)];
                        let now = taken.now().desc;
                        if now.state != right.state {
                            self.harm(Harm::TwoOwners);
                        }
                        if now.voters != old {
                            self.harm(Harm::DifferentVoters);
                        }
                        if after.desc.generation <= now.generation {
                            self.harm(Harm::GenerationNotAbove);
                        }
                        let theirs = real_records(&taken.at[usize::from(f)].records);
                        let ours = real_records(&before.records);
                        after.records = records_of(&records_after_merge(&ours, &theirs, rules));
                        self.groups[usize::from(right.range)].ended = true;
                    }
                }
            }
            Entry::Abort { right, begun } => {
                let entry = MergeAbort {
                    right: right.into(),
                    begun: begun.into(),
                };
                if let Some((desc, record)) = abort(&left, &entry) {
                    take(Some(desc));
                    after.records = records_after_merge_of(&before.records, &[record]);
                }
            }
            Entry::Unfreeze { from, begun, index } => {
                let entry = Unfreeze {
                    from: from.into(),
                    begun: begun.into(),
                    index: index.into(),
                };
                let desc = unfreeze(&left, &entry);
                if desc.is_some() {
                    if group.ended {
                        self.harm(Harm::TwoOwners);
                    }
                    if !self.aborted(usize::from(from), begun) {
                        self.harm(Harm::UnfrozenBeforeAbort);
                    }
                }
                take(desc);
            }
            Entry::Split { key: cut, right } => {
                let desc = before.desc;
                if desc.state == State::Live && desc.start < cut && cut < desc.end && new == 0 {
                    let generation = desc.generation + 1;
                    let (ours, theirs) =
                        records_after_split(&real_records(&before.records), &key(cut), rules);
                    after.desc = Desc {
                        end: cut,
                        generation,
                        ..desc
                    };
                    after.records = records_of(&ours);
                    let half = &mut self.groups[usize::from(right)];
                    half.born = true;
                    half.at[0] = Shared {
                        desc: Desc {
                            range: right,
                            start: cut,
                            generation,
                            ..desc
                        },
                        records: records_of(&theirs),
                    };
                }
            }
            Entry::Final { voters } => {
                after.desc.voters = voters;
                after.desc.generation += 1;
                if group.ended {
                    let owner = self.owner(before.desc.start);
                    if owner.is_some_and(|owner| owner.generation <= after.desc.generation) {
                        self.harm(Harm::GenerationCaughtUp);
                    }
                }
            }
        }
        let group = &mut self.groups[range];
        group.at[usize::from(index)] = after;
        group.committed = index;
        group.fork_len = 0;
        for node in nodes(self.up) {
            if self.replicas[node][range].kind == Kind::Eager {
                self.apply_on(node, range, rules);
            }
        }
    }

    /// The live range that owns a piece of the keys, by the latest state of each.
    fn owner(&self, piece: u8) -> Option<Desc> {
        let live = |group: &&Group| group.born && !group.ended;
        let mut spans = self
            .groups
            .iter()
            .filter(live)
            .map(|group| group.now().desc);
        spans.find(|desc| desc.start <= piece && piece < desc.end)
    }

    /// The node's replica applies its next entry, which has committed.
    fn apply_on(&mut self, node: usize, range: usize, rules: Rules) {
        let group = self.groups[range];
        let index = self.replicas[node][range].applied + 1;
        let before = group.at[usize::from(index) - 1].desc;
        let after = group.at[usize::from(index)].desc;
        match group.entry(index) {
            Entry::Merge {
                right,
                begun,
                index: f,
            } if after.end != before.end => {
                let entry = Merge {
                    right: right.real(),
                    begun: begun.into(),
                    right_index: f.into(),
                };
                let taken = usize::from(right.range);
                let held = self.held(node);
                let here = held
                    .iter()
                    .find(|held| held.descriptor.range == entry.right.range);
                if !right_is_here(here, &entry, rules) {
                    self.replicas[node][range].kind = Kind::Stalled;
                    if usize::from(group.leader) == node {
                        self.unseat(range);
                    }
                    // One that a change is still catching up costs a snapshot and nothing else.
                    let (old, new) = group.config(group.len);
                    if self.lost & bit(node) == 0 && (old | new) & bit(node) != 0 {
                        self.harm(Harm::NeedlessStall);
                    }
                    return;
                }
                if !here.is_some_and(|held| held.initialised && held.applied >= entry.right_index) {
                    self.harm(Harm::LostWrites);
                }
                self.drop_replica(node, taken, NONE);
            }
            Entry::Split { right, .. } if after.end != before.end => {
                let half = usize::from(right);
                let born = self.groups[half].at[0].desc;
                let has = self.replicas[node][half].kind;
                let free = (0..RANGES).all(|other| {
                    let desc = self.state_on(node, other).desc;
                    other == range
                        || matches!(
                            self.replicas[node][other].kind,
                            Kind::Absent | Kind::Placeholder
                        )
                        || desc.end <= born.start
                        || born.end <= desc.start
                });
                let free = free && matches!(has, Kind::Absent | Kind::Placeholder);
                if !free {
                    self.harm(Harm::SplitFindsHalf);
                }
                if free && born.voters & bit(node) != 0 {
                    let kind = if self.groups[half].committed == 0 {
                        Kind::Eager
                    } else {
                        Kind::Slow
                    };
                    self.replicas[node][half] = Replica { kind, applied: 0 };
                }
            }
            _ => {}
        }
        let replica = &mut self.replicas[node][range];
        replica.applied = index;
        // Nobody tells a node that has left the configuration of what comes next.
        let leaves =
            matches!(group.entry(index), Entry::Final { voters } if voters & bit(node) == 0);
        if leaves {
            replica.kind = Kind::Slow;
        }
        self.check_node(node);
    }

    fn check_node(&mut self, node: usize) {
        let spans: Vec<Desc> = (0..RANGES)
            .filter(|range| {
                !matches!(
                    self.replicas[node][*range].kind,
                    Kind::Absent | Kind::Placeholder
                )
            })
            .map(|range| self.state_on(node, range).desc)
            .collect();
        for (place, one) in spans.iter().enumerate() {
            if spans[..place]
                .iter()
                .any(|two| one.start < two.end && two.start < one.end)
            {
                self.harm(Harm::TwoOnOneNode);
            }
        }
    }

    /// Everything that the system does by itself from here.
    fn progress(&self, model: &Model, out: &mut Vec<(Step, World)>) {
        for range in 0..RANGES {
            let group = &self.groups[range];
            if !group.born
                || self
                    .replicas
                    .iter()
                    .all(|held| held[range].kind == Kind::Absent)
            {
                continue;
            }
            self.elections(range, model, out);
            self.commits(range, model, out);
            self.moves(range, model, out);
            self.feeds(range, model, out);
            self.collections(range, model, out);
            self.asks(range, model, out);
            self.coordinates(range, model, out);
        }
        for node in nodes(!self.up & !self.dead) {
            self.returns(node, out);
        }
        if model.setting.restless {
            let mut world = *self;
            world.meta[0].1 ^= 1;
            out.push((Step::Stir, world));
        }
    }

    fn elections(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let group = &self.groups[range];
        if group.leader != NONE {
            return;
        }
        let votes = self.with(range, &[Kind::Eager, Kind::Slow, Kind::Behind]);
        let able = self.with(range, &[Kind::Eager, Kind::Slow]);
        let committed = usize::from(group.committed);
        let mut logs = Vec::new();
        for keep in group.committed..=group.len {
            let mut next = *group;
            next.len = keep;
            if model.setting.forks && keep < group.len {
                let cut = group.tail();
                assert!(cut.len() <= FORK, "a tail is longer than the model keeps");
                next.fork[..cut.len()].copy_from_slice(cut);
                next.fork_len = cut.len() as u8;
            }
            logs.push((false, next));
        }
        for take in 1..=usize::from(group.fork_len) {
            let mut next = *group;
            next.log[committed..committed + take].copy_from_slice(&group.fork[..take]);
            next.len = (committed + take) as u8;
            next.fork_len = 0;
            logs.push((true, next));
        }
        for (back, next) in logs {
            let config = next.config(next.len);
            if !quorum(config, votes) {
                continue;
            }
            for node in nodes(able & (config.0 | config.1)) {
                let mut world = *self;
                world.groups[range] = next;
                let group = &mut world.groups[range];
                group.leader = node as u8;
                group.office += 1;
                group.push(Entry::Office);
                group.first = group.len;
                world.settle(range);
                out.push((Step::Elect(range, node, next.len, back), world));
            }
        }
    }

    fn commits(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let group = &self.groups[range];
        let acks = self.with(range, &[Kind::Eager, Kind::Slow]);
        if group.leader == NONE || group.tail().is_empty() || !quorum(group.config(group.len), acks)
        {
            return;
        }
        // A leader commits no entry of an older term before one of its own.
        let upto = group.first.max(group.committed + 1);
        let mut world = *self;
        while world.groups[range].committed < upto {
            world.commit_one(range, model.rules);
        }
        world.settle(range);
        out.push((Step::Commit(range, upto), world));
    }

    /// A change goes on once its new voters have data, and meta hears of the range.
    fn moves(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let Some((leader, _)) = self.led(range) else {
            return;
        };
        let group = &self.groups[range];
        let (voters, _) = group.config(group.len);
        let merged = self.merged(range);
        let ready = nodes(self.with(range, &[Kind::Eager, Kind::Slow]))
            .filter(|node| {
                let applied = self.replicas[*node][range].applied;
                may_join(applied.into(), merged, model.rules)
            })
            .fold(0, |mask, node| mask | bit(node));
        if group.change != 0 && group.change & !voters & !ready == 0 {
            let mut world = *self;
            let group = &mut world.groups[range];
            group.push(Entry::Joint {
                old: voters,
                new: group.change,
            });
            group.change = 0;
            out.push((Step::Joint(range), world));
        }
        let desc = group.now().desc;
        let mut world = *self;
        for piece in desc.start..desc.end {
            let named = &mut world.meta[usize::from(piece)];
            if named.1 < desc.generation {
                *named = (range as u8, desc.generation);
            }
        }
        if self.replicas[leader][range].kind == Kind::Eager && world.meta != self.meta {
            out.push((Step::Tell(range), world));
        }
    }

    /// Replicas that lag get the log, or a snapshot of what the leader has.
    fn feeds(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let group = &self.groups[range];
        let (old, new) = group.config(group.len);
        for node in nodes(self.up & (old | new | group.change)) {
            if self.replicas[node][range].kind == Kind::Slow {
                let mut world = *self;
                world.replicas[node][range].kind = Kind::Eager;
                while world.replicas[node][range].kind == Kind::Eager
                    && world.replicas[node][range].applied < group.committed
                {
                    world.apply_on(node, range, model.rules);
                }
                out.push((Step::CatchUp(range, node), world));
            }
        }
        let Some((leader, _)) = self.led(range) else {
            return;
        };
        if self.replicas[leader][range].kind != Kind::Eager {
            return;
        }
        let incoming = group.now().desc.real();
        for node in nodes(self.up & (old | new | group.change)) {
            let kind = self.replicas[node][range].kind;
            if matches!(kind, Kind::Eager | Kind::Slow) {
                continue;
            }
            if let Ok(ended) = replaced(&incoming, &self.held(node), model.rules) {
                let mut world = *self;
                world.takes(node, range, group.committed, &ended);
                out.push((Step::Install(range, node), world));
            }
        }
    }

    /// A node asks whether its replica is still wanted, and deletes it on proof (SHARD.md §7, D-166).
    /// It may ask at any time, since no safety rests on its silence.
    fn collections(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let rules = model.rules;
        for node in nodes(self.up) {
            let replica = self.replicas[node][range];
            if matches!(replica.kind, Kind::Absent | Kind::Placeholder) {
                continue;
            }
            let own = self.state_on(node, range).desc;
            let group = &self.groups[range];
            let (old, new) = group.config(group.len);
            // A collector asks by its own start key. The leader of a frozen range asks by the keys that
            // `keys_to_ask` names, and by no other.
            let silent = group.leader == NONE || (old | new | group.change) & bit(node) == 0;
            let mut keys = vec![own.start];
            if !silent {
                keys.extend(keys_to_ask(&own.real(), rules).iter().map(|key| key[0]));
            }
            for other in 0..RANGES {
                let names = |key: &u8| usize::from(self.meta[usize::from(*key)].0) == other;
                let asked =
                    names(&own.start) && (silent || other == range) || keys[1..].iter().any(names);
                if !self.groups[other].born || (!asked && rules.hold(Rule::ProofCovers)) {
                    continue;
                }
                let Some((_, answer)) = self.led(other) else {
                    continue;
                };
                let asked = &self.groups[other];
                let (old, new) = asked.config(asked.len);
                let names = (old | new | asked.change) & bit(node) != 0;
                // The first proof, by the node's own range, always leaves the node out (D-166).
                let refuses = other == range || rules.hold(Rule::ProofLeavesNodeOut);
                if (names && refuses) || !self.own_term(other) {
                    continue;
                }
                let proof = if other == range {
                    answer.desc.voters & bit(node) == 0 && answer.desc.generation >= own.generation
                } else {
                    second_proof(
                        ServerId(node as u64),
                        &own.real(),
                        &answer.desc.real(),
                        &self.held(node),
                        rules,
                    )
                };
                if proof {
                    let mut world = *self;
                    let group = &self.groups[range];
                    let (old, new) = group.config(group.committed);
                    if !group.ended && (old | new) & bit(node) != 0 {
                        world.harm(Harm::VoterDeleted);
                    }
                    let mark = if other == range {
                        answer.desc.generation
                    } else {
                        NONE
                    };
                    world.drop_replica(node, range, mark);
                    out.push((Step::Collect(range, node, other), world));
                }
            }
        }
    }

    /// The leader of a frozen range looks for the abort record of the attempt.
    fn asks(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let rules = model.rules;
        let Some((_, state)) = self.led(range) else {
            return;
        };
        let group = &self.groups[range];
        if (group.asked && !rules.hold(Rule::AskAgain))
            || group.now().desc.state != state.desc.state
        {
            return;
        }
        let right = state.desc.real();
        let keys = keys_to_ask(&right, rules);
        let Some(start) = keys.first() else {
            return;
        };
        let holder = usize::from(self.meta[usize::from(start[0])].0);
        let kept = self.with(
            holder,
            &[Kind::Eager, Kind::Slow, Kind::Behind, Kind::Stalled],
        );
        let found = nodes(kept).find_map(|node| {
            unfreeze_on(
                &right,
                &real_records(&self.state_on(node, holder).records),
                rules,
            )
        });
        let entry = found.as_ref().map(Entry::unfreeze);
        let entry = entry.filter(|entry| !group.tail().contains(entry));
        if entry.is_none() && rules.hold(Rule::AskAgain) {
            return;
        }
        let mut world = *self;
        world.groups[range].asked = !rules.hold(Rule::AskAgain);
        if let Some(entry) = entry {
            world.groups[range].push(entry);
        }
        out.push((Step::Ask(range), world));
    }

    fn coordinates(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let rules = model.rules;
        let Some((leader, state)) = self.led(range) else {
            return;
        };
        let group = &self.groups[range];
        let left = state.desc.real();
        let mut coord = group.coord;
        if let State::Merging { begun, .. } = state.desc.state
            && coord.begun != begun
        {
            coord = Coord {
                begun,
                asked: begun < group.first,
                ..Coord::default()
            };
        }
        // The run without the rule sends `Subsume` for an entry that has not applied here.
        let early =
            group
                .tail()
                .iter()
                .zip(group.committed + 1..)
                .find_map(|(entry, h)| match entry {
                    Entry::Begin {
                        right,
                        generation,
                        voters,
                        ..
                    } if h >= group.first => {
                        let subsume = Entry::Subsume {
                            into: range as u8,
                            start: state.desc.start,
                            begun: h,
                            generation: *generation,
                            voters: *voters,
                        };
                        Some((usize::from(*right), subsume))
                    }
                    _ => None,
                });
        if let Some((right, entry)) = early
            && !rules.hold(Rule::SubsumeAfterBegin)
            && self.groups[right].leader != NONE
            && !self.groups[right].log[..usize::from(self.groups[right].len)].contains(&entry)
        {
            let mut world = *self;
            world.groups[right].push(entry);
            out.push((Step::Send(range, true), world));
        }
        if coord.begun == 0 {
            return;
        }
        let begun = self.groups[range].at[usize::from(coord.begun)].desc;
        let State::Merging {
            right, generation, ..
        } = begun.state
        else {
            return;
        };
        let right = usize::from(right);
        let attempt = begun.real();
        let found = coord.begun < group.first;
        let Some(fresh) = Coordinator::of(&attempt, found, 0, rules) else {
            return;
        };
        let frozen = self.groups[right].at[usize::from(coord.index)].desc;
        let coordinator = Coordinator {
            since: coord.asked.then_some(0),
            index: (coord.index != 0).then(|| coord.index.into()),
            frozen: coord.goes_on.then(|| {
                Desc {
                    generation,
                    ..frozen
                }
                .real()
            }),
            refused: coord.refused,
            merge_proposed: coord.merge,
            abort_proposed: coord.abort,
            ..fresh
        };
        let (old, new) = self.groups[right].config(self.groups[right].len);
        let applied: Vec<(ServerId, u64)> = nodes(self.up & (old | new | begun.voters))
            .filter(|node| {
                !matches!(
                    self.replicas[*node][right].kind,
                    Kind::Absent | Kind::Placeholder
                )
            })
            .map(|node| {
                (
                    ServerId(node as u64),
                    self.replicas[node][right].applied.into(),
                )
            })
            .collect();
        let records = real_records(&state.records);
        let mut view = View {
            left: &left,
            records: &records,
            own_term_applied: self.own_term(range),
            changing: group.changing(),
            applied: &applied,
            now: 0,
            bound: Some(1),
        };
        let mut done = Vec::new();
        for now in [0, 1] {
            view.now = now;
            let acts = coordinator.next(&view, rules);
            if !done.contains(&acts) {
                self.acts(range, right, &coord, &acts, leader, model, out);
                done.push(acts);
            }
        }
    }

    /// The coordinator carries out what [`Coordinator::next`] gave.
    #[allow(clippy::too_many_arguments)]
    fn acts(
        &self,
        range: usize,
        right: usize,
        coord: &Coord,
        acts: &[Act],
        leader: usize,
        model: &Model,
        out: &mut Vec<(Step, World)>,
    ) {
        let mut world = *self;
        world.groups[range].coord = *coord;
        let step = match acts.first() {
            None | Some(Act::AskApplied(_)) => return,
            Some(Act::Freeze(subsume)) => {
                self.sends(range, right, coord, subsume, out);
                self.looks(range, right, coord, leader, model, out);
                return;
            }
            Some(Act::Merge(merge)) => {
                world.groups[range].coord.merge = true;
                world.groups[range].push(Entry::Merge {
                    right: Desc::of(&merge.right),
                    begun: small(merge.begun),
                    index: small(merge.right_index),
                });
                Step::Propose(range)
            }
            Some(Act::Abort(abort)) => {
                world.groups[range].coord.abort = true;
                let entry = Entry::Abort {
                    right: small(abort.right),
                    begun: small(abort.begun),
                };
                world.groups[range].push(entry);
                Step::GiveUp(range)
            }
            Some(Act::Unfreeze(_)) => Step::Unfreeze(range),
        };
        if let Some(Act::Unfreeze(unfreeze)) = acts.last() {
            let entry = Entry::unfreeze(unfreeze);
            let frozen_at =
                |state: State| matches!(state, State::Frozen { index, .. } if index == coord.index);
            // Once it has committed a copy would apply as nothing, even if the leader applies late.
            let frozen = self
                .led(right)
                .is_some_and(|(_, state)| frozen_at(state.desc.state))
                && frozen_at(self.groups[right].now().desc.state);
            if frozen && !self.groups[right].tail().contains(&entry) {
                world.groups[right].push(entry);
            } else if step == Step::Unfreeze(range) {
                return;
            }
        }
        out.push((step, world));
    }

    /// `Subsume` goes to R's leader: once for the wait to begin, and wherever it would take effect.
    /// Two of one attempt are enough, with the copies.
    fn sends(
        &self,
        range: usize,
        right: usize,
        coord: &Coord,
        subsume: &Subsume,
        out: &mut Vec<(Step, World)>,
    ) {
        let entry = Entry::subsume(subsume);
        let group = &self.groups[right];
        let sent = &group.log[..usize::from(group.len)];
        let fits = matches!(self.led(right), Some((_, state))
            if state.desc.state == State::Live
                && u64::from(state.desc.generation) == subsume.right_generation);
        let taken = fits
            && !group.tail().contains(&entry)
            && sent.iter().filter(|other| **other == entry).count() < 2;
        if taken || !coord.asked {
            let mut world = *self;
            world.groups[range].coord = Coord {
                asked: true,
                ..*coord
            };
            if taken {
                world.groups[right].push(entry);
            }
            out.push((Step::Send(range, taken), world));
        }
    }

    /// R's leader takes the next look for the coordinator. Looks that can only end in "ask again" are
    /// left out: the state after them is the one before.
    fn looks(
        &self,
        range: usize,
        right: usize,
        coord: &Coord,
        leader: usize,
        model: &Model,
        out: &mut Vec<(Step, World)>,
    ) {
        let rules = model.rules;
        let Some((node, state)) = self.led(right) else {
            return;
        };
        // A node goes on with a question that came to it, or takes one that it knows nothing of.
        let term = Some(self.groups[right].office.into());
        let new = Question::new(
            range as u64,
            coord.begun.into(),
            self.groups[right].office.into(),
        );
        let old = Question {
            term: coord.office.into(),
            frozen: coord.frozen,
            changing: coord.changing,
            ..new
        };
        let goes_on =
            coord.looked() && usize::from(coord.by) == node && old.next(term, rules).is_some();
        let mut question = if goes_on { old } else { new };
        let Some(look) = question.next(term, rules) else {
            return;
        };
        let mut world = *self;
        world.groups[range].coord = Coord {
            asked: true,
            by: node as u8,
            office: small(question.term),
            ..*coord
        };
        let next = &mut world.groups[range].coord;
        let begun = self.groups[range].at[usize::from(coord.begun)].desc;
        let State::Merging { generation, .. } = begun.state else {
            return;
        };
        let as_named = state.desc.generation == generation
            && (state.desc.voters == begun.voters || !rules.hold(Rule::SameVoters));
        let frozen_at = match state.desc.state {
            State::Frozen {
                into, begun, index, ..
            } if (usize::from(into), begun) == (range, coord.begun) => index,
            _ => 0,
        };
        let first = question.frozen.is_none() && question.changing.is_none();
        let useful = match look {
            LookAt::Freeze => frozen_at != 0,
            LookAt::Change => !self.groups[right].changing(),
            LookAt::Descriptor => true,
        };
        // An R that is no longer as named ends the attempt, whatever the looks said.
        if (useful && look == LookAt::Descriptor) || (first && !as_named) {
            // A linearizable read waits until the leader has applied what had committed.
            let applied = self.replicas[usize::from(self.groups[right].leader)][right].applied;
            let read = self.own_term(right) && applied == self.groups[right].committed;
            if rules.hold(Rule::ConfirmedRead) && !read {
                return;
            }
            let shown = if rules.hold(Rule::ReadLast) || frozen_at == 0 {
                state.desc
            } else {
                self.groups[right].at[usize::from(frozen_at)].desc
            };
            let mut coordinator = Coordinator {
                begun: coord.begun.into(),
                right: right as u64,
                right_generation: generation.into(),
                since: None,
                index: None,
                frozen: None,
                refused: false,
                merge_proposed: false,
                abort_proposed: false,
            };
            let left = self.state_on(leader, range).desc.real();
            let Some(status) = question.answer((shown.real(), false), term, rules) else {
                return;
            };
            coordinator.heard(&status, &left, rules);
            next.forget_looks();
            next.index = coordinator.index.map_or(coord.index, small);
            next.goes_on = coordinator.frozen.is_some();
            next.refused = coordinator.refused;
            out.push((Step::Answer(range), world));
            return;
        }
        if !useful {
            return;
        }
        if look == LookAt::Freeze {
            question.saw_freeze(&state.desc.real());
        } else {
            question.saw_change(false);
        }
        next.frozen = question.frozen;
        next.changing = question.changing;
        let step = if look == LookAt::Freeze {
            Step::LookFreeze(range)
        } else {
            Step::LookChange(range)
        };
        out.push((step, world));
    }

    /// A node that was down comes back: each replica that lags gets the log or needs a snapshot, or the
    /// store is lost.
    fn returns(&self, node: usize, out: &mut Vec<(Step, World)>) {
        let mut base = *self;
        base.up |= bit(node);
        let mut lagging = 0;
        for range in 0..RANGES {
            let group = &self.groups[range];
            let (old, new) = group.config(group.len);
            let replica = &mut base.replicas[node][range];
            if replica.kind == Kind::Slow && (old | new) & bit(node) != 0 {
                if replica.applied < group.committed {
                    lagging |= 1 << range;
                } else {
                    replica.kind = Kind::Eager;
                }
            }
        }
        for behind in 0..1u8 << RANGES {
            if behind & !lagging != 0 {
                continue;
            }
            let mut world = base;
            for range in (0..RANGES).filter(|range| behind & (1 << range) != 0) {
                world.replicas[node][range].kind = Kind::Behind;
            }
            out.push((Step::Up(node, behind), world));
        }
        if self.left.lost > 0 {
            let mut world = base;
            world.left.lost -= 1;
            world.lost |= bit(node);
            for range in 0..RANGES {
                if world.replicas[node][range].kind != Kind::Absent {
                    world.replicas[node][range] = Replica {
                        kind: Kind::Placeholder,
                        applied: 0,
                    };
                }
            }
            out.push((Step::Up(node, u8::MAX), world));
        }
    }

    /// Everything that the budget still pays for.
    fn trouble(&self, model: &Model, out: &mut Vec<(Step, World)>) {
        let setting = &model.setting;
        let rules = model.rules;
        for &(left, right) in setting.merges {
            let (Some((_, one)), Some((_, two))) = (self.led(left), self.led(right)) else {
                continue;
            };
            let ours = (&one.desc.real(), self.groups[left].changing());
            // The model splits no range.
            let theirs = (&two.desc.real(), self.groups[right].changing(), false);
            if self.left.requests == 0 || self.begin_pending(left) {
                continue;
            }
            if let Ok(entry) = request(ours, theirs, Some(1), rules) {
                let mut world = *self;
                world.left.requests -= 1;
                world.groups[left].push(Entry::Begin {
                    right: small(entry.right),
                    generation: small(entry.right_generation),
                    boundary: entry.boundary[0],
                    voters: mask(&entry.voters),
                });
                out.push((Step::Request(left, right), world));
            }
        }
        for range in 0..RANGES {
            let group = &self.groups[range];
            if !group.born || group.leader == NONE {
                continue;
            }
            if self.left.copies > 0 {
                self.copies(range, out);
            }
            if self.left.offices[range] > 0 {
                let mut world = *self;
                world.left.offices[range] -= 1;
                world.unseat(range);
                out.push((Step::Lose(range), world));
            }
        }
        for &(range, cut) in setting.splits {
            let Some((_, state)) = self.led(range) else {
                continue;
            };
            let right = self
                .groups
                .iter()
                .rposition(|group| group.born)
                .map_or(0, |last| last + 1);
            let desc = state.desc;
            if self.left.splits == 0
                || right >= RANGES
                || !may_change(&desc.real(), self.begin_pending(range))
                || self.groups[range].changing()
                || !(desc.start < cut && cut < desc.end)
                || self.groups[range]
                    .tail()
                    .iter()
                    .any(|entry| matches!(entry, Entry::Split { .. }))
            {
                continue;
            }
            let mut world = *self;
            world.left.splits -= 1;
            world.groups[range].push(Entry::Split {
                key: cut,
                right: right as u8,
            });
            out.push((Step::Split(range, cut), world));
        }
        for &(range, target) in setting.changes {
            let Some((_, state)) = self.led(range) else {
                continue;
            };
            if self.left.changes == 0
                || !self.own_term(range)
                || self.groups[range].changing()
                || !may_change(&state.desc.real(), self.begin_pending(range))
                || target == state.desc.voters
            {
                continue;
            }
            let mut world = *self;
            world.left.changes -= 1;
            world.groups[range].change = target;
            out.push((Step::Change(range, target), world));
        }
        for &(range, mask) in setting.slow {
            for node in nodes(mask & self.up) {
                if self.left.slow > 0 && self.replicas[node][range].kind == Kind::Eager {
                    let mut world = *self;
                    world.left.slow -= 1;
                    world.replicas[node][range].kind = Kind::Slow;
                    out.push((Step::Slow(range, node), world));
                }
            }
        }
        for node in nodes(self.up) {
            if self.left.down > 0 && setting.down & bit(node) != 0 {
                let mut world = self.without(node);
                world.left.down -= 1;
                out.push((Step::Down(node), world));
            }
            if self.left.dead > 0 && setting.dead & bit(node) != 0 {
                let mut world = self.without(node);
                world.left.dead -= 1;
                world.dead |= bit(node);
                out.push((Step::Die(node), world));
            }
        }
        if self.left.old > 0 {
            for range in 0..RANGES {
                self.old_snapshots(range, model, out);
            }
        }
    }

    /// The same without a node that has gone down.
    fn without(&self, node: usize) -> Self {
        let mut world = *self;
        world.up &= !bit(node);
        for range in 0..RANGES {
            if world.replicas[node][range].kind == Kind::Eager {
                world.replicas[node][range].kind = Kind::Slow;
            }
            if usize::from(world.groups[range].leader) == node {
                world.unseat(range);
            }
            world.forgets(node, range);
        }
        world
    }

    /// A snapshot that was taken earlier comes in now: one that was on its way, or one that the leader
    /// kept. Then the log follows. [`World::feeds`] has the ones that are taken now.
    fn old_snapshots(&self, range: usize, model: &Model, out: &mut Vec<(Step, World)>) {
        let group = &self.groups[range];
        if !group.born {
            return;
        }
        let merged = self.merged(range);
        for index in 1..group.committed {
            let state = group.at[usize::from(index)];
            if state == group.at[usize::from(index) + 1] {
                continue;
            }
            let (old, new) = group.config(index);
            let mut to = old | new;
            if may_send(index.into(), merged, model.rules) {
                for later in index..=group.len {
                    let (old, new) = group.config(later);
                    to |= old | new;
                }
                to |= group.change;
            }
            for node in nodes(self.up & to) {
                let replica = self.replicas[node][range];
                let wants = match replica.kind {
                    Kind::Eager | Kind::Slow => false,
                    Kind::Absent | Kind::Placeholder => true,
                    Kind::Behind | Kind::Stalled => replica.applied < index,
                };
                let mark = self.marks[node][range];
                if !wants || mark == NONE || state.desc.generation < mark {
                    continue;
                }
                let held = self.held(node);
                if let Ok(ended) = replaced(&state.desc.real(), &held, model.rules) {
                    let mut world = *self;
                    world.left.old -= 1;
                    world.takes(node, range, index, &ended);
                    world.replicas[node][range].kind = Kind::Slow;
                    out.push((Step::Old(range, node, index), world));
                }
            }
        }
    }

    /// The node installs the range as it was at `index`, over the replicas that this ends.
    fn takes(&mut self, node: usize, range: usize, index: u8, ended: &[RangeId]) {
        for other in ended {
            self.drop_replica(node, usize::from(small(other.get())), NONE);
        }
        self.replicas[node][range] = Replica {
            kind: Kind::Eager,
            applied: index,
        };
        self.check_node(node);
    }

    fn begin_pending(&self, range: usize) -> bool {
        self.groups[range]
            .tail()
            .iter()
            .any(|entry| matches!(entry, Entry::Begin { .. }))
    }

    /// A command that comes a second time, or late: `MergeBegin`, and the `Subsume` of any attempt.
    fn copies(&self, range: usize, out: &mut Vec<(Step, World)>) {
        let group = &self.groups[range];
        let log = &group.log[..usize::from(group.len)];
        let begin = log
            .iter()
            .find(|entry| matches!(entry, Entry::Begin { .. }));
        if let Some(entry) = begin {
            let mut world = *self;
            world.left.copies -= 1;
            world.groups[range].push(*entry);
            out.push((Step::CopyBegin(range), world));
        }
        for index in 1..=group.committed {
            let desc = group.at[usize::from(index)].desc;
            let State::Merging {
                right,
                generation,
                begun,
            } = desc.state
            else {
                continue;
            };
            let right = usize::from(right);
            if begun != index || self.groups[right].leader == NONE {
                continue;
            }
            let mut world = *self;
            world.left.copies -= 1;
            world.groups[right].push(Entry::Subsume {
                into: range as u8,
                start: desc.start,
                begun,
                generation,
                voters: desc.voters,
            });
            out.push((Step::CopySubsume(range, begun), world));
        }
    }

    /// What is wrong in a state from which nothing moves any more. A placeholder that is left over is passed
    /// over: it has no start key to ask by, and nothing of the merge's ends it.
    fn at_rest(&mut self) {
        for range in 0..RANGES {
            let group = self.groups[range];
            let (old, new) = group.config(group.len);
            for node in nodes(!self.dead) {
                let kind = self.replicas[node][range].kind;
                let holds = !matches!(kind, Kind::Absent | Kind::Placeholder);
                if group.born && holds && (group.ended || (old | new) & bit(node) == 0) {
                    self.harm(Harm::LeftOver);
                }
                let voter = group.born && !group.ended && old & bit(node) != 0;
                if voter && kind != Kind::Eager {
                    self.harm(Harm::NeverInstalled);
                }
            }
            // Without a majority of its nodes a range owes nothing.
            if !group.born || group.ended || !quorum((old, new), !self.dead) {
                continue;
            }
            if group.leader == NONE {
                self.harm(Harm::NoLeader);
            }
            if group.changing() && group.change & self.dead == 0 {
                self.harm(Harm::MoveNeverEnds);
            }
            let desc = group.now().desc;
            match desc.state {
                State::Live => {}
                State::Merging { .. } => self.harm(Harm::MergingForGood),
                State::Frozen { .. } => self.harm(Harm::FrozenForGood),
            }
            for piece in desc.start..desc.end {
                if self.meta[usize::from(piece)] != (range as u8, desc.generation) {
                    self.harm(Harm::WrongInMeta);
                }
            }
        }
    }

    /// Every byte in which two states can differ. `at` is not among them: the logs give it. Nor is the count
    /// of the offices: of a question it matters only whether its office is still on, since none comes back.
    fn code(&self, out: &mut Vec<u8>) {
        out.clear();
        for (range, group) in self.groups.iter().enumerate() {
            if !group.born {
                out.push(0);
                continue;
            }
            let coord = &group.coord;
            let look = |seen: Option<bool>| seen.map_or(0, |seen| 1 + u8::from(seen));
            let flags = u8::from(group.ended)
                | u8::from(group.asked) << 1
                | u8::from(coord.asked) << 2
                | u8::from(coord.goes_on) << 3
                | u8::from(coord.refused) << 4
                | u8::from(coord.merge) << 5
                | u8::from(coord.abort) << 6;
            out.extend([
                group.len + 1,
                group.committed,
                group.fork_len,
                group.leader,
                group.first,
                group.change,
                flags,
                coord.begun,
                coord.index,
                look(coord.frozen) << 4 | look(coord.changing),
                self.asked_range(range).map_or(0, |right| {
                    let right = &self.groups[right];
                    let on = right.leader != NONE && right.office == coord.office;
                    (1 + coord.by) << 1 | u8::from(on)
                }),
            ]);
            for entry in &group.log[..usize::from(group.len)] {
                entry.code(out);
            }
            for entry in &group.fork[..usize::from(group.fork_len)] {
                entry.code(out);
            }
        }
        for held in &self.replicas {
            for replica in held {
                out.push((replica.kind as u8) << 4 | replica.applied);
            }
        }
        for (range, generation) in self.meta {
            out.push(range << 4 | generation);
        }
        let left = &self.left;
        out.extend([
            self.up,
            self.lost,
            self.dead,
            left.slow,
            left.down,
            left.lost,
            left.copies,
        ]);
        out.extend([
            left.requests,
            left.splits,
            left.changes,
            left.old,
            left.dead,
        ]);
        if left.old > 0 {
            out.extend(self.marks.iter().flatten());
        }
        out.extend(left.offices);
    }
}

/// An abort's record joins the ones that are there. An heir has no more than three in this model.
fn records_after_merge_of(records: &Records, more: &[AbortRecord]) -> Records {
    records_of(&records_after_merge(
        &real_records(records),
        more,
        Rules::ALL,
    ))
}

/// The states seen so far, whole and not as a digest: a table that needs no library in a debug build.
struct Seen {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    slots: Vec<u32>,
}

impl Seen {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            ends: vec![0],
            slots: vec![u32::MAX; 1 << 12],
        }
    }

    fn digest(code: &[u8]) -> u64 {
        let mut digest = code.len() as u64;
        for chunk in code.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            digest = (digest ^ u64::from_le_bytes(word)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            digest ^= digest >> 29;
        }
        digest
    }

    fn of(&self, number: u32) -> &[u8] {
        let number = number as usize;
        &self.bytes[self.ends[number]..self.ends[number + 1]]
    }

    fn slot(&self, code: &[u8]) -> usize {
        let last = self.slots.len() - 1;
        let mut slot = Self::digest(code) as usize & last;
        while self.slots[slot] != u32::MAX && self.of(self.slots[slot]) != code {
            slot = (slot + 1) & last;
        }
        slot
    }

    /// The state's number, and whether it is new.
    fn add(&mut self, code: &[u8]) -> (u32, bool) {
        let slot = self.slot(code);
        if self.slots[slot] != u32::MAX {
            return (self.slots[slot], false);
        }
        let number = (self.ends.len() - 1) as u32;
        self.slots[slot] = number;
        self.bytes.extend_from_slice(code);
        self.ends.push(self.bytes.len());
        if self.ends.len() * 2 > self.slots.len() {
            self.slots = vec![u32::MAX; self.slots.len() * 2];
            for number in 0..self.ends.len() as u32 - 1 {
                let slot = self.slot(self.of(number));
                self.slots[slot] = number;
            }
        }
        (number, true)
    }
}

/// What a run of the model came to.
struct Run {
    states: usize,
    rests: usize,
    /// The first state with a harm: its harms, and the steps to it.
    found: Option<(Vec<Harm>, Vec<Step>)>,
}

impl Setting {
    /// The same setting from the state after these steps, with `left` to spend from there. The steps are
    /// taken with every rule, so the state is one that the system can come to.
    fn after(mut self, way: &[Step], left: Budget) -> Self {
        let model = Model {
            rules: Rules::ALL,
            setting: self,
        };
        let mut world = self.start;
        world.left = Budget {
            offices: [9; RANGES],
            slow: 9,
            down: 9,
            lost: 9,
            copies: 9,
            requests: 9,
            splits: 9,
            changes: 9,
            old: 9,
            dead: 0,
        };
        for (place, step) in way.iter().enumerate() {
            let mut steps = Vec::new();
            world.progress(&model, &mut steps);
            world.trouble(&model, &mut steps);
            let known: Vec<Step> = steps.iter().map(|(step, _)| *step).collect();
            let next = steps.into_iter().find(|(other, _)| other == step);
            let name = self.name;
            let Some((_, next)) = next else {
                panic!("{name}: step {place}, {step:?}, is none of {known:?}");
            };
            assert_eq!(next.harms, 0, "{name}: step {place}, {step:?}, does harm");
            world = next;
        }
        world.left = left;
        self.start = world;
        self
    }
}

impl Model {
    /// Visits every state. With `wanted` it stops at the first state with that harm, by one of the
    /// shortest ways, and passes over the others. Without, it stops at any harm.
    fn run(&self, wanted: Option<Harm>) -> Run {
        let mut seen = Seen::new();
        let mut code = Vec::new();
        let mut came: Vec<(u32, Step)> = Vec::new();
        let mut onward: Vec<(u32, u32)> = Vec::new();
        let mut open = VecDeque::new();
        let mut rests = Vec::new();
        self.setting.start.code(&mut code);
        seen.add(&code);
        came.push((u32::MAX, Step::Tell(0)));
        open.push_back((0, self.setting.start));
        let bad = |harms: u32| wanted.map_or(harms != 0, |harm| harms & 1 << harm as u8 != 0);
        // The shortest way needs the oldest state first. The newest first keeps fewer of them.
        while let Some((number, mut world)) = if wanted.is_some() {
            open.pop_front()
        } else {
            open.pop_back()
        } {
            assert!(came.len() < MOST, "{}: too many states", self.setting.name);
            let mut steps = Vec::new();
            world.progress(self, &mut steps);
            let own = steps.len();
            if own == 0 {
                rests.push(number);
                world.at_rest();
            }
            if bad(world.harms) {
                let mut way = Vec::new();
                let mut at = number;
                while at != 0 {
                    way.push(came[at as usize].1);
                    at = came[at as usize].0;
                }
                way.reverse();
                let harms = HARMS
                    .into_iter()
                    .filter(|h| world.harms & 1 << *h as u8 != 0);
                let found = Some((harms.collect(), way));
                return Run {
                    states: came.len(),
                    rests: rests.len(),
                    found,
                };
            }
            world.harms = 0;
            world.trouble(self, &mut steps);
            for (place, (step, next)) in steps.into_iter().enumerate() {
                next.code(&mut code);
                // A harm belongs to the step that did it, so such a state is always looked at.
                code.extend(next.harms.to_le_bytes());
                let (other, new) = seen.add(&code);
                if place < own && wanted.is_none() {
                    onward.push((other, number));
                }
                if new {
                    came.push((number, step));
                    open.push_back((other, next));
                }
            }
        }
        if wanted.is_none() {
            let stuck = self.never_rests(came.len(), &rests, &mut onward);
            assert_eq!(
                stuck, None,
                "{}: progress goes round from a state",
                self.setting.name
            );
        }
        Run {
            states: came.len(),
            rests: rests.len(),
            found: None,
        }
    }

    /// A state from which progress leads to no rest.
    fn never_rests(&self, states: usize, rests: &[u32], onward: &mut [(u32, u32)]) -> Option<u32> {
        onward.sort_unstable();
        let mut reaches = vec![false; states];
        let mut open = rests.to_vec();
        while let Some(state) = open.pop() {
            if std::mem::replace(&mut reaches[state as usize], true) {
                continue;
            }
            let from = onward.partition_point(|edge| edge.0 < state);
            open.extend(
                onward[from..]
                    .iter()
                    .take_while(|edge| edge.0 == state)
                    .map(|edge| edge.1),
            );
        }
        reaches
            .iter()
            .position(|reached| !reached)
            .map(|state| state as u32)
    }
}

mod runs;

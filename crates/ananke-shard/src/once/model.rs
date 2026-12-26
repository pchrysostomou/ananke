//! A small model that runs the three rules of [`super`] against every order of events (D-NNN).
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
//! **What decides.** The server asks [`may_stand`] and the client asks [`counts`] and
//! [`Sends::all_went_to`], the functions that the code calls. [`Rules`] takes each of them out and
//! puts in what was there before.
//!
//! **What is asked.** In every state, that the write has not taken effect twice, and that a client
//! that was told "done" has its write in the range. A state with a harm is not followed further.
//!
//! **What bounds it.** The [`Budget`]: three sends, two elections, a log of four entries, and at
//! most one each of a compaction, a range given up and a restart. Not in it: time, a merge, a
//! second split, and a record trimmed for its size.

use std::collections::{HashMap, VecDeque};
use std::fmt;

use ananke_raft::apply::Outcome;

use super::*;

const NODES: usize = 3;
const LOG: usize = 4;
/// More states than this and a setting is too large for a debug build.
const MOST: usize = 3_000_000;

/// What a log entry is. It is stored as its term times four and this, and zero is no entry.
const WRITE: u8 = 1;
const OTHER: u8 = 2;
const SPLIT: u8 = 3;

/// The rules that a run has. Without one, the code before D-NNN decides in its place.
#[derive(Clone, Copy, Debug)]
struct Rules {
    /// The server's: the record before the span, and kept when the range is given up.
    record: bool,
    /// The client's: a refusal from the last target alone.
    attributed: bool,
    /// The client's: no new number while a send to another server is open.
    closed: bool,
    /// In place of `closed`, a write that was refused with a send open goes to the right half under
    /// its old number: the other way that was looked at, and not taken.
    old_number: bool,
}

const ALL: Rules = Rules {
    record: true,
    attributed: true,
    closed: true,
    old_number: false,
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
}

const QUIET: Budget = Budget {
    sends: 3,
    elections: 2,
    compactions: 1,
    given_up: 1,
    restarts: 0,
    others: 0,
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
}

impl Node {
    fn len(&self) -> usize {
        self.log.iter().take_while(|entry| **entry != 0).count()
    }

    fn last(&self) -> (u8, usize) {
        let len = self.len();
        (if len == 0 { 0 } else { self.log[len - 1] / 4 }, len)
    }

    /// What `Raft::term_at` answers.
    fn term_at(&self, index: u8) -> Option<Term> {
        (index >= self.snap && usize::from(index) <= self.len() && index > 0)
            .then(|| Term::from(self.log[usize::from(index) - 1] / 4))
    }

    fn has_split(&self) -> bool {
        self.log[..usize::from(self.applied)]
            .iter()
            .any(|entry| entry % 4 == SPLIT)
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
}

/// What a server says. A replica's refusal for its span, and one of a node without the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Says {
    NotLeader,
    Span,
    Unheld,
    Done,
}

const SAYS: [Says; 4] = [Says::NotLeader, Says::Span, Says::Unheld, Says::Done];

impl Says {
    fn reply(self) -> Reply {
        match self {
            Says::NotLeader => Reply::NotLeader { leader: None },
            Says::Span | Says::Unheld => Reply::RangeMismatch {
                descriptors: Vec::new(),
            },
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
    /// The right half's leader and the writes that took effect there, by number.
    right: Option<u8>,
    applied_right: [u8; LOG],
    /// Bit `number * 3 + server`: a request was sent. Number 0 names the left half, by which the
    /// client knows the range, and the others the right one.
    sent: u16,
    /// Bit `(number * 3 + server) * 4 + what`: an answer was sent.
    said: u64,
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
            Step::Other(at) => write!(f, "the other client's write is proposed by {}", name(at)),
            Step::Copy { from, to } => write!(f, "{}'s log reaches {}", name(from), name(to)),
            Step::Apply(at) => write!(f, "{} applies its next entry", name(at)),
            Step::Elect { who, with } => {
                write!(f, "{} is elected with {}'s vote", name(who), name(with))
            }
            Step::Compact(at) => write!(f, "{} drops its applied log", name(at)),
            Step::GiveUp(at) => write!(f, "{} gives the range up", name(at)),
            Step::Restart(at) => write!(f, "{} restarts", name(at)),
        }
    }
}

/// The harms, by what lets each happen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Harm {
    /// The write took effect under two numbers: what #327 is about.
    TwoNumbers,
    /// It took effect twice under one number: a second server had no record of it (#21).
    OneNumber,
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
            applied_right: [0; LOG],
            sent: 0,
            said: 0,
            client: Client::Waits,
            number: 0,
            range_right: false,
            target: first,
            under: (0, 0),
            left,
        };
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
        self.sent |= 1 << (self.slot() * 3 + to);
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

    fn says(&mut self, slot: u8, from: u8, says: Says) {
        self.said |= 1 << ((slot * 3 + from) * 4 + says as u8);
    }

    /// The effects of the client's write and of the other's on the key, in order: the committed
    /// entries before the split, and then the right half's.
    fn effects(&self) -> Vec<u8> {
        self.done
            .iter()
            .take_while(|entry| **entry != 0 && *entry % 4 != SPLIT)
            .map(|entry| if entry % 4 == WRITE { 10 } else { OTHER })
            .chain(self.applied_right.into_iter().filter(|entry| *entry != 0))
            .collect()
    }

    fn harm(&self) -> Option<Harm> {
        let numbers: Vec<u8> = self.effects().into_iter().filter(|e| *e >= 10).collect();
        match numbers.as_slice() {
            [] if self.client == Client::Done => Some(Harm::NotThere),
            [] | [_] => None,
            [first, rest @ ..] if rest.iter().any(|number| number != first) => {
                Some(Harm::TwoNumbers)
            }
            _ => Some(Harm::OneNumber),
        }
    }

    /// Whether another client's write stands between two effects of this one: then a reader sees it.
    fn seen(&self) -> bool {
        let effects = self.effects();
        let first = effects.iter().position(|e| *e >= 10);
        let last = effects.iter().rposition(|e| *e >= 10);
        matches!((first, last), (Some(a), Some(b)) if effects[a..b].contains(&OTHER))
    }

    /// Commits what a leader's majority holds, in its own term.
    fn commit(&mut self) {
        for leader in self.nodes.iter().filter(|node| node.leads) {
            for len in (1..=leader.len()).rev() {
                let held = |node: &&Node| {
                    node.term == leader.term && !node.gone && node.log[..len] == leader.log[..len]
                };
                if leader.log[len - 1] / 4 == leader.term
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
        for from in 0..NODES as u8 {
            for says in SAYS {
                if self.client == Client::Waits
                    || (self.client == Client::Unknown && says == Says::Done)
                {
                    read |= 1 << ((self.slot() * 3 + from) * 4 + says as u8);
                }
            }
        }
        self.said &= read;
        if self.client != Client::Waits {
            self.left.sends = 0;
            self.under = (0, 0);
            self.target = 0;
        }
    }

    /// Appends `what` to the log of `at`, which leads. `None` when the model's log is full.
    fn append(&mut self, at: usize, what: u8) -> Option<(u8, u8)> {
        let node = &mut self.nodes[at];
        let len = node.len();
        (len < LOG).then(|| {
            node.log[len] = node.term * 4 + what;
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
        if node.gone {
            if rules.record && node.record.is_some() {
                return None;
            }
            self.says(slot, at, Says::Unheld);
            return Some(());
        }
        if rules.record && node.stands() {
            return None;
        }
        if node.has_split() {
            self.says(slot, at, Says::Span);
            return Some(());
        }
        // Before D-NNN: after the span, and only while the entry is in the log.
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
        let place = self.append(n, WRITE)?;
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
        // Before D-NNN a refusal was tied to its sender only from the first one of a node without
        // the range on (D-195, K1).
        let any = !rules.attributed && !met && says != Says::Unheld;
        if !any && !counts(&says.reply(), from_target, true) {
            return None;
        }
        if says == Says::Done {
            self.client = Client::Done;
            return Some(());
        }
        if self.client != Client::Waits || next == from {
            return None;
        }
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
            _ => {
                let mut sends = Sends::default();
                for to in (0..NODES as u8).filter(|to| self.sent & (1 << (slot * 3 + to)) != 0) {
                    sends.sent(0, u64::from(to));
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
                if !node.leads || node.log.iter().any(|entry| entry % 4 == SPLIT) {
                    return None;
                }
                state.append(usize::from(at), SPLIT)?;
            }
            Step::Other(at) => {
                state.left.others = self.left.others.checked_sub(1)?;
                let node = self.nodes[usize::from(at)];
                if self.right == Some(at) {
                    let free = self.applied_right.iter().position(|entry| *entry == 0)?;
                    state.applied_right[free] = OTHER;
                } else if node.leads && !node.has_split() {
                    state.append(usize::from(at), OTHER)?;
                } else {
                    return None;
                }
            }
            Step::Copy { from, to } => {
                let leader = self.nodes[usize::from(from)];
                let node = &mut state.nodes[usize::from(to)];
                if !leader.leads || node.gone || node.term > leader.term || from == to {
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
                if node.gone
                    || next >= LOG
                    || self.done[next] == 0
                    || node.log[next] != self.done[next]
                {
                    return None;
                }
                let refused = node.has_split();
                node.applied += 1;
                let entry = self.done[next];
                let owed = node
                    .owes
                    .take_if(|(index, _)| usize::from(*index) == next + 1);
                if entry % 4 == SPLIT && self.right.is_none() {
                    state.right = Some(at);
                }
                if owed.is_some_and(|(_, term)| term == entry / 4) {
                    state.says(0, at, if refused { Says::Span } else { Says::Done });
                }
            }
            Step::Elect { who, with } => {
                state.left.elections = self.left.elections.checked_sub(1)?;
                let (one, other) = (self.nodes[usize::from(who)], self.nodes[usize::from(with)]);
                if who == with || one.gone || other.gone || one.leads || one.last() < other.last() {
                    return None;
                }
                let term = 1 + self.nodes.iter().map(|node| node.term).max()?;
                for at in [who, with] {
                    state.nodes[usize::from(at)].term = term;
                    state.nodes[usize::from(at)].leads = at == who;
                }
            }
            Step::Compact(at) => {
                state.left.compactions = self.left.compactions.checked_sub(1)?;
                let node = &mut state.nodes[usize::from(at)];
                if node.applied == node.snap || node.gone {
                    return None;
                }
                node.snap = node.applied;
            }
            Step::GiveUp(at) => {
                state.left.given_up = self.left.given_up.checked_sub(1)?;
                let node = &mut state.nodes[usize::from(at)];
                if node.leads || node.gone {
                    return None;
                }
                // The record that a node keeps of a range that it gave up (`keep_record`).
                node.record = node.record.filter(|_| node.stands());
                node.gone = true;
                node.owes = None;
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
        state.forget();
        (state != *self).then_some(state)
    }

    fn steps(&self) -> Vec<Step> {
        let nodes = 0..NODES as u8;
        let mut steps = Vec::new();
        for at in nodes.clone() {
            steps.extend([Step::Split(at), Step::Other(at), Step::Apply(at)]);
            steps.extend([Step::Compact(at), Step::GiveUp(at), Step::Restart(at)]);
            for other in nodes.clone() {
                steps.push(Step::Copy {
                    from: at,
                    to: other,
                });
                steps.push(Step::Elect {
                    who: at,
                    with: other,
                });
            }
            for number in 0..4 {
                if self.sent & (1 << (number * 3 + at)) != 0 {
                    steps.push(Step::Request { number, to: at });
                }
                for says in SAYS {
                    if self.said & (1 << ((number * 3 + at) * 4 + says as u8)) != 0 {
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

/// What a run of the model found: how many states it saw, and for each harm the shortest order of
/// events that leads to it.
struct Found {
    states: usize,
    harms: HashMap<Harm, (Vec<String>, bool)>,
}

impl Found {
    fn show(&self, what: &str) {
        println!("{what}: {} states", self.states);
        for (harm, (steps, _)) in &self.harms {
            println!("  {harm:?}, in {} events:", steps.len());
            for (n, step) in steps.iter().enumerate() {
                println!("    {}. {step}", n + 1);
            }
        }
    }
}

/// Every state that `rules` and `left` allow, breadth first. With `seen`, only a harm that another
/// client's write makes visible is one.
fn explore(rules: Rules, left: Budget, seen: bool) -> Found {
    let mut known: HashMap<State, u32> = HashMap::new();
    let mut states: Vec<(State, u32, Option<Step>)> = Vec::new();
    let mut queue = VecDeque::new();
    for first in 0..NODES as u8 {
        let state = State::start(first, left);
        known.insert(state, states.len() as u32);
        queue.push_back(states.len() as u32);
        states.push((state, u32::MAX, None));
    }
    let mut harms = HashMap::new();
    while let Some(at) = queue.pop_front() {
        let state = states[at as usize].0;
        if let Some(harm) = state.harm() {
            if !seen || state.seen() || harm == Harm::NotThere {
                harms.entry(harm).or_insert_with(|| {
                    let (mut steps, mut at) = (Vec::new(), at);
                    while let (_, before, Some(step)) = states[at as usize] {
                        steps.push(step.to_string());
                        at = before;
                    }
                    let first = states[at as usize].0.target;
                    steps.push(format!(
                        "the client sends W(0) to {}",
                        ["A", "B", "C"][usize::from(first)]
                    ));
                    steps.reverse();
                    (steps, state.seen())
                });
            }
            continue;
        }
        for step in state.steps() {
            if let Some(next) = state.after(rules, step)
                && !known.contains_key(&next)
            {
                assert!(
                    states.len() < MOST,
                    "more than {MOST} states under {rules:?}, {left:?}"
                );
                known.insert(next, states.len() as u32);
                queue.push_back(states.len() as u32);
                states.push((next, at, Some(step)));
            }
        }
    }
    Found {
        states: states.len(),
        harms,
    }
}

/// With the three rules a write never takes effect under two numbers, and a client that is told
/// "done" has its write, in every order of events without a restart. What is left is a second effect
/// under one number: a server that has no record of the write proposes a late copy of it, or is sent
/// it by a late answer (#21). It needs no split.
#[test]
fn no_order_of_events_writes_twice_under_two_numbers() {
    // Two elections alone, and then one with a compaction and a range given up.
    let elections = Budget {
        compactions: 0,
        given_up: 0,
        ..QUIET
    };
    let found = explore(ALL, elections, false);
    found.show("all three rules, two elections");
    assert!(
        !found.harms.contains_key(&Harm::TwoNumbers) && !found.harms.contains_key(&Harm::NotThere),
        "with two elections"
    );
    let once = Budget {
        elections: 1,
        ..QUIET
    };
    let found = explore(ALL, once, false);
    found.show("all three rules, a compaction and a range given up");
    assert!(
        !found.harms.contains_key(&Harm::TwoNumbers),
        "a write took effect under two numbers"
    );
    assert!(
        !found.harms.contains_key(&Harm::NotThere),
        "a write that is done is nowhere"
    );
    let (steps, _) = &found.harms[&Harm::OneNumber];
    assert!(
        !steps.iter().any(|step| step.contains("split")),
        "the shortest order that writes twice under one number has no split: {steps:?}"
    );
}

/// Each rule closes a hole of its own. Without it the write takes effect under two numbers, though
/// the other two rules hold.
#[test]
fn each_rule_closes_a_hole_of_its_own() {
    let small = Budget {
        elections: 1,
        compactions: 0,
        given_up: 0,
        ..QUIET
    };
    for (what, rules) in [
        (
            "without the record before the span",
            Rules {
                record: false,
                ..ALL
            },
        ),
        (
            "without the last target alone",
            Rules {
                attributed: false,
                ..ALL
            },
        ),
        (
            "without the open sends",
            Rules {
                closed: false,
                ..ALL
            },
        ),
    ] {
        let found = explore(rules, small, false);
        found.show(what);
        assert!(
            found.harms.contains_key(&Harm::TwoNumbers),
            "{what} the model finds no harm"
        );
        assert!(
            !found.harms.contains_key(&Harm::NotThere),
            "{what}: a done write is nowhere"
        );
    }
}

/// The record has to outlive the replica, too. Without it a node that gave the range up answers a
/// copy of a write that it proposed as a node that never had the range, and sends the client on.
#[test]
fn a_node_that_gave_the_range_up_still_knows_what_it_proposed() {
    let left = Budget {
        elections: 1,
        compactions: 0,
        ..QUIET
    };
    let gave_up = |found: &Found| {
        found
            .harms
            .get(&Harm::OneNumber)
            .map(|(steps, _)| steps.join("; "))
            .unwrap_or_default()
    };
    // With the record kept, the shortest order of one number has no part for the node that left.
    let kept = explore(ALL, left, false);
    assert!(
        !gave_up(&kept).contains("gives the range up"),
        "{}",
        gave_up(&kept)
    );
    assert!(!kept.harms.contains_key(&Harm::TwoNumbers));
}

/// The other way with an open send, to go on at the right half under the old number, writes twice as
/// well: that range has no record of what the left half did. So the write ends as unknown.
#[test]
fn the_old_number_at_the_right_half_writes_twice() {
    let small = Budget {
        compactions: 0,
        given_up: 0,
        ..QUIET
    };
    let found = explore(
        Rules {
            closed: false,
            old_number: true,
            ..ALL
        },
        small,
        false,
    );
    found.show("the old number at the right half");
    let (steps, _) = &found.harms[&Harm::OneNumber];
    println!("  its shortest order: {}", steps.join("; "));
}

/// What stays open: a restart loses the record, and with it what the first rule stands on. The
/// order is printed, and the decision's entry has it.
#[test]
fn a_restart_loses_the_record_and_leaves_one_order_open() {
    let left = Budget {
        restarts: 1,
        elections: 1,
        compactions: 0,
        given_up: 0,
        ..QUIET
    };
    let found = explore(ALL, left, false);
    found.show("all three rules and a restart");
    let (steps, _) = &found.harms[&Harm::TwoNumbers];
    assert!(
        steps.iter().any(|step| step.contains("restarts")),
        "{steps:?}"
    );
    assert!(!found.harms.contains_key(&Harm::NotThere));
}

/// Another client's write can stand between the two effects, so a reader sees the first one come
/// back: the harm is not only a count.
#[test]
fn another_clients_write_can_stand_between_the_two_effects() {
    let left = Budget {
        elections: 1,
        compactions: 0,
        given_up: 0,
        others: 1,
        ..QUIET
    };
    for (what, rules) in [
        (
            "seen, without the record",
            Rules {
                record: false,
                ..ALL
            },
        ),
        (
            "seen, without the last target alone",
            Rules {
                attributed: false,
                ..ALL
            },
        ),
        (
            "seen, without the open sends",
            Rules {
                closed: false,
                ..ALL
            },
        ),
    ] {
        let found = explore(rules, left, true);
        found.show(what);
        assert!(
            found.harms.contains_key(&Harm::TwoNumbers),
            "{what}: nobody can see the harm"
        );
    }
}

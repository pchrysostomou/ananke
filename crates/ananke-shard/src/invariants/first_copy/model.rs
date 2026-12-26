//! A small model of P after its split `s`, and of who can still make the right half R (#406).
//!
//! **What stands for what.** P has the voters 0, 1 and 2, and R has the same three for good. The
//! first entry of P's log is `s`. Node 0 leads P and knows that `s` is committed, node 1 has `s`
//! and has not heard that, and node 2 has not heard of it. Whoever applies `s` has R, and has the
//! record of `s` as an *open* split. One change of P's voters takes a voter out. Where the setting
//! has a fourth node, that one comes in, and it is no voter of R. A leader sends entries, or a
//! snapshot of anything that it has applied, whichever it likes: the log's start is not in the
//! model, so the leader need not have cut anything. A node that is out of P asks whether its
//! replica may go, and a leader that a majority still follows answers it (D-166, D-211).
//!
//! **The rule.** A snapshot from after `s`, and the word that lets a replica go, name `s` where the
//! node that sends them has the record. A node that has that very entry and has not applied it then
//! knows that it is committed, and neither installs nor deletes before it has applied it.
//!
//! **What is asked** in every state, with no store lost and with one: of R's voters a majority has R
//! or `s` in its log of P, a store that was lost taken off. The search ends where R is on a
//! majority: R's replicas are its own from then on, and no step of P takes one away. So a record
//! that goes when R has committed goes where nothing is left to ask, and that step is not here.
//!
//! **Not in it**: messages that arrive late, a second change of voters, the joint entry apart from
//! the plain one (one entry stands for both, and both majorities count until it is committed), and
//! the vote of a node that lost its store, which votes for nobody here.

use std::collections::{BTreeMap, VecDeque};

/// The most entries of any setting, `s` among them.
const LOG: usize = 5;
/// The voters of P at `s`, and of R, a bit for each.
const FIRST: u8 = 0b0111;
/// An entry is its term, and this times one more than the voter that it takes out.
const OUT: u8 = 16;

/// Which parts of the rule are there.
#[derive(Clone, Copy, Debug)]
struct Rule {
    /// A node applies the `s` that a snapshot names before it installs.
    stream: bool,
    /// A node applies the `s` that the word names before it deletes.
    deletion: bool,
    /// A node that was given P from after `s` has the record too, and names `s` to others.
    handed_on: bool,
    /// A start finds the record again.
    durable: bool,
}

const WHOLE: Rule = Rule {
    stream: true,
    deletion: true,
    handed_on: true,
    durable: true,
};

/// How far a search goes: the nodes, the entries of a log, the terms, and the stores lost.
#[derive(Clone, Copy, Debug)]
struct Setting {
    nodes: usize,
    entries: u8,
    terms: u8,
    losses: u8,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
    /// It has a replica of P.
    here: bool,
    term: u8,
    leads: bool,
    log: [u8; LOG],
    last: u8,
    commit: u8,
    applied: u8,
    /// It has a replica of R.
    right: bool,
    /// It has the record of `s` as an open split.
    names: bool,
    /// Its store was lost.
    lost: bool,
}

fn quorum((old, new): (u8, u8), have: u8) -> bool {
    let majority = |of: u8| (of & have).count_ones() * 2 > of.count_ones();
    majority(old) && majority(new)
}

impl Node {
    /// Whether it has `s` and has not applied it.
    fn can_make(&self) -> bool {
        self.here && self.last >= 1 && self.log[0] == 1 && self.applied == 0
    }

    /// Whether the two have the same log up to `upto`.
    fn agrees(&self, other: &Self, upto: u8) -> bool {
        let upto_ = usize::from(upto);
        self.here && self.last >= upto && self.log[..upto_] == other.log[..upto_]
    }

    fn take(&mut self, from: &Self, upto: u8) {
        self.log = from.log;
        self.log[usize::from(upto)..].fill(0);
        self.last = upto;
    }

    fn append(&mut self, entry: u8) {
        self.log[usize::from(self.last)] = entry;
        self.last += 1;
    }

    /// The change in its log: the index, and the voters after it.
    fn change(&self, nodes: usize) -> Option<(u8, u8)> {
        let at = self.log.iter().position(|entry| *entry >= OUT)?;
        let new = FIRST & !(1 << (self.log[at] / OUT - 1)) | if nodes == 4 { 0b1000 } else { 0 };
        Some((u8::try_from(at + 1).expect("a short log"), new))
    }

    /// Whose majorities count for it, both.
    fn voters(&self, nodes: usize) -> (u8, u8) {
        match self.change(nodes) {
            None => (FIRST, FIRST),
            Some((at, new)) if self.commit >= at => (new, new),
            Some((_, new)) => (FIRST, new),
        }
    }

    /// How new its log is, as a voter compares it.
    fn newness(&self) -> (u8, u8) {
        let last = usize::from(self.last).checked_sub(1);
        (last.map_or(0, |at| self.log[at] % OUT), self.last)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code, reason = "the fields are read by what a test prints")]
enum Step {
    Writes(usize),
    TakesOut {
        by: usize,
        voter: usize,
    },
    Sends {
        by: usize,
        to: usize,
        upto: u8,
        tells: bool,
    },
    Commits {
        by: usize,
        upto: u8,
    },
    Applies(usize),
    Streams {
        by: usize,
        to: usize,
        at: u8,
    },
    /// The node answers a snapshot that it waits, and knows from it that `s` is committed.
    HearsOfTheSplit {
        by: usize,
        to: usize,
    },
    Leads {
        node: usize,
        votes: u8,
    },
    Deletes {
        node: usize,
        word_of: usize,
    },
    Restarts(usize),
    Loses(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct State {
    nodes: [Node; 4],
    losses: u8,
}

impl State {
    fn first() -> Self {
        let mut nodes = [Node::default(); 4];
        for (at, node) in nodes.iter_mut().enumerate().take(3) {
            (node.here, node.term) = (true, 1);
            if at < 2 {
                node.append(1);
            }
        }
        (nodes[0].leads, nodes[0].commit) = (true, 1);
        Self { nodes, losses: 0 }
    }

    fn those(&self, is: impl Fn(&Node) -> bool) -> u8 {
        let bit = |at: usize| u8::from(is(&self.nodes[at])) << at;
        (0..4).map(bit).sum()
    }

    /// Whether too few of R's voters have R or can make it, for the stores that were lost.
    fn harm(&self) -> bool {
        let have = self.those(|node| node.right || node.can_make()) & FIRST;
        have.count_ones() + u32::from(self.losses) < 2
    }

    /// Whether R is on a majority of its voters.
    fn over(&self) -> bool {
        self.those(|node| node.right).count_ones() >= 2
    }

    fn steps(&self, rule: Rule, setting: Setting) -> Vec<(Step, Self)> {
        let mut out = Vec::new();
        for at in 0..setting.nodes {
            let node = self.nodes[at];
            let mut then = |step, change: &dyn Fn(&mut Node)| {
                let mut next = *self;
                change(&mut next.nodes[at]);
                next.losses += u8::from(matches!(step, Step::Loses(_)));
                if next != *self {
                    out.push((step, next));
                }
            };
            if self.losses < setting.losses {
                then(Step::Loses(at), &|node| {
                    *node = Node {
                        lost: true,
                        ..Node::default()
                    };
                });
            }
            if !node.here {
                continue;
            }
            then(Step::Restarts(at), &|node| {
                (node.leads, node.commit) = (false, node.applied);
                node.names &= rule.durable;
            });
            then(Step::Applies(at), &|node| {
                if node.applied == 0 && node.commit >= 1 {
                    (node.right, node.names) = (node.right || at < 3, true);
                }
                node.applied = node.commit;
            });
            if node.leads {
                self.led_by(at, rule, setting, &mut out);
            } else {
                self.elections(at, setting, &mut out);
            }
        }
        out
    }

    fn elections(&self, at: usize, setting: Setting, out: &mut Vec<(Step, Self)>) {
        let node = self.nodes[at];
        let (term, voters) = (
            self.nodes.iter().map(|node| node.term).max(),
            node.voters(setting.nodes),
        );
        let term = term.unwrap_or(0) + 1;
        let own = 1 << at;
        if term > setting.terms
            || node.lost
            || node.last == setting.entries
            || own & (voters.0 | voters.1) == 0
        {
            return;
        }
        let grant = self.those(|one| one.here && !one.lost && one.newness() <= node.newness());
        let elects = |votes: u8| quorum(voters, votes | own);
        for votes in (0u8..16).filter(|votes| votes & (!grant | own) == 0 && elects(*votes)) {
            // A vote that is not needed changes only the term of the one that gives it.
            if (0..4).any(|one| votes & (1 << one) != 0 && elects(votes & !(1 << one))) {
                continue;
            }
            let mut next = *self;
            for (_, one) in next
                .nodes
                .iter_mut()
                .enumerate()
                .filter(|(one, _)| (votes | own) & (1 << one) != 0)
            {
                (one.term, one.leads) = (term, false);
            }
            next.nodes[at].leads = true;
            next.nodes[at].append(term);
            out.push((Step::Leads { node: at, votes }, next));
        }
    }

    fn led_by(&self, at: usize, rule: Rule, setting: Setting, out: &mut Vec<(Step, Self)>) {
        let node = self.nodes[at];
        let voters = node.voters(setting.nodes);
        let mut then = |step, whose: usize, now: Node| {
            let mut next = *self;
            next.nodes[whose] = now;
            if next != *self {
                out.push((step, next));
            }
        };
        if node.last < setting.entries {
            let mut now = node;
            now.append(node.term);
            then(Step::Writes(at), at, now);
            // Raft's rule for a change: the leader has committed an entry of its own term.
            let own = node.commit >= 1 && node.log[usize::from(node.commit) - 1] % OUT == node.term;
            for voter in (0..3).filter(|voter| own && *voter != at && node.change(4).is_none()) {
                let mut now = node;
                now.append(node.term + OUT * (u8::try_from(voter).expect("a node") + 1));
                then(Step::TakesOut { by: at, voter }, at, now);
            }
        }
        for upto in node.commit + 1..=node.last {
            let have = self.those(|one| one.agrees(&node, upto));
            if node.log[usize::from(upto) - 1] % OUT == node.term && quorum(voters, have) {
                then(
                    Step::Commits { by: at, upto },
                    at,
                    Node {
                        commit: upto,
                        ..node
                    },
                );
            }
        }
        let follow = self.those(|one| one.here && one.term <= node.term);
        for to in (0..setting.nodes).filter(|to| *to != at) {
            let other = self.nodes[to];
            if other.term > node.term {
                continue;
            }
            let heard = Node {
                term: node.term,
                leads: false,
                ..other
            };
            // A fourth node hears its leader before the change too, as one that catches up.
            if (voters.0 | voters.1 | 0b1000) & (1 << to) == 0 {
                let out = node
                    .change(setting.nodes)
                    .is_some_and(|(change, _)| node.applied >= change);
                if out && other.here && !other.leads && quorum(voters, follow) {
                    if rule.deletion && node.names && other.can_make() && other.commit == 0 {
                        then(
                            Step::HearsOfTheSplit { by: at, to },
                            to,
                            Node { commit: 1, ..other },
                        );
                    } else if other.applied >= other.commit {
                        let gone = Node {
                            right: other.right,
                            lost: other.lost,
                            ..Node::default()
                        };
                        then(
                            Step::Deletes {
                                node: to,
                                word_of: at,
                            },
                            to,
                            gone,
                        );
                    }
                }
                continue;
            }
            if let Some(same) = (0..=node.last)
                .rev()
                .find(|upto| other.agrees(&node, *upto))
            {
                for (upto, tells) in
                    (same..=node.last).flat_map(|upto| [(upto, false), (upto, true)])
                {
                    let mut now = heard;
                    if upto > same {
                        now.take(&node, upto);
                    }
                    if tells {
                        now.commit = now.commit.max(node.commit.min(upto));
                    }
                    then(
                        Step::Sends {
                            by: at,
                            to,
                            upto,
                            tells,
                        },
                        to,
                        now,
                    );
                }
            }
            for index in if other.here { other.applied + 1 } else { 0 }..=node.applied {
                let mut now = heard;
                if index >= 1 && rule.stream && node.names && other.can_make() {
                    now.commit = now.commit.max(1);
                    then(Step::HearsOfTheSplit { by: at, to }, to, now);
                    continue;
                }
                if !other.agrees(&node, index) {
                    now.take(&node, index);
                }
                (now.here, now.applied, now.commit) = (true, index, now.commit.max(index));
                now.names |= index >= 1 && node.names && rule.handed_on;
                then(
                    Step::Streams {
                        by: at,
                        to,
                        at: index,
                    },
                    to,
                    now,
                );
            }
        }
    }
}

/// The shortest order of events that leaves R on too few nodes, or `None` where the whole search
/// finds none.
fn harm(rule: Rule, setting: Setting) -> Option<Vec<Step>> {
    let mut seen: BTreeMap<State, usize> = BTreeMap::from([(State::first(), 0)]);
    // For each state how it was reached: from which one, by which step.
    let mut from: Vec<(usize, Option<Step>)> = vec![(0, None)];
    let mut next = VecDeque::from([(0, State::first())]);
    let mut way = None;
    while let Some((number, state)) = next.pop_front() {
        if state.harm() {
            let (mut steps, mut at) = (Vec::new(), number);
            while let (before, Some(step)) = from[at] {
                steps.push(step);
                at = before;
            }
            steps.reverse();
            way = Some(steps);
            break;
        }
        if state.over() {
            continue;
        }
        for (step, after) in state.steps(rule, setting) {
            seen.entry(after).or_insert_with(|| {
                from.push((number, Some(step)));
                next.push_back((from.len() - 1, after));
                from.len() - 1
            });
        }
    }
    println!("MODEL {rule:?} {setting:?}: {} states, {way:?}", seen.len());
    way
}

/// The bounds of the gate, and wider ones where the tests run at the night's count of seeds.
fn settings() -> Vec<Setting> {
    let of = |(nodes, entries, terms, losses)| Setting {
        nodes,
        entries,
        terms,
        losses,
    };
    let night = std::env::var("ANANKE_SEEDS")
        .is_ok_and(|seeds| seeds.parse().is_ok_and(|seeds: u64| seeds >= 10_000));
    let mut all = vec![(3, 3, 2, 0), (3, 3, 2, 1), (4, 3, 2, 0)];
    if night {
        all.extend([(3, 4, 3, 0), (3, 4, 3, 1), (4, 3, 3, 0), (4, 3, 2, 1)]);
    }
    all.into_iter().map(of).collect()
}

/// With the rule at both places no order of events leaves R on too few nodes, with no store lost and
/// with one.
#[test]
fn a_split_that_is_named_at_both_places_keeps_two_copies() {
    for setting in settings() {
        assert_eq!(harm(WHOLE, setting), None, "{setting:?}");
    }
}

/// Each part is needed. Without the names at the deletion, the bad order ends with a deletion, and
/// without them at the stream with a snapshot. A node that was given P from after `s` has to name it
/// too, and so does one that has started again.
#[test]
fn each_part_of_the_rule_is_needed() {
    let setting = Setting {
        nodes: 3,
        entries: 3,
        terms: 2,
        losses: 0,
    };
    let last = |rule| {
        *harm(rule, setting)
            .expect("a bad order")
            .last()
            .expect("a step")
    };
    let stream_alone = last(Rule {
        deletion: false,
        ..WHOLE
    });
    assert!(
        matches!(stream_alone, Step::Deletes { node: 1, .. }),
        "{stream_alone:?}"
    );
    let deletion_alone = last(Rule {
        stream: false,
        ..WHOLE
    });
    assert!(
        matches!(deletion_alone, Step::Streams { to: 1, .. }),
        "{deletion_alone:?}"
    );
    let by_the_first_only = last(Rule {
        handed_on: false,
        ..WHOLE
    });
    assert!(
        !matches!(by_the_first_only, Step::Streams { by: 0, .. }),
        "{by_the_first_only:?}"
    );
    last(Rule {
        durable: false,
        ..WHOLE
    });
}

#[test]
fn zz_a() {
    let at = std::time::Instant::now();
    let found = harm(WHOLE, Setting { nodes: 3, entries: 3, terms: 2, losses: 0 });
    println!("SIZES 3 3 2 0: {:?} {}", at.elapsed(), found.is_some());
}
#[test]
fn zz_b() {
    let at = std::time::Instant::now();
    let found = harm(WHOLE, Setting { nodes: 3, entries: 3, terms: 2, losses: 1 });
    println!("SIZES 3 3 2 1: {:?} {}", at.elapsed(), found.is_some());
}
#[test]
fn zz_c() {
    let at = std::time::Instant::now();
    let found = harm(WHOLE, Setting { nodes: 4, entries: 2, terms: 2, losses: 0 });
    println!("SIZES 4 2 2 0: {:?} {}", at.elapsed(), found.is_some());
}
#[test]
fn zz_d() {
    let at = std::time::Instant::now();
    let found = harm(WHOLE, Setting { nodes: 4, entries: 3, terms: 2, losses: 0 });
    println!("SIZES 4 3 2 0: {:?} {}", at.elapsed(), found.is_some());
}

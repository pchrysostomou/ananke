//! A small model of P around its split, and of who can still make the right half R (#406).
//!
//! **What stands for what.** P has the voters 0, 1 and 2. Index 1 of its log is the split `s`, and
//! index 0 is everything before it. A node has a log, an applied index, what it knows to be
//! committed, and R or not. Node 0 leads P in term 1, and it and node 1 have `s`, which it knows
//! to be committed. Node 2 has not heard of it. A leader sends entries as long as its log
//! has the one before them, and otherwise a snapshot of what it has applied. R is held by whoever
//! applied `s`. A node that a snapshot took past `s` gets R only from another holder, once one of
//! the others can vote for that holder (D-251). The search ends where R is on a majority, since R
//! can commit there and every hold is over.
//!
//! **What is asked** in every state: without a lost store, a majority
//! has R or can make it by its own log; with one lost store, somebody has or can.
//!
//! **Not in it**: messages that arrive late, a change of P's voters, the fence behind a lost store.

use std::collections::{BTreeMap, VecDeque};

const LOG: usize = 5;
const TERMS: u8 = 4;

/// What holds R's first copies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rule {
    /// Every node cuts its log where it has applied it.
    AsFound,
    /// A node that made R by `s` keeps its log from `s` on.
    TheHold,
    /// The hold, but a follower that its leader gave up as far behind is given a snapshot although
    /// the log has what it needs.
    TheHoldWithoutTheFeed,
    /// The hold, and nobody is given P from after `s`.
    TheHoldAndNoStream,
    /// The hold, and a snapshot names `s` and its term. A node that has that entry applies its own
    /// log up to `s` before it installs.
    TheHoldAndTheSplitFirst,
    /// The last without the hold.
    TheSplitFirstAlone,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
    term: u8,
    leads: bool,
    /// The term of each entry; `terms[0]` is unused.
    terms: [u8; LOG],
    last: usize,
    /// The log has nothing at or below this index.
    cut: usize,
    commit: usize,
    applied: usize,
    /// It has R.
    right: bool,
    /// It made R by its own log, so the hold is on.
    made: bool,
    /// Its store was lost, and it votes for nobody.
    rebuilt: bool,
    /// It has no state of P: a lost store that nothing was streamed to yet.
    empty: bool,
}

impl Node {
    /// Whether it has `s` and has not applied it.
    fn can_make(&self) -> bool {
        !self.empty && self.last >= 1 && self.terms[1] == 1 && self.applied == 0
    }

    fn apply(&mut self, to: usize) {
        if self.applied == 0 && to >= 1 {
            (self.right, self.made) = (true, true);
        }
        self.applied = self.applied.max(to);
    }

    /// Whether the two have the same entry at `index`, and so the same up to it.
    fn agrees(&self, other: &Self, index: usize) -> bool {
        !self.empty && self.last >= index && self.terms[..=index] == other.terms[..=index]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct State {
    nodes: [Node; 3],
    losses: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code, reason = "the fields are read by what a test prints")]
enum Step {
    Writes(usize),
    Sends {
        by: usize,
        to: usize,
        upto: usize,
        tells: bool,
    },
    Commits {
        by: usize,
        upto: usize,
    },
    Applies(usize),
    Cuts {
        node: usize,
        through: usize,
    },
    Streams {
        by: usize,
        to: usize,
        at: usize,
    },
    Leads {
        node: usize,
        vote: usize,
    },
    CopiesR(usize),
    Loses(usize),
}

impl State {
    fn first() -> Self {
        let mut nodes = [Node {
            term: 1,
            ..Node::default()
        }; 3];
        nodes[0].leads = true;
        for node in &mut nodes[..2] {
            (node.terms[1], node.last) = (1, 1);
        }
        nodes[0].commit = 1;
        Self { nodes, losses: 0 }
    }

    fn having(&self) -> usize {
        self.nodes
            .iter()
            .filter(|node| node.right || node.can_make())
            .count()
    }

    /// Whether R can be on too few nodes for what was lost.
    fn harm(&self) -> bool {
        self.having() < if self.losses == 0 { 2 } else { 1 }
    }

    /// R is on a majority, so it can commit.
    fn over(&self) -> bool {
        self.nodes.iter().filter(|node| node.right).count() >= 2
    }

    fn steps(&self, rule: Rule, losses: u8) -> Vec<(Step, Self)> {
        let mut out = Vec::new();
        let mut then = |step, change: &dyn Fn(&mut [Node; 3])| {
            let mut next = *self;
            change(&mut next.nodes);
            if matches!(step, Step::Loses(_)) {
                next.losses += 1;
            }
            if next != *self {
                out.push((step, next));
            }
        };
        let newest = self.nodes.iter().map(|node| node.term).max().unwrap_or(1);
        for (at, node) in self.nodes.iter().enumerate() {
            if node.leads {
                if node.last + 1 < LOG && node.last < 3 {
                    then(Step::Writes(at), &|nodes| {
                        nodes[at].last += 1;
                        nodes[at].terms[node.last + 1] = node.term;
                    });
                }
                for upto in node.commit + 1..=node.last {
                    let have = self
                        .nodes
                        .iter()
                        .filter(|other| other.agrees(node, upto))
                        .count();
                    if node.terms[upto] == node.term && have >= 2 {
                        then(Step::Commits { by: at, upto }, &|nodes| {
                            nodes[at].commit = upto
                        });
                    }
                }
                for (to, other) in self
                    .nodes
                    .iter()
                    .enumerate()
                    .filter(|(to, other)| *to != at && other.term <= node.term)
                {
                    // The highest index up to which the other has the leader's log.
                    let same = (0..=node.last).rev().find(|upto| other.agrees(node, *upto));
                    let feeds = same.is_some_and(|same| same >= node.cut);
                    if let (Some(same), true) = (same, feeds) {
                        for (upto, tells) in
                            (same..=node.last).flat_map(|upto| [(upto, false), (upto, true)])
                        {
                            then(
                                Step::Sends {
                                    by: at,
                                    to,
                                    upto,
                                    tells,
                                },
                                &|nodes| {
                                    let one = &mut nodes[to];
                                    (one.term, one.leads) = (node.term, false);
                                    if upto > same {
                                        (one.terms, one.last) = (node.terms, upto);
                                        one.terms[upto + 1..].fill(0);
                                    }
                                    if tells {
                                        one.commit = one.commit.max(node.commit.min(upto));
                                    }
                                },
                            );
                        }
                    }
                    let streams = !feeds || rule == Rule::TheHoldWithoutTheFeed;
                    let held = rule == Rule::TheHoldAndNoStream && node.applied >= 1;
                    if streams
                        && !held
                        && !node.empty
                        && (node.applied > other.applied || other.empty)
                    {
                        then(
                            Step::Streams {
                                by: at,
                                to,
                                at: node.applied,
                            },
                            &|nodes| {
                                let (one, end) = (&mut nodes[to], node.applied);
                                let names = matches!(
                                    rule,
                                    Rule::TheHoldAndTheSplitFirst | Rule::TheSplitFirstAlone
                                );
                                if names && end >= 1 && one.can_make() {
                                    one.apply(1);
                                }
                                if !one.agrees(node, end) {
                                    (one.terms, one.last) = (node.terms, end);
                                    one.terms[end + 1..].fill(0);
                                }
                                (one.term, one.leads, one.empty) = (node.term, false, false);
                                (one.cut, one.applied) = (end, end);
                                one.commit = one.commit.max(end);
                            },
                        );
                    }
                }
            }
            if node.applied < node.commit {
                then(Step::Applies(at), &|nodes| nodes[at].apply(node.commit));
            }
            for through in node.cut + 1..=node.applied {
                let held = node.made && !matches!(rule, Rule::AsFound | Rule::TheSplitFirstAlone);
                if through <= 1 || !held {
                    then(Step::Cuts { node: at, through }, &|nodes| {
                        nodes[at].cut = through
                    });
                }
            }
            let log = |one: &Node| (one.terms[one.last], one.last);
            if newest < TERMS && !node.rebuilt && !node.leads && node.last + 1 < LOG {
                for (vote, other) in self.nodes.iter().enumerate() {
                    if vote != at && !other.rebuilt && log(node) >= log(other) {
                        then(Step::Leads { node: at, vote }, &|nodes| {
                            (nodes[vote].term, nodes[vote].leads) = (newest + 1, false);
                            (nodes[at].term, nodes[at].leads) = (newest + 1, true);
                            nodes[at].last += 1;
                            nodes[at].terms[node.last + 1] = newest + 1;
                        });
                    }
                }
            }
            let voter = |holder: usize| (0..3).any(|one| one != holder && !self.nodes[one].rebuilt);
            if node.applied >= 1
                && !node.right
                && (0..3).any(|one| self.nodes[one].right && voter(one))
            {
                then(Step::CopiesR(at), &|nodes| nodes[at].right = true);
            }
            if self.losses < losses {
                then(Step::Loses(at), &|nodes| {
                    nodes[at] = Node {
                        rebuilt: true,
                        empty: true,
                        ..Node::default()
                    };
                });
            }
        }
        out
    }
}

/// The shortest way from `first` to a state that `is` names, and how many states were looked at.
fn way(
    first: State,
    rule: Rule,
    losses: u8,
    is: impl Fn(&State) -> bool,
) -> (usize, Option<Vec<Step>>) {
    let mut from: BTreeMap<State, Option<(State, Step)>> = BTreeMap::from([(first, None)]);
    let mut next = VecDeque::from([first]);
    while let Some(state) = next.pop_front() {
        if is(&state) {
            let (mut steps, mut at) = (Vec::new(), state);
            while let Some(Some((before, step))) = from.get(&at) {
                steps.push(*step);
                at = *before;
            }
            steps.reverse();
            return (from.len(), Some(steps));
        }
        if state.over() {
            continue;
        }
        for (step, after) in state.steps(rule, losses) {
            from.entry(after).or_insert_with(|| {
                next.push_back(after);
                Some((state, step))
            });
        }
    }
    (from.len(), None)
}

/// Whether an order of events leaves R on too few nodes, with no lost store and with one.
fn harmed(rule: Rule) -> [bool; 2] {
    [0, 1].map(|losses| {
        let (states, found) = way(State::first(), rule, losses, State::harm);
        println!("MODEL {rule:?}, {losses} lost: {states} states, {found:?}");
        found.is_some()
    })
}

#[test]
fn as_found_a_right_half_is_left_on_one_node() {
    assert_eq!(harmed(Rule::AsFound), [true, true]);
}

/// The hold on the cut alone is not enough. Node 2 is behind the cut, is given P from after `s` and
/// leads P then. Its log has nothing of `s`, so node 1, which has `s` and has not applied it, is
/// given the same snapshot.
#[test]
fn the_hold_on_the_cut_alone_does_not_keep_two_copies() {
    assert_eq!(harmed(Rule::TheHold), [true, true]);
    assert_eq!(harmed(Rule::TheHoldWithoutTheFeed), [true, true]);
}

#[test]
fn a_snapshot_that_names_the_split_keeps_two_copies() {
    assert_eq!(harmed(Rule::TheHoldAndTheSplitFirst), [false, false]);
    harmed(Rule::TheSplitFirstAlone);
}

/// With no stream from after `s` nothing is lost, and a node behind the cut can wait for ever: node
/// 1 has lost its store, node 2 has no `s`, and R comes to neither.
#[test]
fn no_stream_past_the_split_can_wedge_the_range() {
    assert_eq!(harmed(Rule::TheHoldAndNoStream), [false, false]);
    let mut wedged = State::first();
    wedged.losses = 1;
    wedged.nodes[0].commit = 1;
    wedged.nodes[0].apply(1);
    wedged.nodes[0].cut = 1;
    wedged.nodes[1] = Node {
        rebuilt: true,
        empty: true,
        ..Node::default()
    };
    for (rule, goes_on) in [
        (Rule::TheHoldAndNoStream, false),
        (Rule::TheHoldAndTheSplitFirst, true),
    ] {
        let (states, found) = way(wedged, rule, 1, State::over);
        println!("MODEL wedge {rule:?}: {states} states, {found:?}");
        assert_eq!(found.is_some(), goes_on, "{rule:?}");
    }
}

//! A small model of a right half whose voters may hold nothing of it (SHARD.md §5, Q22; D-251).
//!
//! **What stands for what.** A range P has been split, and the model has its right half R alone. R
//! has the voters 0, 1 and 2, those of P, and a setting can take one of them out for node 3. A
//! replica is a term, a vote and a log above the split. Node 0 has applied the split. On nodes 1
//! and 2, P still has it before it. There the split makes R when it is applied, or a snapshot takes
//! P past it, and then only a leader of R can bring R. What a placeholder answers, and what a
//! replica starts with, are the functions of [`super`] and nothing else. The other rules are Raft's
//! as RAFT.md has them: elections, appends, commits, a joint configuration, the quarantine of a
//! node that lost its store (D-035), the fence that its leader puts behind the loss (D-212), and the
//! mark that a node keeps of a range it has left (D-211).
//!
//! **Messages** are never taken off the wire. What a leader has ever sent can arrive at any later
//! moment, once, twice or never, after that leader has lost its office too. A request for a vote can
//! arrive as long as its candidate still stands, since a vote for one that does not elects nobody.
//!
//! **What is asked** in every state: no term has two leaders, every leader has every entry that was
//! committed before its term, no index is committed twice, and, where at most one store is lost, that
//! some voter could be elected now if whoever is in office were gone. The last is not asked where no
//! replica that may vote is left: see [`Found::gone`].
//!
//! **Not in it**: time, so a node may do anything at any moment; reads and leases, since a
//! placeholder promises none; the compaction of logs; a second change of the voters.

use std::collections::{BTreeMap, VecDeque};

use super::*;

const NODES: usize = 4;
/// R is born in term 1, and its leaders have the terms 2, 3 and 4.
const TERMS: usize = 3;
const LOG: usize = 6;
/// The voters at the split, a bit for each.
const FIRST: u8 = 0b0111;
const NEW: usize = 3;
/// A search stops at this many states, and says how many steps it has then looked at in full.
const MOST: usize = 700_000;

fn bit(node: usize) -> u8 {
    1 << node
}

fn small(number: usize) -> u8 {
    u8::try_from(number).expect("the model's numbers are small")
}

/// Whether `have` is enough to commit or to elect under a configuration, joint or plain.
fn quorum((old, new): (u8, u8), have: u8) -> bool {
    let majority = |of: u8| (of & have).count_ones() * 2 > of.count_ones();
    majority(old) && (new == 0 || majority(new))
}

/// What an entry is: a leader's first, a leader's fence, or one of the two of a change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Office,
    Fence,
    Joint,
    Plain,
}

/// The entries above the split, each its term with its kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Log {
    len: u8,
    at: [Option<(u8, Kind)>; LOG],
}

impl Log {
    fn entry(&self, index: u8) -> (u8, Kind) {
        self.at[usize::from(index) - 1].expect("an entry of the log")
    }

    /// The last entry's term. The split itself has term 1.
    fn term(&self) -> u8 {
        if self.len == 0 {
            1
        } else {
            self.entry(self.len).0
        }
    }

    fn upto(&self, len: u8) -> Self {
        let mut log = *self;
        log.len = len.min(self.len);
        log.at[usize::from(log.len)..].fill(None);
        log
    }

    fn has(&self, other: &Self) -> bool {
        self.len >= other.len && self.upto(other.len) == *other
    }

    /// The log with one entry more, where there is room.
    fn and(&self, term: u8, kind: Kind) -> Option<Self> {
        let mut log = *self;
        *log.at.get_mut(usize::from(self.len))? = Some((term, kind));
        log.len += 1;
        Some(log)
    }

    fn index_of(&self, kind: Kind) -> Option<u8> {
        (1..=self.len).find(|index| self.entry(*index).1 == kind)
    }

    /// The configuration in force: the last one in the log, committed or not.
    fn voters(&self, out: usize) -> (u8, u8) {
        let after = FIRST & !bit(out) | bit(NEW);
        if self.index_of(Kind::Plain).is_some() {
            (after, 0)
        } else if self.index_of(Kind::Joint).is_some() {
            (FIRST, after)
        } else {
            (FIRST, 0)
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    #[default]
    Follower,
    /// The votes it has, its own among them.
    Candidate(u8),
    /// What it knows of the others, all of it forgotten with the office.
    Leader {
        commit: u8,
        /// How far each has acknowledged, by an answer with no mark of a loss.
        acked: [u8; NODES],
        /// The same by an answer with the mark, and one more, so that 0 is none.
        marked: [u8; NODES],
        /// The index of the fence behind each one's loss, or 0.
        fence: [u8; NODES],
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
    /// Whether the node has a replica of R. `term` and `vote` are the placeholder's where not.
    replica: bool,
    term: u8,
    vote: Option<u8>,
    log: Log,
    role: Role,
    /// P has the split still before it here.
    behind: bool,
    /// The store was lost, and a re-seed built the one that the node has now.
    rebuilt: bool,
    /// The replica has its leader's word that the loss is settled.
    settled: bool,
    /// The last term and vote of a replica that the node deleted.
    mark: Option<(u8, Option<u8>)>,
    /// What whoever makes a replica here has read, and not written yet.
    making: Option<(u8, Option<u8>)>,
    /// A range that R has split into is on the node.
    part: bool,
}

impl Node {
    /// A later term is reached: the vote is free, and an office or a candidacy is over.
    fn reach(&mut self, term: u8) {
        if term > self.term {
            (self.term, self.vote) = (term, None);
            self.role = Role::Follower;
        }
    }

    fn promise(&self) -> Promise {
        Promise {
            term: self.term.into(),
            vote: self.vote.map(|vote| ServerId(vote.into())),
        }
    }

    /// The term and the vote that a replica starts with, as whoever makes it reads them now.
    fn reads(&self) -> (u8, Option<u8>) {
        match self.mark {
            Some(mark) if mark.0 >= self.term => mark,
            _ => (self.term, self.vote),
        }
    }

    fn make(&mut self, term: u8, log: Log, forgets: bool) {
        let (read, vote) = self.making.take().unwrap_or_else(|| self.reads());
        let promise = Promise {
            term: read.into(),
            vote: vote.map(|vote| ServerId(vote.into())),
        };
        let (starts, vote) = if forgets {
            (term.into(), None)
        } else {
            promise.replica(term.into())
        };
        self.replica = true;
        self.term = small(usize::try_from(starts).expect("small"));
        self.vote = vote.map(|vote| small(usize::try_from(vote.0).expect("small")));
        (self.log, self.role, self.settled) = (log, Role::Follower, false);
    }
}

/// The one rule that a run leaves out. `Nothing` is the correct system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Without {
    Nothing,
    /// A placeholder votes for nobody, as before this rule.
    TheVote,
    /// A placeholder on a rebuilt engine votes too.
    TheSilenceAfterALoss,
    /// One on a node that has left R votes too.
    TheSilenceAfterLeaving,
    /// One votes while whoever makes the replica has read the promise and not written it.
    TheSilenceWhileMade,
    /// The promise is in memory only.
    TheDisk,
    /// A split writes term 1 and no vote, whatever was promised.
    ThePromiseAtASplit,
    /// An install writes its stream's term and no vote.
    ThePromiseAtAnInstall,
    /// A placeholder acknowledges what it is sent.
    TheRefusal,
    /// A leader counts a rebuilt follower at once.
    TheFence,
    /// The rule is narrower: a node with a range that R has split into is silent too.
    TheVoteBesideAPart,
}

#[derive(Clone, Copy, Debug)]
struct Setting {
    /// The last term in which somebody may stand.
    terms: u8,
    losses: u8,
    restarts: u8,
    /// Whom a change takes out for node 3.
    out: Option<usize>,
    /// Whether a replica is made in two steps, with others between.
    slow: bool,
    /// Whether a range that R has split into can come to a node before R does.
    parts: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Harm {
    TwoLeaders {
        term: u8,
    },
    LeaderLacks {
        term: u8,
        leader: usize,
    },
    TwoEntries {
        index: u8,
    },
    /// Nobody can be elected, in this state and in every one after it.
    Wedged,
    /// One store was lost, and a committed entry of R is on no replica that may vote.
    Gone,
}

/// Progress and trouble. `of` is the term of the leader whose message arrives, `upto` the index
/// that the message goes up to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    ReadsThePromise(usize),
    LetsGo(usize),
    AppliesTheSplit(usize),
    IsTakenPastTheSplit(usize),
    Stands(usize),
    IsAskedForItsVote { node: usize, by: usize },
    TakesOffice(usize),
    IsSent { node: usize, of: u8, upto: u8 },
    Installs { node: usize, of: u8, upto: u8 },
    Commits { leader: usize, upto: u8 },
    PutsAFence { leader: usize, behind: usize },
    TellsItIsSettled { leader: usize, node: usize },
    BeginsTheChange(usize),
    EndsTheChange(usize),
    LeavesR(usize),
    LosesItsStore { node: usize, behind: bool },
    Restarts(usize),
    GetsAPartOfR(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct State {
    nodes: [Node; NODES],
    /// Of each term its leader, the longest log it had in office and the last index that it knew
    /// to be committed. Whatever it sent is a part of that.
    led: [Option<(u8, Log, u8)>; TERMS],
    committed: Log,
    losses: u8,
    restarts: u8,
}

/// What a step does to a state, and the harm that it does at once.
type Change<'a> = dyn Fn(&mut State) -> Option<Harm> + 'a;

fn place(term: u8) -> usize {
    usize::from(term) - 2
}

impl State {
    fn first(setting: &Setting) -> Self {
        let behind = Node {
            behind: true,
            ..Node::default()
        };
        let mut holder = Node::default();
        holder.make(1, Log::default(), false);
        Self {
            nodes: [holder, behind, behind, Node::default()],
            led: [None; TERMS],
            committed: Log::default(),
            losses: setting.losses,
            restarts: setting.restarts,
        }
    }

    /// Whether the placeholder of `node` may vote.
    fn votes(&self, node: usize, without: Without) -> bool {
        let node = &self.nodes[node];
        let past = Past {
            rebuilt: node.rebuilt && without != Without::TheSilenceAfterALoss,
            left: node.mark.is_some() && without != Without::TheSilenceAfterLeaving,
            held: node.replica || node.making.is_some() && without != Without::TheSilenceWhileMade,
        };
        past.may_vote()
            && without != Without::TheVote
            && !(node.part && without == Without::TheVoteBesideAPart)
    }

    /// A replica may stand if it votes, and is or was a voter by its own log.
    fn may_stand(&self, node: usize, out: usize) -> bool {
        let (old, new) = self.nodes[node].log.voters(out);
        let voter = (old | new | FIRST) & bit(node) != 0;
        self.nodes[node].replica && !self.nodes[node].rebuilt && voter
    }

    /// What the leader of `term` holds or knows now, for what it can still send.
    fn note(&mut self, leader: usize) {
        let node = self.nodes[leader];
        if let Role::Leader { commit, .. } = node.role {
            self.led[place(node.term)] = Some((small(leader), node.log, commit));
        }
    }

    /// The split arrives at `node` by P's log. A node with a mark makes no R.
    fn split(&mut self, node: usize, without: Without) {
        let node = &mut self.nodes[node];
        node.behind = false;
        if node.mark.is_none() {
            node.make(1, Log::default(), without == Without::ThePromiseAtASplit);
        }
    }

    /// Whether nobody can be elected, once P's log has brought the split wherever it still can and
    /// whoever makes a replica has finished or let go. `None` where no replica that may vote is
    /// left.
    fn wedged(&self, out: usize, without: Without) -> Option<bool> {
        let mut after = *self;
        for node in 0..NODES {
            if after.nodes[node].behind {
                after.split(node, without);
            }
            after.nodes[node].making = None;
        }
        let mut able = (0..NODES)
            .filter(|node| after.may_stand(*node, out))
            .peekable();
        able.peek()?;
        let elected = |candidate: usize| {
            let log = &after.nodes[candidate].log;
            let yes = (0..NODES).filter(|voter| {
                let node = &after.nodes[*voter];
                if node.replica {
                    !node.rebuilt && (log.term(), log.len) >= (node.log.term(), node.log.len)
                } else {
                    after.votes(*voter, without)
                }
            });
            quorum(
                log.voters(out),
                yes.fold(0, |have, voter| have | bit(voter)),
            )
        };
        Some(!able.any(elected))
    }

    /// Every step that something can take now, with the state after it or the harm in it.
    fn steps(&self, setting: &Setting, without: Without) -> Vec<(Step, Result<Self, Harm>)> {
        let mut steps = Vec::new();
        for node in 0..NODES {
            if node != NEW || setting.out.is_some() {
                self.steps_of(node, setting, without, &mut steps);
            }
        }
        steps.retain(|(_, after)| *after != Ok(*self));
        steps
    }

    fn steps_of(
        &self,
        at: usize,
        setting: &Setting,
        without: Without,
        steps: &mut Vec<(Step, Result<Self, Harm>)>,
    ) {
        let out = setting.out.unwrap_or(NEW);
        let node = self.nodes[at];
        let mut step = |step: Step, change: &Change<'_>| {
            let mut after = *self;
            let harm = change(&mut after);
            steps.push((step, harm.map_or(Ok(after), Err)));
        };
        let ready = !setting.slow || node.making.is_some();
        if !node.replica {
            if setting.slow && node.making.is_none() {
                step(Step::ReadsThePromise(at), &|s| {
                    s.nodes[at].making = Some(node.reads());
                    None
                });
            }
            if node.making.is_some() {
                step(Step::LetsGo(at), &|s| {
                    s.nodes[at].making = None;
                    None
                });
            }
            if node.behind {
                step(Step::IsTakenPastTheSplit(at), &|s| {
                    (s.nodes[at].behind, s.nodes[at].making) = (false, None);
                    None
                });
                if ready {
                    step(Step::AppliesTheSplit(at), &|s| {
                        s.split(at, without);
                        None
                    });
                }
            } else if setting.parts && self.committed.len > 0 {
                step(Step::GetsAPartOfR(at), &|s| {
                    s.nodes[at].part = true;
                    None
                });
            }
        }
        if self.may_stand(at, out) && node.term < setting.terms {
            step(Step::Stands(at), &|s| {
                let node = &mut s.nodes[at];
                node.reach(node.term + 1);
                (node.vote, node.role) = (Some(small(at)), Role::Candidate(bit(at)));
                None
            });
        }
        for by in (0..NODES).filter(|by| *by != at) {
            let candidate = self.nodes[by];
            let Role::Candidate(have) = candidate.role else {
                continue;
            };
            if have & bit(at) == 0 && node.term <= candidate.term {
                step(Step::IsAskedForItsVote { node: at, by }, &|s| {
                    s.ask(at, by, without);
                    None
                });
            }
        }
        if let Role::Candidate(have) = node.role
            && quorum(node.log.voters(out), have)
            && let Some(log) = node.log.and(node.term, Kind::Office)
        {
            step(Step::TakesOffice(at), &|s| {
                let (term, leader) = (node.term, at);
                if s.led[place(term)].is_some() {
                    return Some(Harm::TwoLeaders { term });
                }
                // What a leader of a later term has committed is not asked of this one.
                let earlier = s.led[..place(term)].iter().flatten();
                let mut committed = earlier.map(|(_, log, safe)| log.upto(*safe));
                if committed.any(|committed| !node.log.has(&committed)) {
                    return Some(Harm::LeaderLacks { term, leader });
                }
                s.nodes[at].log = log;
                s.nodes[at].role = Role::Leader {
                    commit: 0,
                    acked: [0; NODES],
                    marked: [0; NODES],
                    fence: [0; NODES],
                };
                s.note(at);
                None
            });
        }
        for of in 2..=setting.terms {
            let Some((leader, log, safe)) = self.led[place(of)] else {
                continue;
            };
            // A leader sends to node 3 where its configuration has it, or while it brings node 3 in,
            // which it begins once its own first entry is committed.
            let first = (1..=log.len).find(|index| log.entry(*index).0 == of);
            let (old, new) = log.voters(out);
            let brings_in = first.is_some_and(|first| safe >= first);
            let sends = at != NEW || (old | new) & bit(NEW) != 0 || brings_in;
            if usize::from(leader) == at || !sends {
                continue;
            }
            if node.replica && of >= node.term || without == Without::TheRefusal {
                for upto in 1..=log.len {
                    step(Step::IsSent { node: at, of, upto }, &|s| {
                        if s.nodes[at].replica {
                            s.nodes[at].reach(of);
                            s.nodes[at].role = Role::Follower;
                            let sent = log.upto(upto);
                            if !node.log.has(&sent) {
                                s.nodes[at].log = sent;
                            }
                        }
                        s.answers(at, usize::from(leader), of, upto);
                        None
                    });
                }
            }
            if !node.replica && !node.behind && ready {
                for upto in 0..=safe {
                    let sent = log.upto(upto);
                    if node.mark.is_some() && sent.index_of(Kind::Plain).is_none() {
                        continue;
                    }
                    step(Step::Installs { node: at, of, upto }, &|s| {
                        let forgets = without == Without::ThePromiseAtAnInstall;
                        s.nodes[at].make(of, sent, forgets);
                        s.answers(at, usize::from(leader), of, upto);
                        None
                    });
                }
            }
        }
        self.steps_of_a_leader(at, setting, without, &mut step);
        if Some(at) == setting.out && node.replica && self.committed.index_of(Kind::Plain).is_some()
        {
            step(Step::LeavesR(at), &|s| {
                s.nodes[at] = Node {
                    mark: Some((node.term, node.vote)),
                    behind: node.behind,
                    rebuilt: node.rebuilt,
                    ..Node::default()
                };
                None
            });
        }
        if self.losses > 0 {
            for behind in [false, true] {
                if behind && at == NEW {
                    continue;
                }
                step(Step::LosesItsStore { node: at, behind }, &|s| {
                    s.losses -= 1;
                    s.nodes[at] = Node {
                        mark: node.mark,
                        rebuilt: true,
                        behind,
                        ..Node::default()
                    };
                    None
                });
            }
        }
        if self.restarts > 0 {
            // A restart also ends the work of whoever was making a replica.
            step(Step::Restarts(at), &|s| {
                let node = &mut s.nodes[at];
                (node.role, node.making) = (Role::Follower, None);
                if !node.replica && without == Without::TheDisk {
                    (node.term, node.vote) = (0, None);
                }
                if *s != *self {
                    s.restarts -= 1;
                }
                None
            });
        }
    }

    fn steps_of_a_leader(
        &self,
        at: usize,
        setting: &Setting,
        without: Without,
        step: &mut dyn FnMut(Step, &Change<'_>),
    ) {
        let node = self.nodes[at];
        let Role::Leader {
            commit,
            acked,
            marked,
            fence,
        } = node.role
        else {
            return;
        };
        let out = setting.out.unwrap_or(NEW);
        let behind_its_fence = |other: usize| fence[other] == 0 || commit >= fence[other];
        for upto in commit + 1..=node.log.len {
            let counts = |other: &usize| {
                let other = *other;
                other == at
                    || acked[other] >= upto && behind_its_fence(other)
                    || marked[other] > upto
                        && (without == Without::TheFence
                            || fence[other] > 0 && behind_its_fence(other))
            };
            let have = (0..NODES)
                .filter(counts)
                .fold(0, |have, one| have | bit(one));
            if node.log.entry(upto).0 == node.term && quorum(node.log.voters(out), have) {
                step(Step::Commits { leader: at, upto }, &|s| {
                    if let Role::Leader { commit, .. } = &mut s.nodes[at].role {
                        *commit = upto;
                    }
                    s.note(at);
                    let now = node.log.upto(upto);
                    if !now.has(&s.committed) && !s.committed.has(&now) {
                        let differ = |index: &u8| {
                            *index > s.committed.len
                                || now.entry(*index) != s.committed.entry(*index)
                        };
                        let index = (1..=now.len).find(differ).unwrap_or(now.len);
                        return Some(Harm::TwoEntries { index });
                    }
                    if now.len > s.committed.len {
                        s.committed = now;
                    }
                    // A leader of a later term is in office already, without the entry.
                    let later = (node.term + 1..=setting.terms).find_map(|term| {
                        let (leader, log, _) = s.led[place(term)]?;
                        (!log.has(&now)).then_some((term, usize::from(leader)))
                    });
                    later.map(|(term, leader)| Harm::LeaderLacks { term, leader })
                });
            }
        }
        for other in (0..NODES).filter(|other| *other != at) {
            let follower = self.nodes[other];
            if marked[other] > 0
                && fence[other] == 0
                && let Some(log) = node.log.and(node.term, Kind::Fence)
            {
                step(
                    Step::PutsAFence {
                        leader: at,
                        behind: other,
                    },
                    &|s| {
                        s.nodes[at].log = log;
                        if let Role::Leader { fence, .. } = &mut s.nodes[at].role {
                            fence[other] = log.len;
                        }
                        s.note(at);
                        None
                    },
                );
            }
            if fence[other] > 0
                && behind_its_fence(other)
                && follower.replica
                && follower.rebuilt
                && follower.term <= node.term
            {
                step(
                    Step::TellsItIsSettled {
                        leader: at,
                        node: other,
                    },
                    &|s| {
                        s.nodes[other].reach(node.term);
                        s.nodes[other].settled = true;
                        None
                    },
                );
            }
        }
        let mut change = |step_: Step, kind: Kind| {
            if let Some(log) = node.log.and(node.term, kind) {
                step(step_, &|s| {
                    s.nodes[at].log = log;
                    s.note(at);
                    None
                });
            }
        };
        // A leader takes a change once its own first entry is committed and node 3 has it.
        let office = (1..=node.log.len).find(|index| node.log.entry(*index).0 == node.term);
        let office = office.expect("a leader's first entry");
        match (
            node.log.index_of(Kind::Joint),
            node.log.index_of(Kind::Plain),
        ) {
            (None, _)
                if setting.out.is_some()
                    && commit >= office
                    && behind_its_fence(NEW)
                    && acked[NEW] >= office.max(fence[NEW]) =>
            {
                change(Step::BeginsTheChange(at), Kind::Joint);
            }
            (Some(joint), None) if commit >= joint => {
                change(Step::EndsTheChange(at), Kind::Plain);
            }
            _ => {}
        }
    }

    /// `node` gets the vote request of `by`, which stands.
    fn ask(&mut self, node: usize, by: usize, without: Without) {
        let candidate = self.nodes[by];
        let may = self.votes(node, without);
        let voter = &mut self.nodes[node];
        let granted = if voter.replica {
            if voter.rebuilt {
                return;
            }
            voter.reach(candidate.term);
            let (asks, has) = (&candidate.log, &voter.log);
            let new = (asks.term(), asks.len) >= (has.term(), has.len);
            let granted = new && voter.vote.is_none_or(|vote| usize::from(vote) == by);
            if granted {
                voter.vote = Some(small(by));
            }
            granted
        } else if may {
            let asks = ServerId(u64::from(small(by)));
            let (promise, granted) = voter.promise().vote(candidate.term.into(), asks);
            voter.term = small(usize::try_from(promise.term).expect("small"));
            let vote = promise.vote.map(|vote| usize::try_from(vote.0));
            voter.vote = vote.map(|vote| small(vote.expect("small")));
            granted
        } else {
            false
        };
        if granted && let Role::Candidate(have) = &mut self.nodes[by].role {
            *have |= bit(node);
        }
    }

    /// `node` tells the leader of term `of` that it holds the log up to `upto`.
    fn answers(&mut self, node: usize, leader: usize, of: u8, upto: u8) {
        let from = self.nodes[node];
        let to = &mut self.nodes[leader];
        if to.term == of
            && let Role::Leader { acked, marked, .. } = &mut to.role
        {
            if from.rebuilt && !from.settled {
                marked[node] = marked[node].max(upto + 1);
            } else {
                acked[node] = acked[node].max(upto);
            }
        }
    }
}

struct Found {
    states: usize,
    /// `None` where the search saw every state. Otherwise every order of fewer steps than this has
    /// been looked at.
    cut: Option<usize>,
    harm: Option<(Harm, Vec<Step>)>,
    /// The shortest way to a state in which no replica that may vote is left, though at most one
    /// store was lost. The lost one was the only one that had R, before R committed anything of
    /// its own. That is no matter of votes, and no rule of a vote can mend it.
    gone: Option<Vec<Step>>,
    /// Offices taken with a vote that a placeholder gave and that the majority needed.
    by_a_placeholder: usize,
    /// Replicas made on a node that had given its vote.
    promised: usize,
}

fn search(setting: &Setting, without: Without) -> Found {
    let out = setting.out.unwrap_or(NEW);
    let first = State::first(setting);
    let mut seen = BTreeMap::from([(first, 0usize)]);
    let mut from: Vec<(usize, Option<Step>)> = vec![(0, None)];
    let mut next = VecDeque::from([(first, 0usize)]);
    let mut found = Found {
        states: 0,
        cut: None,
        harm: None,
        gone: None,
        by_a_placeholder: 0,
        promised: 0,
    };
    let way = |from: &[(usize, Option<Step>)], mut at: usize| {
        let mut steps = Vec::new();
        while let (before, Some(step)) = from[at] {
            steps.push(step);
            at = before;
        }
        steps.reverse();
        steps
    };
    while let Some((state, id)) = next.pop_front() {
        if setting.losses <= 1 {
            match state.wedged(out, without) {
                Some(true) => {
                    found.harm = Some((Harm::Wedged, way(&from, id)));
                    break;
                }
                None if state.committed.len > 0 => {
                    found.harm = Some((Harm::Gone, way(&from, id)));
                    break;
                }
                None if found.gone.is_none() => found.gone = Some(way(&from, id)),
                _ => {}
            }
        }
        for (step, after) in state.steps(setting, without) {
            match (step, &after) {
                (Step::TakesOffice(node), Ok(_)) => {
                    if let Role::Candidate(have) = state.nodes[node].role {
                        let replicas = (0..NODES).filter(|voter| state.nodes[*voter].replica);
                        let have = replicas.fold(0, |all, voter| all | bit(voter) & have);
                        let enough = quorum(state.nodes[node].log.voters(out), have);
                        found.by_a_placeholder += usize::from(!enough);
                    }
                }
                (Step::AppliesTheSplit(node) | Step::Installs { node, .. }, Ok(_)) => {
                    found.promised += usize::from(state.nodes[node].reads().1.is_some());
                }
                _ => {}
            }
            let after = match after {
                Ok(after) => after,
                Err(harm) => {
                    let mut steps = way(&from, id);
                    steps.push(step);
                    found.harm = Some((harm, steps));
                    found.states = seen.len();
                    return found;
                }
            };
            let number = from.len();
            if let std::collections::btree_map::Entry::Vacant(new) = seen.entry(after) {
                new.insert(number);
                from.push((id, Some(step)));
                next.push_back((after, number));
            }
        }
        if seen.len() >= MOST {
            found.cut = Some(way(&from, id).len());
            break;
        }
    }
    found.states = seen.len();
    found
}

/// Nodes that lag, restart and are made a replica slowly. No store is lost.
const LATE: Setting = Setting {
    terms: 4,
    losses: 0,
    restarts: 1,
    out: None,
    slow: true,
    parts: false,
};
/// One store is lost at any moment.
const LOST: Setting = Setting {
    terms: 3,
    losses: 1,
    restarts: 0,
    slow: false,
    parts: true,
    ..LATE
};
/// Two stores are lost, so that nobody may be left to lead: safety alone is asked.
const LOST_TWICE: Setting = Setting {
    losses: 2,
    parts: false,
    ..LOST
};
/// A change takes node 1 or 2 out for node 3.
const CHANGED: Setting = Setting {
    losses: 0,
    parts: false,
    out: Some(2),
    ..LOST
};
const CHANGED_AND_LOST: Setting = Setting {
    losses: 1,
    ..CHANGED
};

fn told(name: &str, found: &Found) {
    println!(
        "{name}: {} states, cut {:?}, {} offices by a placeholder's vote, {} replicas of a node that had \
         voted, gone {:?}, harm {:?}",
        found.states, found.cut, found.by_a_placeholder, found.promised, found.gone, found.harm
    );
}

/// In every order of the settings the rule keeps one leader a term, every committed entry and,
/// where one store is lost, a voter that can be elected.
#[test]
fn a_range_with_placeholders_that_vote_is_safe_and_can_be_led_in_every_order() {
    let settings = [
        ("late", LATE),
        ("lost", LOST),
        (
            "lost, four terms",
            Setting {
                terms: 4,
                parts: false,
                ..LOST
            },
        ),
        ("lost twice", LOST_TWICE),
        ("changed", CHANGED),
        (
            "changed, node 1 out",
            Setting {
                out: Some(1),
                ..CHANGED
            },
        ),
        ("changed and lost", CHANGED_AND_LOST),
    ];
    for (name, setting) in settings {
        let found = search(&setting, Without::Nothing);
        told(name, &found);
        assert_eq!(found.harm, None, "{name}");
        // Where a setting is too large to be seen whole, every order this long is.
        assert!(
            found.cut.is_none_or(|steps| steps >= 9),
            "{name}: {:?}",
            found.cut
        );
        assert!(found.by_a_placeholder > 0, "{name}: no vote was needed");
        assert!(found.promised > 0, "{name}: no promise met a replica");
        // The one store that had R is lost before any other has it.
        let alone = found.gone.is_some_and(|steps| {
            let past = |step: &&Step| matches!(step, Step::IsTakenPastTheSplit(_));
            steps.iter().filter(past).count() == 2 && steps.len() == 3
        });
        assert_eq!(
            alone,
            setting.losses == 1,
            "{name}: R is gone with one store"
        );
    }
}

/// Each rule has an order of events that needs it.
#[test]
fn each_rule_of_a_placeholders_vote_is_needed() {
    // Whether the harm is a range that nobody can lead, or a broken promise of Raft's.
    let (wedged, unsafe_) = (true, false);
    let cases = [
        (Without::TheVote, LATE, wedged),
        (Without::TheVote, LOST, wedged),
        (Without::TheVoteBesideAPart, LOST, wedged),
        (Without::TheSilenceAfterALoss, LOST, unsafe_),
        (Without::TheSilenceAfterLeaving, CHANGED, unsafe_),
        (Without::TheSilenceWhileMade, LATE, unsafe_),
        (Without::TheDisk, LATE, unsafe_),
        (Without::ThePromiseAtASplit, LATE, unsafe_),
        (Without::ThePromiseAtAnInstall, LATE, unsafe_),
        (Without::TheRefusal, LATE, unsafe_),
        (Without::TheFence, LOST, unsafe_),
    ];
    for (without, setting, expected) in cases {
        let found = search(&setting, without);
        told(&format!("without {without:?}"), &found);
        let (harm, steps) = found
            .harm
            .unwrap_or_else(|| panic!("{without:?} does no harm"));
        assert_eq!(
            harm == Harm::Wedged,
            expected,
            "{without:?}: {harm:?} after {steps:?}"
        );
    }
}

//! When a store that was built after a loss votes again (D-315): a model that searches the orders
//! of events of a small group. `docs/VOTES_AFTER_A_LOSS.md` has the rule and its proof.
//!
//! **A state** is what each server holds: the number of its store, its term, its vote, whether it
//! stands or leads, whether it carries the mark, and its log, an entry as the term that appended it.
//! Beside the servers it has for each term what the leader of that term ever had in its log, how far
//! it has committed and what the others have acknowledged. **An event** is one act of one server: it
//! stands for a term, votes, takes a leader's log up to any place, takes a leader's word, appends an
//! entry, a fence or the next configuration, or loses its store. What was sent once arrives at any
//! later time, twice or never: whatever a leader ever had can be taken from it at any time. What only
//! helps a sender, an answer, arrives at once, since a leader that commits earlier can do no less.
//! Nothing here is random, and there is no time in it.
//!
//! With [`Model::lean`] the search leaves out an order where another one that it tries does no less:
//! 1. A store is lost just before the next one does its first act. In between nobody can tell.
//! 2. The word is taken just before the first act that needs it, one that leads to a later term. In
//!    its own term it changes nothing, since the fence is committed and the mark counts as much. A
//!    rule that lets a store vote there is tried there too.
//! 3. An entry is appended just before somebody takes it, or before its leader leaves its office: for
//!    a later term, or because it loses its store. So one that nobody has taken never lies before a
//!    configuration.
//! 4. A server acknowledges all of the leader's log that it has, and never less.
//! 5. Who stands waits until it has won. Where it fails, whoever voted for it is in a lower term
//!    without its standing and can do more. So at most two stand in a term, and a state in which one
//!    of them can win no more is dropped.
//! 6. A fence whose store is lost or was told is an entry like any other, and of a leader that is
//!    replaced nobody asks more than which words it can have said.
//!
//! `the_reductions_hide_no_fault` compares the search with them and without them on small groups, and
//! asks whether something is wrong, not what. Three things are in both, so it shows nothing of them:
//! an answer arrives at once, what no later event can ask for is forgotten ([`Model::tidy`]), and
//! servers that differ in name alone are taken for one.

use std::fmt;

#[path = "votes_after_a_loss/cores.rs"]
mod cores;

/// The most servers, terms and places in a log that a state has room for. Terms count from 1.
const SERVERS: usize = 5;
const TERMS: usize = 5;
const PLACES: usize = 5;
/// How many of a server's stores a re-seed can have built. Its first store has the number 1.
const REBUILT: usize = 2;

const FOLLOWS: u8 = 0;
const STANDS: u8 = 1;
const LEADS: u8 = 2;

/// Kinds of entries: a plain one, from here on the fence of a server's store, and from there on the
/// configurations.
const PLAIN: u8 = 1;
const FENCES: u8 = 2;
const CONFIGS: u8 = 12;

/// What the rule must never let happen.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Wrong {
    TwoLeadersInOneTerm,
    ALeaderLacksACommittedEntry,
    TwoEntriesCommittedAtOnePlace,
    AReplacedLeaderCanStillConfirmARead,
}

/// The parts of the rule. Each is left out on its own to see what it is for.
#[derive(Clone, Copy, Debug)]
struct Rule {
    /// A store that a re-seed built says so.
    mark: bool,
    /// Its answers count only behind a committed fence.
    fence: bool,
    /// The word is said only once the fence is committed.
    committed: bool,
    /// Each store has a fence of its own, and not each server.
    per_store: bool,
    /// The word names the store that it is for.
    named: bool,
    /// The word is for a store whose log holds the fence.
    holds: bool,
    /// A store that was told votes only in terms above that of its word. The rule that is built does
    /// not ask this, since its told store holds the fence. It stands in for that where `holds` is
    /// left out.
    above: bool,
    /// The answer to a request for a vote counts only for the store that asked.
    bound: bool,
    /// A marked store votes for nobody and does not stand.
    silent: bool,
    /// A marked store confirms no read.
    no_echo: bool,
}

/// The rule as it is built.
const WHOLE: Rule = Rule {
    mark: true,
    fence: true,
    committed: true,
    per_store: true,
    named: true,
    holds: true,
    above: false,
    bound: true,
    silent: true,
    no_echo: true,
};

/// A rule and the size of the group that it is tried on.
#[derive(Clone, Copy, Debug)]
struct Model {
    rule: Rule,
    servers: usize,
    terms: u8,
    /// How long a log can be.
    entries: u8,
    /// How many stores are lost, over all servers.
    losses: u8,
    /// How many configurations there can be behind the first: two make one change, four that and the
    /// change back. With three servers C goes out, and with four D takes its place.
    configs: u8,
    /// Whether it is asked who can still confirm a read.
    reads: bool,
    /// Leaves out what another order covers.
    lean: bool,
}

/// Three servers, three terms, three entries and two losses.
const THREE: Model = Model {
    rule: WHOLE,
    servers: 3,
    terms: 3,
    entries: 3,
    losses: 2,
    configs: 0,
    reads: true,
    lean: true,
};

/// One event. A server is a number from 0, a term and a place count from 1.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Act {
    /// Who stands, and the term.
    Stand(usize, u8),
    /// Who votes, for whom, and the term.
    Vote(usize, usize, u8),
    /// The same on a request that the candidate's lost store had sent.
    VoteLate(usize, usize, u8),
    /// Who takes the log of whom, the leader of which term, and up to which place.
    Take(usize, usize, u8, u8),
    /// Who takes the word of whom, the leader of which term, and the place of the fence.
    Word(usize, usize, u8, u8),
    /// The leader of a term appends a plain entry.
    Entry(usize, u8),
    /// The leader appends the fence of a server's store with this number, in a term.
    Fence(usize, usize, u8, u8),
    /// The leader appends the configuration with this number, in a term.
    Config(usize, u8, u8),
    /// Who loses its store. The next one is empty.
    Lose(usize),
}

impl Act {
    /// The same act with other names for the servers.
    fn named(self, names: &[usize; SERVERS]) -> Act {
        match self {
            Act::Stand(x, t) => Act::Stand(names[x], t),
            Act::Vote(x, y, t) => Act::Vote(names[x], names[y], t),
            Act::VoteLate(x, y, t) => Act::VoteLate(names[x], names[y], t),
            Act::Take(x, l, t, e) => Act::Take(names[x], names[l], t, e),
            Act::Word(x, l, t, e) => Act::Word(names[x], names[l], t, e),
            Act::Entry(l, t) => Act::Entry(names[l], t),
            Act::Fence(l, x, k, t) => Act::Fence(names[l], names[x], k, t),
            Act::Config(l, n, t) => Act::Config(names[l], n, t),
            Act::Lose(x) => Act::Lose(names[x]),
        }
    }
}

impl fmt::Display for Act {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = |x: usize| char::from(b'A' + x as u8);
        match *self {
            Act::Stand(x, t) => write!(f, "{} stands in term {t}", n(x)),
            Act::Vote(x, y, t) => write!(f, "{} votes for {} in term {t}", n(x), n(y)),
            Act::VoteLate(x, y, t) => {
                write!(
                    f,
                    "{} votes in term {t} on a request of {}'s lost store",
                    n(x),
                    n(y)
                )
            }
            Act::Take(x, l, t, e) => {
                write!(
                    f,
                    "{} takes the log of {}, leader of term {t}, up to {e}",
                    n(x),
                    n(l)
                )
            }
            Act::Word(x, l, t, e) => {
                write!(
                    f,
                    "{} takes the word of {}, leader of term {t}, for the fence at {e}",
                    n(x),
                    n(l)
                )
            }
            Act::Entry(l, t) => write!(f, "{} appends an entry in term {t}", n(l)),
            Act::Fence(l, x, k, t) => {
                write!(
                    f,
                    "{} appends the fence of {}'s store {k} in term {t}",
                    n(l),
                    n(x)
                )
            }
            Act::Config(l, c, t) => write!(f, "{} appends configuration {c} in term {t}", n(l)),
            Act::Lose(x) => write!(f, "{} loses its store", n(x)),
        }
    }
}

/// What happens at once: one act, and before it those that [`Model::lean`] puts off until then.
#[derive(Clone, Copy)]
struct Step {
    acts: [Act; 9],
    n: usize,
}

const NOTHING: Step = Step {
    acts: [Act::Lose(0); 9],
    n: 0,
};

impl Step {
    fn then(mut self, act: Act) -> Step {
        self.acts[self.n] = act;
        self.n += 1;
        self
    }
}

/// What one server holds. `vote` is a server's number from 1, and 0 is no vote; `votes` has a bit for
/// each server that voted for it. `word` is the term of the word that it took, and stays 0 unless
/// [`Rule::above`] asks for it.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct Server {
    store: u8,
    term: u8,
    vote: u8,
    role: u8,
    votes: u8,
    marked: u8,
    word: u8,
    len: u8,
    log: [u8; PLACES],
}

impl Server {
    /// The term and the place of its last entry.
    fn last(&self) -> (u8, u8) {
        match self.len {
            0 => (0, 0),
            len => (self.log[len as usize - 1], len),
        }
    }
}

/// What the leader of a term ever had, and what it knows. `leader` is a server's number from 1.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct Office {
    leader: u8,
    len: u8,
    commit: u8,
    log: [u8; PLACES],
    kind: [u8; PLACES],
    /// Up to where each server has acknowledged.
    acked: [u8; SERVERS],
    /// The same of a marked store that does not count yet, and one more, so that 0 is: not heard of.
    marked: [[u8; REBUILT]; SERVERS],
}

/// A candidate whose store was lost while its requests are on their way. Only without
/// [`Rule::bound`].
#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct Asked {
    term: u8,
    last: (u8, u8),
    votes: u8,
}

/// A state of the group. `committed` entries were ever committed by anybody, `entry` has their terms,
/// and `by` the first term that committed each.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct State {
    server: [Server; SERVERS],
    office: [Office; TERMS],
    committed: u8,
    entry: [u8; PLACES],
    by: [u8; PLACES],
    asked: [Asked; SERVERS],
}

/// The fence of server `x`'s store `k` as a kind of entry.
fn fence(x: usize, k: u8) -> u8 {
    FENCES + 2 * x as u8 + (k - 2)
}

/// Whose fence an entry of this kind is.
fn fence_of(kind: u8) -> Option<(usize, u8)> {
    let at = kind.wrapping_sub(FENCES);
    (FENCES..CONFIGS)
        .contains(&kind)
        .then_some(((at / 2) as usize, at % 2 + 2))
}

impl State {
    fn in_office(&self, t: usize) -> bool {
        let l = self.office[t].leader as usize;
        l != 0 && self.server[l - 1].role == LEADS && self.server[l - 1].term as usize == t
    }

    /// Server `x` hears of the leader of `t`.
    fn hears(&mut self, x: usize, t: usize) {
        let a = &mut self.server[x];
        if (a.term as usize) < t {
            a.term = t as u8;
            a.vote = 0;
        }
        a.role = FOLLOWS;
        a.votes = 0;
    }

    /// Server `x` has taken the log of the leader of `t` up to `e`, and the leader has its answer.
    fn take(mut self, x: usize, t: usize, e: u8) -> State {
        let (o, upto) = (self.office[t], e as usize);
        self.hears(x, t);
        let a = &mut self.server[x];
        if a.len < e || a.log[..upto] != o.log[..upto] {
            a.log = [0; PLACES];
            a.log[..upto].copy_from_slice(&o.log[..upto]);
            a.len = e;
        }
        let (marked, k) = (a.marked, a.store as usize);
        if self.in_office(t) {
            let o = &mut self.office[t];
            if marked == 1 {
                o.marked[x][k - 2] = o.marked[x][k - 2].max(e + 1);
            } else {
                o.acked[x] = o.acked[x].max(e);
            }
        }
        self
    }

    fn told(mut self, x: usize, t: usize) -> State {
        self.hears(x, t);
        self.server[x].marked = 0;
        self
    }

    /// The leader of `t` appends an entry of this kind.
    fn append(mut self, t: usize, kind: u8) -> State {
        let o = &mut self.office[t];
        let (l, j) = (o.leader as usize - 1, o.len as usize);
        o.log[j] = t as u8;
        o.kind[j] = kind;
        o.len += 1;
        self.server[l].log[j] = t as u8;
        self.server[l].len += 1;
        self
    }

    /// How many stand in term `t` or lead it.
    fn candidates(&self, t: u8) -> usize {
        let stand = self
            .server
            .iter()
            .filter(|a| a.role == STANDS && a.term == t);
        usize::from(self.office[t as usize].leader != 0) + stand.count()
    }
}

impl Model {
    fn empty(&self) -> State {
        let mut s = State::default();
        for a in &mut s.server[..self.servers] {
            a.store = 1;
        }
        s
    }

    fn lost(&self, s: &State) -> u8 {
        s.server[..self.servers].iter().map(|a| a.store - 1).sum()
    }

    /// The last configuration in a log: its number and its place.
    fn config(&self, s: &State, log: &[u8; PLACES], len: u8) -> (u8, u8) {
        if self.configs > 0 {
            for j in (0..len as usize).rev() {
                let kind = s.office[log[j] as usize].kind[j];
                if kind >= CONFIGS {
                    return (kind - CONFIGS + 1, j as u8 + 1);
                }
            }
        }
        (0, 0)
    }

    fn majority(&self, have: u8, config: u8) -> bool {
        let of = |set: u8| (have & set).count_ones() * 2 > set.count_ones();
        if self.configs == 0 {
            return of((1 << self.servers) - 1);
        }
        let other = if self.servers == 3 { 0b0011 } else { 0b1011 };
        match config {
            0 | 4 => of(0b0111),
            2 => of(other),
            _ => of(0b0111) && of(other),
        }
    }

    fn may_vote(&self, a: &Server, t: u8, last: (u8, u8)) -> bool {
        let may = a.marked == 0 || !self.rule.silent;
        last >= a.last() && may && (!self.rule.above || t > a.word)
    }

    /// Whether the leader has a fence for the store, and whether it has committed one.
    fn fenced(&self, o: &Office, x: usize, k: u8) -> (bool, bool) {
        let mut found = (false, false);
        for j in 0..o.len as usize {
            if fence_of(o.kind[j]).is_some_and(|(y, m)| y == x && (m == k || !self.rule.per_store))
            {
                found.0 = true;
                found.1 |= j < o.commit as usize;
            }
        }
        found
    }

    /// Each word that `x` could take now: the term of its leader, and where the fence is in the log.
    fn words(&self, s: &State, x: usize, mut f: impl FnMut(usize, usize)) {
        let a = &s.server[x];
        if a.marked == 0 {
            return;
        }
        for t in (a.term as usize).max(1)..=self.terms as usize {
            let o = &s.office[t];
            if o.leader == 0 || o.leader as usize == x + 1 {
                continue;
            }
            for j in 0..o.len as usize {
                let Some((y, k)) = fence_of(o.kind[j]) else {
                    continue;
                };
                let open = self.rule.committed && j >= o.commit as usize;
                let bare = self.rule.holds && (a.len as usize <= j || a.log[j] as usize != t);
                if y != x || open || bare {
                    continue;
                }
                let fits = if !self.rule.named {
                    true
                } else if self.rule.per_store {
                    a.store == k
                } else {
                    // One fence for the server, and a word with a name: the leader has to hear it first.
                    s.in_office(t) && a.term as usize == t
                };
                if fits {
                    f(t, j);
                }
            }
        }
    }

    /// Whether `x` can be told by now what lets it confirm a read of term `t`.
    fn tellable(&self, s: &State, x: usize, t: usize) -> bool {
        let mut found = false;
        self.words(s, x, |w, _| found |= w <= t);
        found
    }

    /// What follows by itself: offices and commits. Says what is wrong with the state then.
    fn after(&self, s: &mut State) -> Option<Wrong> {
        for x in 0..self.servers {
            let a = s.server[x];
            if a.role != STANDS || !self.majority(a.votes, self.config(s, &a.log, a.len).0) {
                continue;
            }
            let t = a.term as usize;
            if s.office[t].leader != 0 {
                return Some(Wrong::TwoLeadersInOneTerm);
            }
            s.office[t] = Office {
                leader: x as u8 + 1,
                len: a.len,
                log: a.log,
                ..Office::default()
            };
            s.server[x].role = LEADS;
            if self.rule.bound {
                s.server[x].votes = 0;
            }
            let lacks = |j: usize| a.len as usize <= j || a.log[j] != s.entry[j];
            if (0..s.committed as usize).any(|j| s.by[j] < a.term && lacks(j)) {
                return Some(Wrong::ALeaderLacksACommittedEntry);
            }
        }
        for t in 1..=self.terms as usize {
            if s.in_office(t) {
                let wrong = self.commit(s, t).or_else(|| self.confirms(s, t));
                if wrong.is_some() {
                    return wrong;
                }
            }
        }
        None
    }

    /// The servers that `f` says yes to, a bit for each.
    fn set(&self, mut f: impl FnMut(usize) -> bool) -> u8 {
        (0..self.servers)
            .filter(|&x| f(x))
            .fold(0, |m, x| m | 1 << x)
    }

    /// The leader of `t` commits what it can.
    fn commit(&self, s: &mut State, t: usize) -> Option<Wrong> {
        loop {
            let mut o = s.office[t];
            for x in 0..self.servers {
                for k in 0..REBUILT {
                    let m = o.marked[x][k];
                    if m > 0 && (!self.rule.fence || self.fenced(&o, x, k as u8 + 2).1) {
                        o.acked[x] = o.acked[x].max(m - 1);
                        o.marked[x][k] = 0;
                    }
                }
            }
            s.office[t] = o;
            let config = self.config(s, &o.log, o.len).0;
            // Nothing is wrong where it can commit no more.
            let upto = (o.commit + 1..=o.len).rev().find(|&i| {
                let have = self.set(|x| x + 1 == o.leader as usize || o.acked[x] >= i);
                o.log[i as usize - 1] as usize == t && self.majority(have, config)
            })?;
            s.office[t].commit = upto;
            for j in 0..upto as usize {
                if j >= s.committed as usize {
                    (s.entry[j], s.by[j], s.committed) = (o.log[j], t as u8, j as u8 + 1);
                } else if s.entry[j] != o.log[j] {
                    return Some(Wrong::TwoEntriesCommittedAtOnePlace);
                }
                s.by[j] = s.by[j].min(t as u8);
                let lacks = |later: &Office| later.len as usize <= j || later.log[j] != o.log[j];
                if s.office[t + 1..]
                    .iter()
                    .any(|later| later.leader != 0 && lacks(later))
                {
                    return Some(Wrong::ALeaderLacksACommittedEntry);
                }
            }
        }
    }

    /// The leader of `t` can confirm a read though a later term has a leader.
    fn confirms(&self, s: &State, t: usize) -> Option<Wrong> {
        if !self.reads || s.office[t + 1..].iter().all(|o| o.leader == 0) {
            return None;
        }
        let o = &s.office[t];
        let have = self.set(|x| {
            let a = &s.server[x];
            let says = a.marked == 0 || !self.rule.no_echo || (self.lean && self.tellable(s, x, t));
            x + 1 == o.leader as usize || (a.term as usize <= t && says)
        });
        let enough = self.majority(have, self.config(s, &o.log, o.len).0);
        enough.then_some(Wrong::AReplacedLeaderCanStillConfirmARead)
    }

    fn may_lose(&self, s: &State, x: usize) -> bool {
        let a = &s.server[x];
        let room = a.store as usize <= REBUILT && self.lost(s) < self.losses;
        room && !(self.lean && self.rule.bound && a.role == STANDS)
    }

    fn lose(&self, s: &State, x: usize) -> State {
        let (mut z, a) = (*s, s.server[x]);
        if !self.rule.bound && a.role != FOLLOWS {
            // What it stood with: a leader's own entries came after that.
            let old = a.log[..a.len as usize].iter().take_while(|&&e| e < a.term);
            let len = old.count();
            z.asked[x] = Asked {
                term: a.term,
                last: if len == 0 {
                    (0, 0)
                } else {
                    (a.log[len - 1], len as u8)
                },
                votes: a.votes,
            };
        }
        z.server[x] = Server {
            store: a.store + 1,
            marked: u8::from(self.rule.mark),
            ..Server::default()
        };
        z
    }

    /// What the leader of `t` could append now, but for a configuration: the act and the entry's kind.
    fn news(&self, s: &State, t: usize, mut f: impl FnMut(Act, u8)) {
        let o = &s.office[t];
        if !s.in_office(t) || o.len >= self.entries {
            return;
        }
        let l = o.leader as usize - 1;
        f(Act::Entry(l, t as u8), PLAIN);
        for x in 0..self.servers {
            for k in 2..2 + REBUILT as u8 {
                if o.marked[x][k as usize - 2] > 0 && !self.fenced(o, x, k).0 {
                    f(Act::Fence(l, x, k, t as u8), fence(x, k));
                }
            }
        }
    }

    /// Everything that `x` can do next by itself and that leaves it in term `least` or a later one.
    fn acts(&self, s: &State, x: usize, pre: Step, least: u8, push: &mut impl FnMut(Step, State)) {
        let a = s.server[x];
        if self.lean && a.role == STANDS {
            return;
        }
        for t in (a.term + 1).max(least)..=self.terms {
            if !self.may_vote(&a, t, a.last()) || (self.lean && s.candidates(t) > 1) {
                continue;
            }
            let mut z = *s;
            let b = &mut z.server[x];
            (b.term, b.vote, b.role, b.votes) = (t, x as u8 + 1, STANDS, 1 << x);
            if !self.rule.bound && s.asked[x].term == t {
                b.votes |= s.asked[x].votes;
            }
            push(pre.then(Act::Stand(x, t)), z);
        }
        for y in (0..self.servers).filter(|&y| y != x) {
            let free = |t: u8| {
                t >= least
                    && (a.term < t || (a.term == t && (a.vote == 0 || a.vote == y as u8 + 1)))
            };
            let grant = |z: &mut State, t: u8| {
                let b = &mut z.server[x];
                (b.term, b.vote, b.role, b.votes) = (t, y as u8 + 1, FOLLOWS, 0);
            };
            let (b, d) = (s.server[y], s.asked[y]);
            if b.role == STANDS
                && free(b.term)
                && b.votes & 1 << x == 0
                && self.may_vote(&a, b.term, b.last())
            {
                let mut z = *s;
                grant(&mut z, b.term);
                z.server[y].votes |= 1 << x;
                push(pre.then(Act::Vote(x, y, b.term)), z);
            }
            if d.term != 0
                && free(d.term)
                && d.votes & 1 << x == 0
                && self.may_vote(&a, d.term, d.last)
            {
                let mut z = *s;
                grant(&mut z, d.term);
                z.asked[y].votes |= 1 << x;
                if b.role == STANDS && b.term == d.term {
                    z.server[y].votes |= 1 << x;
                }
                push(pre.then(Act::VoteLate(x, y, d.term)), z);
            }
        }
        for t in a.term.max(least).max(1)..=self.terms {
            let o = &s.office[t as usize];
            if o.leader == 0 || o.leader as usize == x + 1 {
                continue;
            }
            let l = o.leader as usize - 1;
            let both = a.len.min(o.len) as usize;
            let same = (0..both).take_while(|&j| a.log[j] == o.log[j]).count() as u8;
            for e in if self.lean { same } else { 0 }..=o.len {
                push(pre.then(Act::Take(x, l, t, e)), s.take(x, t as usize, e));
            }
            if self.lean {
                self.news(s, t as usize, |act, kind| {
                    if kind == PLAIN || self.rule.committed {
                        let z = s.append(t as usize, kind).take(x, t as usize, o.len + 1);
                        push(pre.then(act).then(Act::Take(x, l, t, o.len + 1)), z);
                    }
                });
            }
        }
    }

    /// What `x` can do next, with the word or an entry of its own before it where it needs one.
    fn own(&self, s: &State, x: usize, pre: Step, push: &mut impl FnMut(Step, State)) {
        self.acts(s, x, pre, 0, push);
        let a = s.server[x];
        self.words(s, x, |t, j| {
            let l = s.office[t].leader as usize - 1;
            let step = pre.then(Act::Word(x, l, t as u8, j as u8 + 1));
            // In the word's own term a told store does no more than a marked one, as long as the fence
            // is committed, and in its log or no vote is given there.
            let silent = self.rule.committed && (self.rule.holds || self.rule.above);
            let (mut z, least) = (s.told(x, t), if silent { a.term + 1 } else { 0 });
            if self.rule.above {
                z.server[x].word = t as u8;
            }
            if self.lean {
                self.acts(&z, x, step, least, push);
            } else {
                push(step, z);
            }
        });
        self.under_way(s, x, pre, |z, step| self.acts(z, x, step, a.term + 1, push));
    }

    /// With [`Model::lean`] a leader appends what nobody has taken just before it leaves its office:
    /// calls `f` with one such entry, with two, and on until its log is full.
    fn under_way(&self, s: &State, x: usize, pre: Step, mut f: impl FnMut(&State, Step)) {
        let a = s.server[x];
        if !self.lean || a.role != LEADS || !s.in_office(a.term as usize) {
            return;
        }
        let (mut z, mut step) = (*s, pre);
        while z.office[a.term as usize].len < self.entries {
            z = z.append(a.term as usize, PLAIN);
            step = step.then(Act::Entry(x, a.term));
            f(&z, step);
        }
    }

    /// Each state that comes next, with the step to it and what is wrong with it.
    fn successors(&self, s: &State, out: &mut Vec<(Step, State, Option<Wrong>)>) {
        out.clear();
        let mut push = |step: Step, mut z: State| {
            if z != *s {
                let wrong = self.after(&mut z);
                out.push((step, z, wrong));
            }
        };
        for x in 0..self.servers {
            self.own(s, x, NOTHING, &mut push);
            if self.may_lose(s, x) {
                let mut lose = |s: &State, pre: Step| {
                    let (step, z) = (pre.then(Act::Lose(x)), self.lose(s, x));
                    if self.lean && self.rule.bound {
                        self.own(&z, x, step, &mut push);
                    } else {
                        push(step, z);
                    }
                };
                lose(s, NOTHING);
                self.under_way(s, x, NOTHING, lose);
            }
        }
        for t in 1..=self.terms as usize {
            self.news(s, t, |act, kind| {
                if !self.lean || (kind != PLAIN && !self.rule.committed) {
                    push(NOTHING.then(act), s.append(t, kind));
                }
            });
            let o = &s.office[t];
            if !s.in_office(t) || o.len >= self.entries {
                continue;
            }
            // The next configuration goes in once the last one is committed, and waits for nothing else.
            let (config, at) = self.config(s, &o.log, o.len);
            if config < self.configs && o.commit >= at {
                let act = Act::Config(o.leader as usize - 1, config + 1, t as u8);
                push(NOTHING.then(act), s.append(t, CONFIGS + config));
            }
        }
    }

    /// Whether somebody stands who can win no more.
    fn doomed(&self, s: &State) -> bool {
        let left = self.lost(s) < self.losses;
        (0..self.servers)
            .filter(|&x| s.server[x].role == STANDS)
            .any(|x| {
                let a = &s.server[x];
                let may = self.set(|y| {
                    let b = &s.server[y];
                    let free = b.vote == 0 || b.vote == x as u8 + 1;
                    left || a.votes & 1 << y != 0 || b.term < a.term || (b.term == a.term && free)
                });
                !self.majority(may, self.config(s, &a.log, a.len).0)
            })
    }

    /// Forgets what no later event can ask for.
    fn tidy(&self, s: &mut State) {
        let left = self.losses - self.lost(s);
        let one = self.rule.named && self.rule.per_store && self.rule.committed;
        for t in 1..=self.terms as usize {
            if s.office[t].leader == 0 {
                continue;
            }
            let here = s.in_office(t);
            for j in 0..s.office[t].len as usize {
                let Some((y, k)) = fence_of(s.office[t].kind[j]) else {
                    continue;
                };
                let over = s.server[y].store > k || s.server[y].marked == 0;
                let heard = here && s.office[t].marked[y][k as usize - 2] > 0;
                if self.lean && one && over && !heard {
                    s.office[t].kind[j] = PLAIN;
                }
            }
            let (o, servers) = (s.office[t], &s.server[..self.servers]);
            if !here {
                let gone = left == 0 && servers.iter().all(|a| a.term as usize > t);
                let z = &mut s.office[t];
                (z.acked, z.marked) = Default::default();
                if gone {
                    let kind = o.kind.map(|k| if k >= CONFIGS { k } else { 0 });
                    *z = Office {
                        kind,
                        ..Office::default()
                    };
                } else if self.lean {
                    let said = (0..o.commit as usize)
                        .rev()
                        .find(|&j| fence_of(o.kind[j]).is_some());
                    z.commit = said.map_or(0, |j| j as u8 + 1);
                }
                continue;
            }
            for x in 0..self.servers {
                if o.acked[x] <= o.commit {
                    s.office[t].acked[x] = 0;
                }
                for k in 0..REBUILT {
                    if (1..=o.commit + 1).contains(&o.marked[x][k]) {
                        s.office[t].marked[x][k] = u8::from(!self.fenced(&o, x, k as u8 + 2).0);
                    }
                }
            }
        }
        for x in 0..self.servers {
            let (a, d) = (s.server[x], s.asked[x]);
            if self.rule.bound && a.vote != 0 && left == 0 {
                let b = &s.server[a.vote as usize - 1];
                if !(b.term < a.term || (b.role == STANDS && b.term == a.term)) {
                    s.server[x].vote = x as u8 + 1;
                }
            }
            if left == 0 && (a.term > d.term || (a.term == d.term && a.role != STANDS)) {
                s.asked[x] = Asked::default();
            }
        }
    }

    /// Orders the servers by what they hold, so that states that differ only in names are one state.
    /// Where two servers look alike here and are not, one state can count twice. That costs time and
    /// hides nothing. So from four servers on the number of states hangs on the hash as well: D-321 has
    /// how much. The servers that a change takes out and in keep their places.
    #[expect(
        clippy::needless_range_loop,
        reason = "a server is its number in every array"
    )]
    fn order(&self, s: &State) -> [usize; SERVERS] {
        let all = |of: &[u8]| of.iter().fold(0u64, |m, &v| m << 4 | u64::from(v));
        let mut one = [0u64; SERVERS];
        for x in 0..self.servers {
            let (a, d) = (&s.server[x], &s.asked[x]);
            let vote = if a.vote == x as u8 + 1 {
                1
            } else {
                u8::from(a.vote != 0) * 2
            };
            let mut h = mix(
                all(&[a.word, a.store, a.term, a.role, a.marked, a.len, vote]),
                all(&a.log),
            );
            h = mix(h, all(&[d.term, d.last.0, d.last.1]));
            for t in 1..=self.terms as usize {
                let o = &s.office[t];
                let leads = u8::from(o.leader == x as u8 + 1);
                h = mix(h, all(&[leads, o.acked[x], o.marked[x][0], o.marked[x][1]]));
                for j in 0..o.len as usize {
                    if let Some((y, k)) = fence_of(o.kind[j]).filter(|f| f.0 == x) {
                        debug_assert_eq!(y, x);
                        h = mix(h, all(&[t as u8, j as u8, k]) | 1 << 20);
                    }
                }
            }
            one[x] = h;
        }
        let mut two = [(0u8, 0u64, 0usize); SERVERS];
        for x in 0..self.servers {
            let a = &s.server[x];
            let mut h = one[x];
            if a.vote != 0 && a.vote != x as u8 + 1 {
                h = mix(h, one[a.vote as usize - 1]);
            }
            let mut sum = 0u64;
            for y in 0..self.servers {
                for (n, votes) in [(1, s.server[y].votes), (2, s.asked[y].votes)] {
                    if votes & 1 << x != 0 {
                        sum = sum.wrapping_add(mix(one[y], n));
                    }
                }
            }
            let class = if self.configs == 0 || x < 2 {
                0
            } else {
                x as u8
            };
            two[x] = (class, mix(h, sum), x);
        }
        two[..self.servers].sort_unstable();
        let mut to = [0; SERVERS];
        for (place, &(_, _, x)) in two[..self.servers].iter().enumerate() {
            to[x] = place;
        }
        to
    }

    #[expect(
        clippy::needless_range_loop,
        reason = "a server is its number in every array"
    )]
    fn rename(&self, s: &State, to: &[usize; SERVERS]) -> State {
        let mask = |m: u8| {
            (0..self.servers)
                .filter(|&x| m & 1 << x != 0)
                .fold(0, |r, x| r | 1 << to[x])
        };
        let name = |v: u8| {
            if v == 0 {
                0
            } else {
                to[v as usize - 1] as u8 + 1
            }
        };
        let mut z = *s;
        for x in 0..self.servers {
            let (a, d) = (s.server[x], s.asked[x]);
            z.server[to[x]] = Server {
                vote: name(a.vote),
                votes: mask(a.votes),
                ..a
            };
            z.asked[to[x]] = Asked {
                votes: mask(d.votes),
                ..d
            };
        }
        for t in 1..=self.terms as usize {
            let (o, p) = (&s.office[t], &mut z.office[t]);
            p.leader = name(o.leader);
            for x in 0..self.servers {
                (p.acked[to[x]], p.marked[to[x]]) = (o.acked[x], o.marked[x]);
            }
            for j in 0..PLACES {
                if let Some((x, k)) = fence_of(o.kind[j]) {
                    p.kind[j] = fence(to[x], k);
                }
            }
        }
        z
    }

    /// Calls `f` on each number of the state, all below 16, in one order for writing and for reading.
    fn visit(&self, s: &mut State, mut f: impl FnMut(&mut u8)) {
        let places = self.entries as usize;
        let wide = |v: &mut u8, f: &mut dyn FnMut(&mut u8)| {
            let (mut low, mut high) = (*v & 15, *v >> 4);
            f(&mut low);
            f(&mut high);
            *v = low | high << 4;
        };
        for a in &mut s.server[..self.servers] {
            for v in [
                &mut a.store,
                &mut a.term,
                &mut a.vote,
                &mut a.role,
                &mut a.marked,
                &mut a.len,
            ] {
                f(v);
            }
            if self.rule.above {
                f(&mut a.word);
            }
            wide(&mut a.votes, &mut f);
            a.log[..places].iter_mut().for_each(&mut f);
        }
        for o in &mut s.office[1..=self.terms as usize] {
            for v in [&mut o.leader, &mut o.len, &mut o.commit] {
                f(v);
            }
            o.log[..places].iter_mut().for_each(&mut f);
            o.kind[..places].iter_mut().for_each(&mut f);
            o.acked[..self.servers].iter_mut().for_each(&mut f);
            for m in &mut o.marked[..self.servers] {
                m.iter_mut().take(self.losses as usize).for_each(&mut f);
            }
        }
        f(&mut s.committed);
        s.entry[..places].iter_mut().for_each(&mut f);
        s.by[..places].iter_mut().for_each(&mut f);
        if !self.rule.bound {
            for d in &mut s.asked[..self.servers] {
                for v in [&mut d.term, &mut d.last.0, &mut d.last.1] {
                    f(v);
                }
                wide(&mut d.votes, &mut f);
            }
        }
    }

    /// Writes the state behind what `to` holds, two numbers in a byte.
    fn pack(&self, s: &State, to: &mut Vec<u8>) {
        let (mut held, mut copy) = (None, *s);
        self.visit(&mut copy, |v| {
            debug_assert!(*v < 16);
            match held.take() {
                None => held = Some(*v),
                Some(low) => to.push(low | *v << 4),
            }
        });
        to.extend(held);
    }

    fn unpack(&self, from: &[u8]) -> State {
        let (mut s, mut at) = (State::default(), 0);
        self.visit(&mut s, |v| {
            *v = from[at / 2] >> (4 * (at % 2)) & 15;
            at += 1;
        });
        s
    }

    /// Tries the orders from `start`, the shorter ones first, until one is wrong or none is left.
    fn search(&self, start: &State) -> Found {
        let (mut level, mut next, mut list) = (Vec::new(), Vec::new(), Vec::new());
        self.pack(start, &mut level);
        let size = level.len();
        let mut seen = Seen::new();
        seen.is_new(digest(&level));
        // For each state, in the order in which they were found, the one before it and which of its
        // successors this one is.
        let mut from = vec![(0u32, 0u16)];
        let (mut depth, mut first) = (0, 0);
        while !level.is_empty() {
            for (i, packed) in level.chunks_exact(size).enumerate() {
                self.successors(&self.unpack(packed), &mut list);
                for (n, (_, z, wrong)) in list.iter_mut().enumerate() {
                    let way = ((first + i) as u32, n as u16);
                    if wrong.is_some() {
                        let course = self.course(start, &from, way);
                        return Found {
                            states: from.len(),
                            depth: depth + 1,
                            wrong: *wrong,
                            course,
                        };
                    }
                    self.tidy(z);
                    if self.lean && self.doomed(z) {
                        continue;
                    }
                    let end = next.len();
                    self.pack(&self.rename(z, &self.order(z)), &mut next);
                    if seen.is_new(digest(&next[end..])) {
                        from.push(way);
                    } else {
                        next.truncate(end);
                    }
                }
            }
            first += level.len() / size;
            depth += usize::from(!next.is_empty());
            level.clear();
            std::mem::swap(&mut level, &mut next);
        }
        Found {
            states: from.len(),
            depth,
            wrong: None,
            course: Vec::new(),
        }
    }

    /// The events on the way to a state, with the names that the servers had at the start.
    fn course(&self, start: &State, from: &[(u32, u16)], last: (u32, u16)) -> Vec<Act> {
        let (mut path, mut at) = (vec![last.1], last.0 as usize);
        while at != 0 {
            path.push(from[at].1);
            at = from[at].0 as usize;
        }
        let (mut s, mut list, mut course) = (*start, Vec::new(), Vec::new());
        let mut names: [usize; SERVERS] = std::array::from_fn(|x| x);
        for &n in path.iter().rev() {
            self.successors(&s, &mut list);
            let (step, mut z, _) = list[n as usize];
            course.extend(step.acts[..step.n].iter().map(|act| act.named(&names)));
            self.tidy(&mut z);
            let (to, old) = (self.order(&z), names);
            for x in 0..self.servers {
                names[to[x]] = old[x];
            }
            s = self.rename(&z, &to);
        }
        course
    }

    /// The state after a course, each event on its own.
    fn follow(&self, course: &[Act]) -> State {
        let each = Model {
            lean: false,
            ..*self
        };
        let (mut s, mut list) = (each.empty(), Vec::new());
        for act in course {
            each.successors(&s, &mut list);
            let found = list.iter().find(|(step, _, _)| step.acts[0] == *act);
            let Some(&(_, z, wrong)) = found else {
                panic!("nothing of this kind can happen: {act}")
            };
            assert_eq!(wrong, None, "{act}");
            s = z;
        }
        s
    }

    /// Searches from the end of a course, and says what came out.
    fn report(&self, start: &[Act]) -> Found {
        let found = self.search(&self.follow(start));
        println!(
            "{self:?}: {:?}, {} states, depth {}",
            found.wrong, found.states, found.depth
        );
        for (i, act) in start.iter().chain(&found.course).enumerate() {
            println!("  {}. {act}", i + 1);
        }
        found
    }
}

struct Found {
    states: usize,
    depth: usize,
    /// What is wrong at the end of the course, and nothing where none was left.
    wrong: Option<Wrong>,
    course: Vec<Act>,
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

/// Whether this tier has a thousand seeds or more. These build their tests optimized and have the
/// time for the larger groups. Nothing here depends on a seed.
fn at_night() -> bool {
    seeds() >= 1_000
}

fn seeds() -> u64 {
    let seeds = std::env::var("ANANKE_SEEDS");
    seeds.map_or(20, |seeds| seeds.parse().expect("ANANKE_SEEDS is a number"))
}

/// The whole rule on a group: no order that is tried is wrong. There are this many states: a
/// search that leaves something out comes to another number.
fn holds(model: Model, states: usize) {
    let found = model.report(&[]);
    assert_eq!(found.wrong, None);
    assert_eq!(found.states, states, "the number of states");
}

/// The rule without one of its parts: the shortest way to what goes wrong then.
fn breaks(model: Model, wrong: Wrong) -> Vec<Act> {
    let found = model.report(&[]);
    assert_eq!(found.wrong, Some(wrong), "{:?}", model.rule);
    found.course
}

/// D takes C's place, and one store is lost.
const CHANGE: Model = Model {
    servers: 4,
    terms: 2,
    losses: 1,
    configs: 2,
    ..THREE
};

/// Five servers and two terms.
const FIVE: Model = Model {
    servers: 5,
    terms: 2,
    ..THREE
};

#[test]
fn the_rule_holds_on_three_servers() {
    holds(Model { losses: 1, ..THREE }, 295_779);
    holds(Model { terms: 2, ..THREE }, 149_986);
    // CI's shard without optimization takes 256 s for this one, and its gate 21 s on the same head.
    if seeds() != 100 {
        holds(THREE, 3_833_964);
    }
}

#[test]
fn the_rule_holds_with_four_entries() {
    if at_night() {
        holds(
            Model {
                entries: 4,
                ..THREE
            },
            20_774_487,
        );
    }
}

#[test]
fn the_rule_holds_beside_a_change_of_the_voters() {
    if at_night() {
        holds(CHANGE, 14_427_915);
    }
}

#[test]
fn the_rule_holds_on_five_servers() {
    if at_night() {
        holds(FIVE, 32_097_402);
    }
}

#[test]
fn without_the_mark_two_lead_one_term() {
    let rule = Rule {
        mark: false,
        ..WHOLE
    };
    breaks(Model { rule, ..THREE }, Wrong::TwoLeadersInOneTerm);
}

#[test]
fn without_the_fence_a_leader_lacks_an_entry() {
    let rule = Rule {
        fence: false,
        ..WHOLE
    };
    breaks(Model { rule, ..THREE }, Wrong::ALeaderLacksACommittedEntry);
}

#[test]
fn a_word_before_the_commit_lets_a_replaced_leader_read() {
    let rule = Rule {
        committed: false,
        ..WHOLE
    };
    breaks(
        Model { rule, ..THREE },
        Wrong::AReplacedLeaderCanStillConfirmARead,
    );
}

#[test]
fn a_word_without_a_name_lets_a_replaced_leader_read() {
    let rule = Rule {
        named: false,
        ..WHOLE
    };
    breaks(
        Model { rule, ..THREE },
        Wrong::AReplacedLeaderCanStillConfirmARead,
    );
}

#[test]
fn one_fence_for_a_server_lets_a_replaced_leader_read() {
    let rule = Rule {
        per_store: false,
        ..WHOLE
    };
    breaks(
        Model { rule, ..THREE },
        Wrong::AReplacedLeaderCanStillConfirmARead,
    );
}

#[test]
fn a_marked_store_that_votes_makes_two_leaders() {
    let rule = Rule {
        silent: false,
        ..WHOLE
    };
    breaks(Model { rule, ..THREE }, Wrong::TwoLeadersInOneTerm);
}

#[test]
fn a_marked_store_that_echoes_lets_a_replaced_leader_read() {
    let rule = Rule {
        no_echo: false,
        ..WHOLE
    };
    breaks(
        Model { rule, ..THREE },
        Wrong::AReplacedLeaderCanStillConfirmARead,
    );
}

/// This part is for a change of the voters: on three servers without one nothing goes wrong. The row
/// leaves out that a store holds its fence when it is told. It keeps, by [`Rule::above`], that a told
/// store does not vote in the term of its word, which the rule that is built has from the fence. So
/// it is not that rule with one line less. Without this too the search comes to two leaders in the
/// word's own term, where the second is no voter yet, and the core never lets such a server stand.
#[test]
fn a_word_to_a_store_without_its_fence_makes_a_leader_that_lacks_an_entry() {
    let rule = Rule {
        holds: false,
        above: true,
        ..WHOLE
    };
    breaks(Model { rule, ..CHANGE }, Wrong::ALeaderLacksACommittedEntry);
}

/// Of five servers A leads term 1, and D has voted for C in term 2. C's answer is slow, both lose
/// their stores, and both of the next ones are told.
const SLOW_ANSWER: [Act; 19] = [
    Act::Stand(0, 1),
    Act::Vote(1, 0, 1),
    Act::Vote(3, 0, 1),
    Act::Stand(2, 2),
    Act::Vote(3, 2, 2),
    Act::Lose(2),
    Act::Take(2, 0, 1, 0),
    Act::Fence(0, 2, 2, 1),
    Act::Take(1, 0, 1, 1),
    Act::Take(4, 0, 1, 1),
    Act::Take(2, 0, 1, 1),
    Act::Word(2, 0, 1, 1),
    Act::Lose(3),
    Act::Take(3, 0, 1, 0),
    Act::Fence(0, 3, 2, 1),
    Act::Take(1, 0, 1, 2),
    Act::Take(2, 0, 1, 2),
    Act::Take(3, 0, 1, 2),
    Act::Word(3, 0, 1, 2),
];

/// No search from the start gets here: on five servers the way is too long, and on fewer there is
/// none. So both rules go on from the same course.
#[test]
fn an_answer_for_a_lost_store_makes_a_leader_that_lacks_an_entry() {
    let found = FIVE.report(&SLOW_ANSWER);
    assert_eq!((found.wrong, found.states), (None, 7_558));
    let rule = Rule {
        bound: false,
        ..WHOLE
    };
    let loose = Model {
        rule,
        reads: false,
        ..FIVE
    };
    assert_eq!(
        loose.report(&SLOW_ANSWER).wrong,
        Some(Wrong::ALeaderLacksACommittedEntry)
    );
}

/// Searches from the end of a course with [`Model::lean`] and without it: both come to something
/// wrong, or neither does.
fn compare(lean: Model, start: &[Act]) {
    let all = Model {
        lean: false,
        ..lean
    };
    let (short, long) = (lean.report(start), all.report(start));
    assert_eq!(
        short.wrong.is_some(),
        long.wrong.is_some(),
        "hidden: {lean:?}"
    );
}

/// What [`Model::lean`] leaves out hides no fault: with it and without it each rule comes to
/// something wrong, or neither does. That both come to the same fault is not asked.
///
/// The sizes show nothing for two of the rules, since neither search comes to a fault there: an
/// answer that is not bound, and a store that is told without its fence and votes in later terms
/// alone. So the first is compared from the course of the slow answer, and the second beside the
/// change of the voters. That one takes four million states and runs from a thousand seeds on: below
/// that the comparison shows nothing for it.
#[test]
fn the_reductions_hide_no_fault() {
    let mut sizes = vec![(3, 2, 2, 1, 0), (3, 2, 2, 2, 0)];
    if at_night() {
        sizes.extend([
            (4, 2, 2, 1, 1),
            (3, 2, 3, 2, 0),
            (3, 3, 2, 2, 0),
            (3, 2, 3, 1, 2),
            (4, 2, 2, 2, 0),
        ]);
    }
    let rules = [
        WHOLE,
        Rule {
            mark: false,
            ..WHOLE
        },
        Rule {
            fence: false,
            ..WHOLE
        },
        Rule {
            committed: false,
            ..WHOLE
        },
        Rule {
            per_store: false,
            ..WHOLE
        },
        Rule {
            named: false,
            ..WHOLE
        },
        Rule {
            holds: false,
            ..WHOLE
        },
        Rule {
            holds: false,
            above: true,
            ..WHOLE
        },
        Rule {
            bound: false,
            ..WHOLE
        },
        Rule {
            silent: false,
            ..WHOLE
        },
        Rule {
            no_echo: false,
            ..WHOLE
        },
    ];
    for (servers, terms, entries, losses, configs) in sizes {
        for rule in rules {
            let lean = Model {
                rule,
                servers,
                terms,
                entries,
                losses,
                configs,
                reads: true,
                lean: true,
            };
            compare(lean, &[]);
        }
    }
    compare(FIVE, &SLOW_ANSWER);
    let rule = Rule {
        bound: false,
        ..WHOLE
    };
    let loose = Model {
        rule,
        reads: false,
        ..FIVE
    };
    compare(loose, &SLOW_ANSWER);
    if at_night() {
        let rule = Rule {
            holds: false,
            above: true,
            ..WHOLE
        };
        compare(Model { rule, ..CHANGE }, &[]);
    }
}

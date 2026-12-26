//! The Raft folds of `ananke_raft::invariants` as they were before D-NNN, for the comparison in
//! `sim/tests/steps.rs`: taken word for word from the commit before it, without the comments,
//! and without the parts of check 13 that read the delivered answers. They keep their state in
//! the counting maps, so that one counter reads both.

use ananke_env::{ApplyEffect, TraceEvent};
use ananke_raft::invariants::{Group, IncomingJudged, Traced};
use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};
use ananke_raft::{Index, Term};

pub static SPOKE: [std::sync::atomic::AtomicU64; 9] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 9];

pub fn spoke(at: usize) {
    SPOKE[at].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

type Log = BTreeMap<Index, (Term, u64)>;
type Config = (Vec<u64>, Option<Vec<u64>>);
#[derive(Default)]
struct Logs {
    logs: BTreeMap<(Group, u64), Log>,
    floor: BTreeMap<(Group, u64), (Index, Term)>,
}

impl Logs {
    fn replay(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            } => {
                self.logs
                    .entry((*range, *server))
                    .or_default()
                    .insert(*index, (*entry_term, *hash));
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                self.logs
                    .entry((*range, *server))
                    .or_default()
                    .retain(|&index, _| index < *from_index);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                taken,
            } => {
                self.snapshot(*range, *server, *last_index, *last_term, !*taken)?;
            }
            TraceEvent::RangeCreated {
                range,
                floor_index,
                floor_term,
                ..
            } => {
                if let Some(server) = traced.node {
                    self.logs.remove(&(*range, server));
                    self.snapshot(*range, server, *floor_index, *floor_term, true)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn snapshot(
        &mut self,
        group: Group,
        server: u64,
        last_index: Index,
        last_term: Term,
        replaces: bool,
    ) -> Result<(), String> {
        for (&(other_group, other), &(index, term)) in &self.floor {
            if other_group == group && index == last_index && term != last_term {
                return Err(format!(
                    "log matching: server {server}'s snapshot at index {last_index} of group {group} has term {last_term} but server {other}'s snapshot there has term {term}"
                ));
            }
        }
        let floor = self.floor.entry((group, server)).or_default();
        if replaces {
            *floor = (last_index, last_term);
            self.logs
                .entry((group, server))
                .or_default()
                .retain(|&index, _| index > last_index);
        } else if last_index >= floor.0 {
            *floor = (last_index, last_term);
        }
        Ok(())
    }

    fn log(&self, group: Group, server: u64) -> Option<&Log> {
        self.logs.get(&(group, server))
    }
    fn floor_of(&self, group: Group, server: u64) -> Index {
        self.floor
            .get(&(group, server))
            .map_or(0, |&(index, _)| index)
    }
    fn holds(&self, group: Group, server: u64, index: Index, entry: (Term, u64)) -> bool {
        if self.floor_of(group, server) >= index {
            return true;
        }
        self.logs
            .get(&(group, server))
            .is_some_and(|log| log.get(&index) == Some(&entry))
    }
    fn at(&self, group: Group, server: u64, index: Index) -> Cell {
        if index <= self.floor_of(group, server) || index == 0 {
            return Cell::Covered;
        }
        match self
            .logs
            .get(&(group, server))
            .and_then(|log| log.get(&index))
        {
            Some(&entry) => Cell::Entry(entry),
            None => Cell::Absent,
        }
    }
    fn servers(&self, group: Group) -> BTreeSet<u64> {
        self.logs
            .keys()
            .chain(self.floor.keys())
            .filter(|(g, _)| *g == group)
            .map(|&(_, server)| server)
            .collect()
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cell {
    Entry((Term, u64)),
    Covered,
    Absent,
}

impl Cell {
    fn agrees(self, other: Cell) -> bool {
        match (self, other) {
            (Cell::Covered, _) | (_, Cell::Covered) => true,
            (Cell::Entry(a), Cell::Entry(b)) => a == b,
            (Cell::Absent, Cell::Absent) => true,
            (Cell::Entry(_), Cell::Absent) | (Cell::Absent, Cell::Entry(_)) => false,
        }
    }
}
fn held(log: Option<&Log>, floor: Index, index: Index, entry: (Term, u64)) -> bool {
    log.and_then(|log| log.get(&index))
        .map_or(floor >= index, |&shown| shown == entry)
}
#[derive(Clone, Copy, PartialEq, Eq)]
struct AppliedEntry {
    term: Term,
    hash: u64,
    effect: Option<ApplyEffect>,
}
#[derive(Default)]
struct Applied {
    by_index: BTreeMap<(Group, Index), AppliedEntry>,
    last: BTreeMap<(Group, u64), Index>,
}

impl Applied {
    fn record(
        &mut self,
        group: Group,
        server: u64,
        index: Index,
        entry: AppliedEntry,
    ) -> Result<(), String> {
        let previous = self.last.get(&(group, server)).copied().unwrap_or(0);
        if index != previous + 1 {
            return Err(format!(
                "state machine safety: server {server} applied index {index} of group {group} after {previous}"
            ));
        }
        self.last.insert((group, server), index);
        let Some(other) = self.by_index.get(&(group, index)).copied() else {
            self.by_index.insert((group, index), entry);
            return Ok(());
        };
        if (other.term, other.hash) != (entry.term, entry.hash) {
            return Err(format!(
                "state machine safety: index {index} of group {group} was applied as term {} payload {:#x} on one server and term {} payload {:#x} on server {server}",
                other.term, other.hash, entry.term, entry.hash
            ));
        }
        match (other.effect, entry.effect) {
            (Some(one), Some(another)) if one != another => {
                return Err(format!(
                    "state machine safety: index {index} of group {group} was applied to effect {} on one server and {} on server {server}",
                    one.as_str(),
                    another.as_str()
                ));
            }
            (None, Some(_)) => {
                self.by_index.insert((group, index), entry);
            }
            _ => {}
        }
        Ok(())
    }
}
struct Held {
    log: Log,
    floor: Index,
}
#[derive(Default)]
struct Loss {
    could_vote: bool,
    stores: Vec<Held>,
    since: BTreeMap<u64, (Term, Index)>,
    cleared: Option<Term>,
}
type Verdict = Option<String>;
#[derive(Default)]
struct Verdicts {
    election_safety: Verdict,
    log_matching: Verdict,
    leader_completeness: Verdict,
    commit_by_current_term: Verdict,
    committed_never_truncated: Verdict,
    state_machine_safety: Verdict,
    commit_majority: Verdict,
    incoming_voters: Verdict,
}
type Reach = BTreeMap<Term, Index>;
#[derive(Default)]
struct Took {
    now: Option<Term>,
    incarnation: Option<u64>,
    here: Reach,
    crashed: Option<Reach>,
    gone: Vec<(Option<u64>, Reach)>,
    no_store: BTreeSet<Term>,
    before_an_answer: BTreeMap<Term, usize>,
    last_answer_from_none: BTreeSet<Term>,
}

impl Took {
    fn took(&mut self, term: Term, index: Index) {
        if self.crashed.is_some() || self.now.is_none_or(|now| now <= term) {
            let reach = self.here.entry(term).or_default();
            *reach = index.max(*reach);
        }
    }
    fn cut(&mut self, from: Index) {
        for (_, reach) in self.here.range_mut(self.now.unwrap_or(0)..) {
            *reach = from.saturating_sub(1).min(*reach);
        }
    }
    fn crash(&mut self) {
        let here = std::mem::take(&mut self.here);
        self.crashed.get_or_insert(here);
    }
    fn ended(&mut self) {
        let here = std::mem::take(&mut self.here);
        let took = self.crashed.take().unwrap_or(here);
        self.gone.push((self.incarnation, took));
        self.now = None;
    }
    fn recovered(&mut self, term: Term, incarnation: u64) {
        if self.crashed.is_some() || self.now.is_none() {
            self.here.retain(|of, _| *of >= term);
        }
        if let Some(crashed) = self.crashed.take() {
            if self.incarnation.is_some_and(|last| last != incarnation) {
                self.gone.push((self.incarnation, crashed));
            } else {
                let left = crashed.into_iter().filter(|(of, _)| *of < term);
                self.here.extend(left);
            }
        }
        self.now = Some(term);
        self.incarnation = Some(incarnation);
    }
    fn forget(&mut self, term: Term) {
        self.here.remove(&term);
        for (_, reach) in &mut self.gone {
            reach.remove(&term);
        }
        if let Some(crashed) = &mut self.crashed {
            crashed.remove(&term);
        }
        self.no_store.remove(&term);
        self.last_answer_from_none.remove(&term);
    }
    fn heard(&mut self, term: Term, incarnation: u64) {
        if incarnation == 0 {
            self.no_store.insert(term);
            return;
        }
        self.no_store.remove(&term);
        let earlier = self.before(incarnation);
        for (_, reach) in &mut self.gone[..earlier] {
            reach.remove(&term);
        }
    }
    fn before(&self, incarnation: u64) -> usize {
        let ended = |(store, _): &(Option<u64>, Reach)| *store == Some(incarnation);
        let ended = self.gone.iter().position(ended);
        ended.unwrap_or(self.gone.len())
    }
    fn reach(&self, term: Term) -> Index {
        self.reach_of(term, 0, self.no_store.contains(&term))
    }
    fn reach_by_answers(&self, term: Term) -> Index {
        let before = self.before_an_answer.get(&term).copied().unwrap_or(0);
        let none = [&self.no_store, &self.last_answer_from_none];
        self.reach_of(term, before, none.iter().any(|terms| terms.contains(&term)))
    }
    fn reach_of(&self, term: Term, skip: usize, none: bool) -> Index {
        let there = [Some(&self.here), self.crashed.as_ref()];
        let gone = self.gone.iter().skip(skip).map(|(_, reach)| reach);
        let gone = gone.filter(|_| !none);
        there
            .into_iter()
            .flatten()
            .chain(gone)
            .filter_map(|reach| reach.get(&term))
            .fold(0, |longest, &index| index.max(longest))
    }
}
struct Accepted {
    term: Term,
    voters: Vec<u64>,
    rounds: BTreeMap<u64, Index>,
}
#[derive(Default)]
struct IncomingVoters {
    minimum_ticks: u64,
    has_deliveries: bool,
    changes: BTreeMap<(Group, u64), Accepted>,
    dropped: BTreeMap<(Group, u64), (Term, BTreeSet<u64>)>,
    took: BTreeMap<(Group, u64), Took>,
    judged: IncomingJudged,
}

impl IncomingVoters {
    fn follow(&mut self, traced: Traced<'_>) {
        match traced.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } => self.replica(*range, *server).took(*entry_term, *index),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                ..
            } => self.replica(*range, *server).took(*last_term, *last_index),
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => self.replica(*range, *server).cut(*from_index),
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                ..
            } => self.replica(*range, *server).now = Some(*term),
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                incarnation,
                ..
            } => self.replica(*range, *server).recovered(*term, *incarnation),
            TraceEvent::NodeCrashed { node } => {
                self.each_of(u64::from(node.get())).for_each(Took::crash);
            }
            TraceEvent::RaftRefused { server, .. } => self.each_of(*server).for_each(Took::ended),
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.replica(*range, server).ended();
                }
            }
            TraceEvent::RangeCreated {
                range,
                incarnation,
                floor_index,
                floor_term,
                ..
            } => {
                if let Some(server) = traced.node {
                    let replica = self.replica(*range, server);
                    replica.ended();
                    replica.incarnation = Some(*incarnation);
                    replica.took(*floor_term, *floor_index);
                }
            }
            _ => {}
        }
    }

    fn replica(&mut self, group: Group, server: u64) -> &mut Took {
        self.took.entry((group, server)).or_default()
    }
    fn each_of(&mut self, node: u64) -> impl Iterator<Item = &mut Took> {
        self.took
            .iter_mut()
            .filter(move |((_, server), _)| *server == node)
            .map(|(_, took)| took)
    }
    fn accepted(&mut self, group: Group, leader: u64, term: Term, voters: &[u64]) {
        if let Some((_, dropped)) = self.dropped.get_mut(&(group, leader)) {
            dropped.retain(|server| !voters.contains(server));
        }
        let change = self.changes.get(&(group, leader));
        if change.is_some_and(|change| change.term == term && change.voters == voters) {
            return;
        }
        let change = Accepted {
            term,
            voters: voters.to_vec(),
            rounds: BTreeMap::new(),
        };
        self.changes.insert((group, leader), change);
        for (_, took) in self.took.range_mut((group, 0)..=(group, u64::MAX)) {
            took.forget(term);
        }
    }
    fn given_up(
        &mut self,
        (group, leader): (Group, u64),
        term: Term,
        voters: &[u64],
        silent: u64,
    ) -> Result<(), String> {
        let open = self.changes.remove(&(group, leader));
        if !open.is_some_and(|change| change.term == term && change.voters == voters) {
            spoke(1);
            return Err(format!(
                "incoming voters: leader {leader} gave up a change of group {group} to {voters:?} in term {term} that it had not accepted"
            ));
        }
        let (of, dropped) = self.dropped.entry((group, leader)).or_default();
        if *of != term {
            *of = term;
            dropped.clear();
        }
        dropped.insert(silent);
        spoke(0);
        Ok(())
    }
    fn answered(
        &self,
        (group, leader): (Group, Option<u64>),
        follower: u64,
        leaders: &BTreeMap<(Group, u64), Term>,
    ) -> Result<(), String> {
        let Some(key) = leader.map(|leader| (group, leader)) else {
            spoke(2);
            return Ok(());
        };
        match self.dropped.get(&key) {
            Some((term, dropped))
                if leaders.get(&key) == Some(term) && dropped.contains(&follower) =>
            {
                spoke(5);
                Err(format!(
                    "incoming voters: leader {} took an answer of {follower} in group {group} in term {term} after it had given up the change that was to add it",
                    key.1
                ))
            }
            found => {
                spoke(3 + usize::from(found.is_some()));
                Ok(())
            }
        }
    }
    fn reached(&mut self, group: Group, learner: u64, term: Term, target: Index) -> bool {
        let took = self.took.get(&(group, learner));
        self.judged.voters += 1;
        self.judged.gone_on +=
            usize::from(took.and_then(|took| took.now).is_some_and(|now| now > term));
        took.is_some_and(|took| took.reach(term) >= target)
    }
    fn reached_by_answers(&self, group: Group, learner: u64, term: Term, target: Index) -> bool {
        let took = self.took.get(&(group, learner));
        took.is_some_and(|took| took.reach_by_answers(term) >= target)
    }
    fn push(
        &mut self,
        traced: Traced<'_>,
        leaders: &BTreeMap<(Group, u64), Term>,
        logs: &Logs,
    ) -> Result<(), String> {
        self.follow(traced);
        if let TraceEvent::RaftMatchStarted {
            range, follower, ..
        }
        | TraceEvent::RaftProgressReset {
            range, follower, ..
        }
        | TraceEvent::RaftFenced {
            range, follower, ..
        }
        | TraceEvent::RaftLearnerRound {
            range,
            learner: follower,
            ..
        } = traced.event
        {
            self.answered((*range, traced.node), *follower, leaders)?;
        }
        match traced.event {
            TraceEvent::RaftChangeGivenUp {
                range,
                voters,
                silent,
                term,
            } => {
                if let Some(leader) = traced.node {
                    self.given_up((*range, leader), *term, voters, *silent)?;
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                if let Some(leader) = traced.node {
                    self.accepted(*range, leader, *term, voters);
                }
            }
            TraceEvent::RaftLearnerRound {
                range,
                learner,
                to_index,
                ticks,
                caught_up: true,
                ..
            } if *ticks < self.minimum_ticks => {
                if let Some(leader) = traced.node
                    && let Some(change) = self.changes.get_mut(&(*range, leader))
                    && leaders.get(&(*range, leader)) == Some(&change.term)
                {
                    change.rounds.insert(*learner, *to_index);
                }
            }
            TraceEvent::RaftProgressReset {
                server,
                range,
                follower,
                incarnation,
            } => {
                if let Some(change) = self.changes.get(&(*range, *server)) {
                    let term = change.term;
                    self.replica(*range, *follower).heard(term, *incarnation);
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                old,
                new,
                joint: true,
                ..
            } => {
                let key = (*range, *server);
                let Some(&term) = leaders.get(&key) else {
                    return Ok(());
                };
                for learner in new.iter().filter(|v| !old.contains(v)) {
                    let Some(&target) = self
                        .changes
                        .get(&key)
                        .filter(|change| change.term == term)
                        .and_then(|change| change.rounds.get(learner))
                    else {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} without a completed catch-up round"
                        ));
                    };
                    if !self.reached(*range, *learner, term, target) {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} before the learner's log reached its round target {target}"
                        ));
                    }
                    if self.has_deliveries {
                        if !self.reached_by_answers(*range, *learner, term, target) {
                            return Err(format!(
                                "incoming voters: leader {server} added {learner} to group {range} in term {term} though it had the learner's answer that the store which reached its round target {target} was gone"
                            ));
                        }
                        continue;
                    }
                    if logs.at(*range, *learner, target) == Cell::Absent {
                        return Err(format!(
                            "incoming voters: leader {server} added {learner} to group {range} in term {term} when the learner's own log no longer held its round target {target}"
                        ));
                    }
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                joint: false,
                ..
            } => {
                self.changes.remove(&(*range, *server));
            }
            _ => {}
        }
        Ok(())
    }
}
pub struct Checker {
    initial: Vec<u64>,
    born_with: BTreeMap<Group, Vec<u64>>,
    checks_majority: bool,
    logs: Logs,
    incoming: Option<IncomingVoters>,
    logs_stopped: bool,
    is_leader: BTreeMap<(Group, u64), Term>,
    leaders: BTreeMap<(Group, Term), u64>,
    committed: BTreeMap<(Group, Index), (Term, u64, Term)>,
    commit: BTreeMap<(Group, u64), Index>,
    applied: Applied,
    checked: BTreeMap<(Group, u64), Index>,
    configs: BTreeMap<(Group, u64), Config>,
    counts_servers: bool,
    lost: BTreeMap<(Group, u64), Loss>,
    refused: BTreeSet<u64>,
    voted: BTreeSet<(Group, u64)>,
    verdicts: Verdicts,
}

impl Checker {
    #[must_use]
    pub fn new(servers: usize) -> Self {
        Self {
            initial: (1..=servers as u64).collect(),
            checks_majority: true,
            ..Self::without_majority()
        }
    }
    #[must_use]
    pub fn for_membership(servers: usize, minimum_ticks: u64) -> Self {
        Self {
            incoming: Some(IncomingVoters {
                minimum_ticks,
                ..IncomingVoters::default()
            }),
            ..Self::new(servers)
        }
    }
    #[must_use]
    pub fn counting_servers(self) -> Self {
        Self {
            counts_servers: true,
            ..self
        }
    }
    fn without_majority() -> Self {
        Self {
            initial: Vec::new(),
            born_with: BTreeMap::new(),
            checks_majority: false,
            logs: Logs::default(),
            incoming: None,
            logs_stopped: false,
            is_leader: BTreeMap::new(),
            leaders: BTreeMap::new(),
            committed: BTreeMap::new(),
            commit: BTreeMap::new(),
            applied: Applied::default(),
            checked: BTreeMap::new(),
            configs: BTreeMap::new(),
            counts_servers: false,
            lost: BTreeMap::new(),
            refused: BTreeSet::new(),
            voted: BTreeSet::new(),
            verdicts: Verdicts::default(),
        }
    }
    pub fn push<'a>(&mut self, traced: impl Into<Traced<'a>>) {
        let traced = traced.into();
        self.replay(traced);
        self.track_leader(traced.event);
        if self.verdicts.incoming_voters.is_none()
            && let Some(incoming) = &mut self.incoming
            && let Err(why) = incoming.push(traced, &self.is_leader, &self.logs)
        {
            self.verdicts.incoming_voters = Some(why);
        }
        self.note_group(traced.event);
        if self.verdicts.election_safety.is_none()
            && let Err(why) = self.election_safety(traced.event)
        {
            self.verdicts.election_safety = Some(why);
        }
        if self.verdicts.log_matching.is_none()
            && let Err(why) = self.log_matching(traced.event)
        {
            self.verdicts.log_matching = Some(why);
        }
        if self.verdicts.leader_completeness.is_none()
            && let Err(why) = self.leader_completeness(traced.event)
        {
            self.verdicts.leader_completeness = Some(why);
        }
        if self.verdicts.commit_by_current_term.is_none()
            && let Err(why) = self.commit_by_current_term(traced.event)
        {
            self.verdicts.commit_by_current_term = Some(why);
        }
        if self.verdicts.committed_never_truncated.is_none()
            && let Err(why) = self.committed_never_truncated(traced)
        {
            self.verdicts.committed_never_truncated = Some(why);
        }
        if self.verdicts.state_machine_safety.is_none()
            && let Err(why) = self.state_machine_safety(traced)
        {
            self.verdicts.state_machine_safety = Some(why);
        }
        if self.checks_majority
            && self.verdicts.commit_majority.is_none()
            && let Err(why) = self.commit_majority(traced.event)
        {
            self.verdicts.commit_majority = Some(why);
        }
    }
    pub fn verdicts(&self) -> [Option<&str>; 8] {
        [
            &self.verdicts.election_safety,
            &self.verdicts.log_matching,
            &self.verdicts.leader_completeness,
            &self.verdicts.commit_by_current_term,
            &self.verdicts.committed_never_truncated,
            &self.verdicts.state_machine_safety,
            &self.verdicts.commit_majority,
            &self.verdicts.incoming_voters,
        ]
        .map(Option::as_deref)
    }

    fn replay(&mut self, traced: Traced<'_>) {
        if self.logs_stopped {
            return;
        }
        let Err(why) = self.logs.replay(traced) else {
            return;
        };
        self.logs_stopped = true;
        for verdict in [
            &mut self.verdicts.log_matching,
            &mut self.verdicts.leader_completeness,
            &mut self.verdicts.commit_by_current_term,
            &mut self.verdicts.state_machine_safety,
        ] {
            if verdict.is_none() {
                *verdict = Some(why.clone());
            }
        }
        if self.checks_majority && self.verdicts.commit_majority.is_none() {
            self.verdicts.commit_majority = Some(why);
        }
    }
    fn track_leader(&mut self, event: &TraceEvent) {
        match event {
            TraceEvent::NodeCrashed { node } => {
                self.is_leader
                    .retain(|&(_, server), _| server != u64::from(node.get()));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                term,
                ..
            } => {
                if *role == "leader" {
                    self.is_leader.insert((*range, *server), *term);
                } else {
                    self.is_leader.remove(&(*range, *server));
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                self.is_leader.insert((*range, *server), *term);
            }
            _ => {}
        }
    }
    fn note_group(&mut self, event: &TraceEvent) {
        if let TraceEvent::RangeCreated { range, voters, .. } = event
            && !voters.is_empty()
        {
            self.born_with
                .entry(*range)
                .or_insert_with(|| voters.clone());
        }
    }
    fn initial_voters(&self, group: Group) -> Vec<u64> {
        self.born_with
            .get(&group)
            .cloned()
            .unwrap_or_else(|| self.initial.clone())
    }
    fn election_safety(&mut self, event: &TraceEvent) -> Result<(), String> {
        if let TraceEvent::RaftLeader {
            server,
            range,
            term,
            ..
        } = event
            && let Some(other) = self.leaders.insert((*range, *term), *server)
            && other != *server
        {
            return Err(format!(
                "election safety: servers {other} and {server} both led term {term} of group {range}"
            ));
        }
        Ok(())
    }
    fn log_matching(&self, event: &TraceEvent) -> Result<(), String> {
        let TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term,
            hash,
        } = event
        else {
            return Ok(());
        };
        let below = self.logs.at(*range, *server, index - 1);
        for other in self.logs.servers(*range) {
            if other == *server {
                continue;
            }
            let Cell::Entry((term, other_hash)) = self.logs.at(*range, other, *index) else {
                continue;
            };
            if term != *entry_term {
                continue;
            }
            if other_hash != *hash {
                return Err(format!(
                    "log matching: servers {server} and {other} hold index {index} of group {range} in term {entry_term} with different payloads"
                ));
            }
            if !below.agrees(self.logs.at(*range, other, index - 1)) {
                return Err(format!(
                    "log matching: servers {server} and {other} agree at index {index} of group {range} term {entry_term} but differ at index {}",
                    index - 1
                ));
            }
        }
        Ok(())
    }
    fn leader_completeness(&mut self, event: &TraceEvent) -> Result<(), String> {
        match event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                for (&(_, index), &(entry_term, hash, in_term)) in
                    self.committed.range((*range, 0)..=(*range, Index::MAX))
                {
                    if in_term < *term
                        && !self.logs.holds(*range, *server, index, (entry_term, hash))
                    {
                        return Err(format!(
                            "leader completeness: index {index} of group {range} (term {entry_term}) was committed in term {in_term} but server {server}, leader of term {term}, does not hold it"
                        ));
                    }
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } if self.is_leader.get(&(*range, *server)) == Some(term) => {
                if let Some(log) = self.logs.log(*range, *server) {
                    for (i, (entry_term, hash)) in log.range(..=index) {
                        self.committed
                            .entry((*range, *i))
                            .or_insert((*entry_term, *hash, *term));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn commit_by_current_term(&self, event: &TraceEvent) -> Result<(), String> {
        let TraceEvent::RaftCommit {
            server,
            range,
            term,
            index,
        } = event
        else {
            return Ok(());
        };
        if self.is_leader.get(&(*range, *server)) != Some(term) {
            return Ok(());
        }
        let entry_term = self
            .logs
            .log(*range, *server)
            .and_then(|log| log.get(index))
            .map(|e| e.0);
        if entry_term != Some(*term) {
            return Err(format!(
                "commit by current term: leader {server} of term {term} committed index {index} of group {range}, whose entry has term {entry_term:?}"
            ));
        }
        Ok(())
    }
    fn committed_never_truncated(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let known = self.commit.entry((*range, *server)).or_default();
                *known = (*known).max(*index);
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.commit.retain(|&(_, s), _| s != *server);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.commit.remove(&(*range, server));
                }
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                let known = self.commit.get(&(*range, *server)).copied().unwrap_or(0);
                if *from_index <= known {
                    return Err(format!(
                        "committed entries stay: server {server} truncated group {range} from index {from_index} with commit index {known}"
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn state_machine_safety(&mut self, traced: Traced<'_>) -> Result<(), String> {
        match traced.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                hash,
                effect,
                ..
            } => self.applied.record(
                *range,
                *server,
                *index,
                AppliedEntry {
                    term: *entry_term,
                    hash: *hash,
                    effect: Some(*effect),
                },
            )?,
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                let floor = self.applied.last.entry((*range, *server)).or_default();
                *floor = (*floor).max(*last_index);
            }
            TraceEvent::RangeCreated {
                range, floor_index, ..
            } => {
                if let Some(server) = traced.node {
                    let floor = self.applied.last.entry((*range, server)).or_default();
                    *floor = (*floor).max(*floor_index);
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.applied.last.retain(|&(_, s), _| s != *server);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = traced.node {
                    self.applied.last.remove(&(*range, server));
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied: through,
                ..
            } => {
                let from = self
                    .applied
                    .last
                    .get(&(*range, *server))
                    .copied()
                    .unwrap_or(0)
                    + 1;
                for index in from..=*through {
                    let Cell::Entry((term, hash)) = self.logs.at(*range, *server, index) else {
                        return Err(format!(
                            "state machine safety: server {server} recovered an applied index of {through} in group {range} but its log does not hold index {index}"
                        ));
                    };
                    self.applied.record(
                        *range,
                        *server,
                        index,
                        AppliedEntry {
                            term,
                            hash,
                            effect: None,
                        },
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn counts(
        &self,
        group: Group,
        other: u64,
        (leader, term): (u64, Term),
        index: Index,
        entry: (Term, u64),
    ) -> bool {
        if self.counts_servers {
            return self.logs.holds(group, other, index, entry);
        }
        let holds = held(
            self.logs.log(group, other),
            self.logs.floor_of(group, other),
            index,
            entry,
        );
        let Some(loss) = self.lost.get(&(group, other)).filter(|_| other != leader) else {
            return holds;
        };
        let had = |store: &Held| held(Some(&store.log), store.floor, index, entry);
        let mut stores = loss.stores.iter();
        if !loss.could_vote {
            return holds || stores.any(had);
        }
        stores.next().is_some_and(had)
            || (loss.cleared.is_some_and(|since| since <= term) && (holds || stores.any(had)))
    }
    fn commit_majority(&mut self, event: &TraceEvent) -> Result<(), String> {
        match event {
            TraceEvent::RaftRefused { server, .. } => {
                let there: BTreeSet<Group> = self
                    .logs
                    .logs
                    .keys()
                    .chain(self.logs.floor.keys())
                    .chain(&self.voted)
                    .filter(|(_, on)| on == server)
                    .map(|&(group, _)| group)
                    .collect();
                let first = self.refused.insert(*server);
                for group in there {
                    let could_vote = first || self.voted.contains(&(group, *server));
                    let store = Held {
                        log: self.logs.log(group, *server).cloned().unwrap_or_default(),
                        floor: self.logs.floor_of(group, *server),
                    };
                    self.lost
                        .entry((group, *server))
                        .or_insert_with(|| Loss {
                            could_vote,
                            ..Loss::default()
                        })
                        .stores
                        .push(store);
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                granted: true,
                pre: false,
                ..
            } => {
                self.voted.insert((*range, *server));
            }
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } if self.is_leader.get(&(*range, *server)) == Some(entry_term) => {
                for (_, loss) in self.lost.range_mut((*range, 0)..=(*range, u64::MAX)) {
                    let since = loss.since.entry(*server).or_insert((*entry_term, *index));
                    if since.0 != *entry_term {
                        *since = (*entry_term, *index);
                    }
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                joint,
                ..
            } => {
                self.configs
                    .insert((*range, *server), (old.clone(), joint.then(|| new.clone())));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } if self.is_leader.get(&(*range, *server)) == Some(term) => {
                let from = self
                    .checked
                    .get(&(*range, *server))
                    .copied()
                    .unwrap_or(0)
                    .max(self.logs.floor_of(*range, *server))
                    + 1;
                let (old, new) = self
                    .configs
                    .get(&(*range, *server))
                    .cloned()
                    .unwrap_or((self.initial_voters(*range), None));
                for i in from..=*index {
                    let entry = match self.logs.at(*range, *server, i) {
                        Cell::Entry(entry) => entry,
                        Cell::Covered => continue,
                        Cell::Absent => {
                            return Err(format!(
                                "commit majority: leader {server} committed index {i} of group {range} in term {term} without holding it"
                            ));
                        }
                    };
                    let on: Vec<u64> = self
                        .logs
                        .servers(*range)
                        .iter()
                        .filter(|&&other| self.counts(*range, other, (*server, *term), i, entry))
                        .copied()
                        .collect();
                    let majority_of =
                        |set: &[u64]| set.iter().filter(|s| on.contains(s)).count() * 2 > set.len();
                    if !(majority_of(&old) && new.as_deref().is_none_or(majority_of)) {
                        let rebuilt: Vec<u64> = self
                            .logs
                            .servers(*range)
                            .into_iter()
                            .filter(|&other| self.logs.holds(*range, other, i, entry))
                            .filter(|other| self.lost.contains_key(&(*range, *other)))
                            .filter(|other| !on.contains(other))
                            .collect();
                        return Err(format!(
                            "commit majority: leader {server} committed index {i} of group {range} (term {}) in term {term} with it durable on {on:?} of voters {old:?}{}{}",
                            entry.0,
                            new.as_ref()
                                .map_or(String::new(), |n| format!(" joint with {n:?}")),
                            if rebuilt.is_empty() {
                                String::new()
                            } else {
                                format!(
                                    ", and on {rebuilt:?} only in a store built after its first was lost"
                                )
                            }
                        ));
                    }
                    for (_, loss) in self.lost.range_mut((*range, 0)..=(*range, u64::MAX)) {
                        let made_after = loss
                            .since
                            .get(server)
                            .is_some_and(|&(in_term, first)| in_term == *term && first <= i);
                        if made_after && loss.cleared.is_none_or(|since| since > *term) {
                            loss.cleared = Some(*term);
                        }
                    }
                }
                self.checked.insert((*range, *server), *index);
            }
            _ => {}
        }
        Ok(())
    }
}

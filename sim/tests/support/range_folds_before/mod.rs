//! The checks of the range layer (`ananke_shard::invariants`) as they were before D-NNN, for the
//! comparison in `sim/tests/steps.rs`: taken word for word from the commit before it, without
//! the comments. They keep their state in the counting maps, so that one counter reads both.

pub mod balance;
mod configurations;
use configurations::{Candidate, Configurations};
mod durable;
mod factor;
mod installed;
mod judged;
mod moves;
pub use moves::{MOVE_BOUND, move_bound_counting_placeholders};
mod nonvoter;
use nonvoter::NonVoters;
mod readd;
pub use installed::{InstallCounts, Installed, installs_compared};
pub use judged::{Judged, judged};
pub use readd::{DelayedAnswer, ReaddWindow};
mod routes;
pub use routes::Routes;
mod removal;
use removal::RemovalEvidence;
mod returning;
use returning::Returning;

use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::RangeInclusive;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, Instant, RangeCause, RangeState, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_raft::store::RAFT_TENANT;
use bytes::Bytes;

use ananke_shard::range::RangeId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    pub start: Bytes,
    pub end: Bytes,
    pub generation: u64,
    pub voters: Vec<u64>,
    pub state: RangeState,
}

impl Held {
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start[..] <= *key && *key < self.end[..]
    }

    #[must_use]
    pub fn serves(&self, key: &[u8]) -> bool {
        self.contains(key) && !self.state.is_subsumed()
    }
}

#[derive(Clone, Debug, Default)]
pub struct Descriptors {
    by_range: BTreeMap<u64, BTreeMap<u64, Held>>,
    by_generation: BTreeMap<(u64, u64), Held>,
    stated_voters: BTreeMap<(u64, u64), Vec<u64>>,
    applied: BTreeMap<(u64, u64), u64>,
    restated: BTreeSet<u64>,
    statements: BTreeMap<u64, Vec<Statement>>,
    own: BTreeMap<(u64, u64), (u64, Held)>,
    stated: usize,
    violation: Option<String>,
}

#[derive(Clone, Debug)]
struct Statement {
    index: u64,
    held: Held,
    node: Option<u64>,
    what: &'static str,
}

impl Descriptors {
    #[must_use]
    pub fn before(&self, range: u64, index: u64) -> Option<&Held> {
        self.by_range
            .get(&range)?
            .range(..index)
            .next_back()
            .map(|(_, held)| held)
    }

    #[must_use]
    pub fn at(&self, range: u64, index: u64) -> Option<&Held> {
        self.by_range
            .get(&range)?
            .range(..=index)
            .next_back()
            .map(|(_, held)| held)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_range.is_empty()
    }

    #[must_use]
    pub fn statements(&self) -> usize {
        self.stated
    }

    #[must_use]
    pub fn first_at_generation(&self, range: u64, generation: u64) -> Option<&Held> {
        self.by_generation.get(&(range, generation))
    }

    fn stated_at_generation(&self, range: u64, generation: u64) -> impl Iterator<Item = &Held> {
        self.statements
            .get(&range)
            .into_iter()
            .flatten()
            .map(|statement| &statement.held)
            .filter(move |held| held.generation == generation)
    }

    fn stated_ahead(&self, node: Option<u64>, range: u64, index: u64) -> Option<(u64, &Held)> {
        let (at, held) = self.own.get(&(node?, range))?;
        (*at <= index && !self.reaches(range, index, held.generation)).then_some((*at, held))
    }

    fn reaches(&self, range: u64, index: u64, generation: u64) -> bool {
        self.at(range, index)
            .is_some_and(|value| value.generation >= generation)
    }

    fn landed(&self, range: u64, statement: &Statement) -> bool {
        self.reaches(range, statement.index, statement.held.generation)
    }

    fn stated_past_the_latest(&self) -> impl Iterator<Item = (u64, &Statement)> {
        self.statements.iter().flat_map(|(range, statements)| {
            let latest = self
                .by_range
                .get(range)
                .and_then(BTreeMap::last_key_value)
                .map(|(_, value)| value.generation);
            statements
                .iter()
                .filter(move |stated| latest.is_none_or(|latest| stated.held.generation > latest))
                .map(|stated| (*range, stated))
        })
    }

    fn put(&mut self, range: u64, index: u64, held: Held, node: Option<u64>, what: &str) {
        let at = self.by_range.entry(range).or_default();
        match at.get(&index) {
            None => {
                self.by_generation
                    .entry((range, held.generation))
                    .or_insert_with(|| held.clone());
                at.insert(index, held);
                self.judge(range);
            }
            Some(agreed) if *agreed == held => {}
            Some(agreed) => {
                if self.violation.is_none() {
                    self.violation = Some(format!(
                        "descriptor agreement: node {node:?}'s replica of range {range} was \
                         {what} at index {index} with {held:?}, where the range's descriptor \
                         there is {agreed:?}"
                    ));
                }
            }
        }
    }

    fn state(&mut self, range: u64, index: u64, held: Held, node: Option<u64>, what: &'static str) {
        self.stated += 1;
        if let Some(node) = node {
            self.own.insert((node, range), (index, held.clone()));
        }
        self.statements.entry(range).or_default().push(Statement {
            index,
            held,
            node,
            what,
        });
        self.judge(range);
    }

    fn judge(&mut self, range: u64) {
        if self.violation.is_some() {
            return;
        }
        let (Some(statements), Some(values)) =
            (self.statements.get(&range), self.by_range.get(&range))
        else {
            return;
        };
        let mut violation = None;
        for statement in statements {
            let Some((_, agreed)) = values.range(..=statement.index).next_back() else {
                continue;
            };
            if *agreed == statement.held {
                continue;
            }
            let (index, held, node, what) = (
                statement.index,
                &statement.held,
                statement.node,
                statement.what,
            );
            if held.generation > agreed.generation {
                if let Some((taken, _)) = values
                    .range((Excluded(index), Unbounded))
                    .find(|(_, value)| value.generation == held.generation)
                {
                    violation = Some(format!(
                        "descriptor agreement: node {node:?}'s replica of range {range} was \
                         {what} at index {index} with {held:?}, a generation the range took \
                         only at index {taken}: a descriptor its applied index cannot hold"
                    ));
                    break;
                }
                continue;
            }
            violation = Some(format!(
                "descriptor agreement: node {node:?}'s replica of range {range} was {what} at \
                 index {index} with {held:?}, where the range's descriptor there is {agreed:?}"
            ));
            break;
        }
        if violation.is_some() {
            self.violation = violation;
        }
    }

    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                start,
                end,
                generation,
                voters,
                floor_index,
                ..
            } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *floor_index);
                }
                let held = Held {
                    start: start.clone(),
                    end: end.clone(),
                    generation: *generation,
                    voters: voters.clone(),
                    state: RangeState::Live,
                };
                match cause {
                    RangeCause::Bootstrap | RangeCause::Split => {
                        if let Some(node) = node {
                            self.own.remove(&(node, *range));
                        }
                        self.put(*range, *floor_index, held, node, "created");
                    }
                    _ => self.state(*range, *floor_index, held, node, "installed"),
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied,
                start,
                end,
                generation,
                voters,
                state,
            } => {
                let held = Held {
                    start: start.clone(),
                    end: end.clone(),
                    generation: *generation,
                    voters: voters.clone(),
                    state: state.clone(),
                };
                self.stated_voters
                    .entry((*range, *generation))
                    .or_insert_with(|| voters.clone());
                let stated = node
                    .and_then(|node| self.applied.get(&(node, *range)))
                    .is_some_and(|known| *applied <= *known);
                if stated {
                    let restating = node.is_some_and(|node| !self.restated.contains(&node));
                    let what = if restating { "restated" } else { "installed" };
                    self.state(*range, *applied, held, node, what);
                } else {
                    self.put(*range, *index, held, node, "changed");
                }
            }
            TraceEvent::RaftApply { range, index, .. } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *index);
                }
            }
            TraceEvent::RaftRecovered { range, applied, .. } => {
                if let Some(node) = node {
                    self.applied.insert((node, *range), *applied);
                }
            }
            TraceEvent::RangesRestated { .. } => {
                if let Some(node) = node {
                    self.restated.insert(node);
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                if let Some(node) = node {
                    self.restated.remove(&node);
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    self.own.remove(&(node, *range));
                }
            }
            TraceEvent::RaftRefused { .. } => {
                self.own.retain(|(of, _), _| Some(*of) != node);
            }
            _ => {}
        }
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Copy, Debug)]
enum Since {
    Created(RangeCause, u64),
    Stated(u64),
}

impl std::fmt::Display for Since {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Created(cause, floor) => {
                write!(f, "created by a {} at floor index {floor}", cause.as_str())
            }
            Self::Stated(applied) => write!(f, "stated at applied index {applied}"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitEnded {
    Created,
    Restated,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Passed {
    Applied,
    Installed(u64, Instant),
}

#[derive(Clone, Debug, Default)]
struct Account {
    applied: BTreeSet<u64>,
    reached: Vec<(u64, Option<Instant>)>,
}

impl Account {
    fn reach(&mut self, at: u64, since: Option<Instant>) {
        if self.reached.last().is_none_or(|(last, _)| at > *last) {
            self.reached.push((at, since));
        }
    }

    fn passed(&self, index: u64) -> Option<Passed> {
        if self.applied.contains(&index) {
            return Some(Passed::Applied);
        }
        let (at, since) = self.reached.iter().find(|(at, _)| *at >= index)?;
        Some(since.map_or(Passed::Applied, |since| Passed::Installed(*at, since)))
    }
}

#[derive(Clone, Debug)]
struct Stated {
    at: u64,
    before: Account,
}

#[derive(Clone, Debug)]
struct Restatement {
    node: u64,
    server: u64,
    stated: BTreeMap<u64, Vec<Stated>>,
    held: BTreeSet<u64>,
    lost: BTreeSet<u64>,
    removed: BTreeSet<u64>,
    left: BTreeMap<u64, u64>,
}

fn left_later(left: Option<u64>, birth: Option<u64>) -> bool {
    left.is_some_and(|left| birth.is_none_or(|birth| left > birth))
}

impl Restatement {
    fn ask(
        &self,
        parent: u64,
        index: u64,
        right: u64,
        voters: &[u64],
        parts: &BTreeSet<u64>,
        birth: Option<u64>,
    ) -> Result<Option<Excused>, String> {
        if !voters.contains(&self.server) {
            return Ok(None);
        }
        let past = self
            .stated
            .get(&parent)
            .into_iter()
            .flatten()
            .find(|statement| statement.at >= index)
            .map(|statement| statement.before.passed(index));
        let held = self.held.contains(&right);
        let in_part = !self.held.is_disjoint(parts);
        let makes = !in_part && !left_later(self.left.get(&right).copied(), birth);
        if !held && ((past == Some(None) && makes) || self.lost.contains(&right)) {
            let passed = past.map(|passed| passed.unwrap_or(Passed::Applied));
            let at = "at its restatement";
            return Err(OneOwnerPerKey::missing(
                self.node, parent, index, right, passed, at,
            ));
        }
        let installed = matches!(past, Some(Some(Passed::Installed(..))));
        Ok(
            (installed && (held || !self.removed.contains(&right))).then_some(Excused {
                node: self.node,
                parent,
                index,
                right,
                held,
            }),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstalledVoter {
    pub node: u64,
    pub parent: u64,
    pub index: u64,
    pub right: u64,
    pub installed_at: u64,
    pub since: Instant,
    pub ended: Option<(Instant, WaitEnded)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Excused {
    pub node: u64,
    pub parent: u64,
    pub index: u64,
    pub right: u64,
    pub held: bool,
}

#[derive(Clone, Debug, Default)]
pub struct OneOwnerPerKey {
    spans: BTreeMap<u64, BTreeMap<u64, (Bytes, Bytes)>>,
    held_since: BTreeMap<(u64, u64), Since>,
    restated: BTreeSet<u64>,
    servers: BTreeMap<u64, u64>,
    splits: BTreeMap<(u64, u64), (u64, Vec<u64>)>,
    splitting: BTreeMap<u64, (u64, u64, u64)>,
    owed: BTreeSet<(u64, u64)>,
    released: BTreeSet<(u64, u64)>,
    accounts: BTreeMap<(u64, u64), Account>,
    stating: BTreeMap<u64, BTreeMap<u64, Vec<Stated>>>,
    closed: Vec<Restatement>,
    left: BTreeMap<(u64, u64), u64>,
    generations: BTreeMap<(u64, u64), u64>,
    births: BTreeMap<u64, u64>,
    crash_cut_installs: usize,
    beside: usize,
    switching: BTreeMap<(u64, u64), Instant>,
    last_install: BTreeMap<(u64, u64), LastInstall>,
    switched_unread: BTreeMap<(u64, u64), Instant>,
    restated_installs: Vec<(u64, u64, Instant)>,
    installed_voters: Vec<InstalledVoter>,
    excused: Vec<Excused>,
    overlap: Option<String>,
    right_half: Option<String>,
    install: Option<String>,
    created_twice: Option<String>,
}

fn raft_group_of(key: &[u8]) -> Option<u64> {
    let (tenant, rest) = key.split_first_chunk::<8>()?;
    if u64::from_be_bytes(*tenant) != RAFT_TENANT {
        return None;
    }
    let (group, _) = rest.split_first_chunk::<8>()?;
    Some(u64::from_be_bytes(*group))
}

#[derive(Clone, Debug, Default)]
struct LastInstall {
    replaced: Vec<(Bytes, Bytes)>,
    at: Option<u64>,
    made: Vec<(u64, (Bytes, Bytes), u64)>,
}

impl OneOwnerPerKey {
    fn server_of(&self, node: u64) -> u64 {
        self.servers.get(&node).copied().unwrap_or(node)
    }

    fn owe(&mut self, node: u64, range: u64) {
        self.owed.insert((node, range));
        self.released.remove(&(node, range));
    }

    fn parts_of(&self, range: u64) -> BTreeSet<u64> {
        let mut parts = BTreeSet::new();
        let mut split = vec![range];
        while let Some(range) = split.pop() {
            for (_, (right, _)) in self.splits.range((range, 0)..=(range, u64::MAX)) {
                if parts.insert(*right) {
                    split.push(*right);
                }
            }
        }
        parts
    }

    fn holds_of(&self, node: u64, right: u64) -> (bool, bool) {
        let (held, parts) = (self.spans.get(&node), self.parts_of(right));
        (
            held.is_some_and(|held| held.contains_key(&right)),
            held.is_some_and(|held| held.keys().any(|range| parts.contains(range))),
        )
    }

    fn applied_split(&mut self, node: u64, parent: u64, index: u64, right: u64, at: Instant) {
        let holds = self.holds_of(node, right);
        let account = self.accounts.entry((node, parent)).or_default();
        if holds == (false, true) {
            account.reach(index, Some(at));
            self.open_installed_voters(node, parent, index..=index);
            return;
        }
        account.applied.insert(index);
        let left = self.left.get(&(node, right)).copied();
        if !left_later(left, self.births.get(&right).copied()) {
            self.owe(node, right);
        }
    }

    fn leave(&mut self, node: u64, range: u64, at: u64) {
        let left = self.left.entry((node, range)).or_default();
        *left = (*left).max(at);
    }

    fn starts_without(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        for &(range, at) in departed {
            self.leave(node, range, at);
            let stated = self.generations.get(&(node, range)).copied();
            if !ranges.contains(&range) && stated.is_none_or(|stated| stated <= at) {
                self.let_go(node, range);
            }
        }
    }

    fn let_go(&mut self, node: u64, range: u64) {
        self.owed.remove(&(node, range));
        self.released.insert((node, range));
        self.accounts.remove(&(node, range));
        self.switching.remove(&(node, range));
        self.last_install.remove(&(node, range));
        self.generations.remove(&(node, range));
    }

    fn register(&mut self, parent: u64, index: u64, right: u64, voters: &[u64]) {
        if self.splits.contains_key(&(parent, index)) {
            return;
        }
        self.splits
            .insert((parent, index), (right, voters.to_vec()));
        let parts = self.parts_of(right);
        let birth = self.births.get(&right).copied();
        let answers = self
            .closed
            .iter()
            .map(|closed| closed.ask(parent, index, right, voters, &parts, birth))
            .collect();
        self.answered(answers);
        let nodes: Vec<u64> = self
            .accounts
            .keys()
            .filter(|(_, range)| *range == parent)
            .map(|(node, _)| *node)
            .collect();
        for node in nodes {
            self.open_installed_voters(node, parent, index..=index);
        }
    }

    fn answered(&mut self, answers: Vec<Result<Option<Excused>, String>>) {
        for answer in answers {
            match answer {
                Ok(excused) => self.excused.extend(excused),
                Err(violation) => {
                    self.right_half.get_or_insert(violation);
                }
            }
        }
    }

    fn close(&mut self, node: u64) {
        let of = |replicas: &BTreeSet<(u64, u64)>| -> BTreeSet<u64> {
            replicas
                .range((node, 0)..=(node, u64::MAX))
                .map(|(_, range)| *range)
                .collect()
        };
        let held: BTreeSet<u64> = self
            .spans
            .get(&node)
            .map(|held| held.keys().copied().collect())
            .unwrap_or_default();
        let closed = Restatement {
            node,
            server: self.server_of(node),
            stated: self.stating.remove(&node).unwrap_or_default(),
            lost: of(&self.owed).difference(&held).copied().collect(),
            removed: of(&self.released),
            left: self
                .left
                .range((node, 0)..=(node, u64::MAX))
                .map(|((_, range), at)| (*range, *at))
                .collect(),
            held,
        };
        self.accounts
            .retain(|(of, range), _| *of != node || closed.held.contains(range));
        for range in &closed.held {
            let account = self.accounts.entry((node, *range)).or_default();
            for statement in closed.stated.get(range).into_iter().flatten() {
                account.reach(statement.at, None);
            }
        }
        let answers = self
            .splits
            .iter()
            .map(|((parent, index), (right, voters))| {
                let (parts, birth) = (self.parts_of(*right), self.births.get(right).copied());
                closed.ask(*parent, *index, *right, voters, &parts, birth)
            })
            .collect();
        self.answered(answers);
        self.closed.push(closed);
    }

    fn open_installed_voters(&mut self, node: u64, range: u64, splits: RangeInclusive<u64>) {
        let server = self.server_of(node);
        let held = self.spans.get(&node);
        let Some(account) = self.accounts.get(&(node, range)) else {
            return;
        };
        let splits = (range, *splits.start())..=(range, *splits.end());
        let mut opened = Vec::new();
        for ((_, index), (right, voters)) in self.splits.range(splits) {
            if let Some(Passed::Installed(at, since)) = account.passed(*index)
                && voters.contains(&server)
                && !held.is_some_and(|held| held.contains_key(right))
                && !self.released.contains(&(node, *right))
                && !self
                    .installed_voters
                    .iter()
                    .any(|wait| wait.node == node && wait.right == *right && wait.ended.is_none())
            {
                opened.push(InstalledVoter {
                    node,
                    parent: range,
                    index: *index,
                    right: *right,
                    installed_at: at,
                    since,
                    ended: None,
                });
            }
        }
        self.installed_voters.extend(opened);
    }

    fn end_installed_voters(&mut self, node: u64, right: Option<u64>, at: Instant, how: WaitEnded) {
        for wait in &mut self.installed_voters {
            if wait.node == node
                && wait.ended.is_none()
                && right.is_none_or(|right| wait.right == right)
            {
                wait.ended = Some((at, how));
            }
        }
    }

    fn missing(
        node: u64,
        parent: u64,
        index: u64,
        right: u64,
        passed: Option<Passed>,
        at: &str,
    ) -> String {
        let owes = match passed {
            Some(Passed::Applied) => format!("its replica of range {parent} has applied it"),
            Some(Passed::Installed(..)) => format!(
                "an install put its replica of range {parent} at or past it, after which the \
                 node held the right half"
            ),
            None => "the node held the right half".to_owned(),
        };
        format!(
            "one owner per key: node {node} is a voter of range {parent}'s configuration at \
             its split at index {index}, {owes}, and {at} it holds no replica of the right \
             half {right} (SHARD.md §8, check 8)"
        )
    }

    fn hold(&mut self, node: u64, range: u64, start: &Bytes, end: &Bytes, since: Since) {
        self.held_since.entry((node, range)).or_insert(since);
        self.owe(node, range);
        let held = self.spans.entry(node).or_default();
        held.insert(range, (start.clone(), end.clone()));
        if self.overlap.is_some() {
            return;
        }
        if let Some((other, (from, to))) = held
            .iter()
            .find(|(other, (from, to))| **other != range && from < end && start < to)
        {
            self.overlap = Some(format!(
                "one owner per key: node {node}'s replica of range {range} over [{start:?}, \
                 {end:?}) overlaps its replica of range {other} over [{from:?}, {to:?}) \
                 (SHARD.md §5, §8: no two of a node's spans overlap)"
            ));
        }
    }

    fn replaced(&mut self, node: u64, spans: &[(Bytes, Bytes)]) {
        if self.install.is_some() {
            return;
        }
        let Some(held) = self.spans.get(&node) else {
            return;
        };
        let installed: BTreeSet<u64> = spans
            .iter()
            .filter_map(|(start, _)| raft_group_of(start))
            .collect();
        self.install = spans
            .iter()
            .filter(|(start, _)| raft_group_of(start).is_none())
            .find_map(|(start, end)| {
                held.iter()
                    .find(|(other, (from, to))| {
                        !installed.contains(other) && from < end && start < to
                    })
                    .map(|(other, (from, to))| {
                        let of = installed.first().map_or_else(
                            || "no range".to_owned(),
                            |range| format!("range {range}"),
                        );
                        format!(
                            "one owner per key: an install of {of} on node {node} replaced \
                             [{start:?}, {end:?}), which overlaps its replica of range {other} \
                             over [{from:?}, {to:?}) and removes that replica's keys (SHARD.md \
                             §5, §8; §11, storage 5: an install replaces its own span's keys)"
                        )
                    })
            });
    }

    fn made_after_a_switch(&mut self, node: u64, range: u64) {
        let Some(installed) = self.last_install.get_mut(&(node, range)) else {
            return;
        };
        let Some(at) = installed.at else {
            return;
        };
        for (right, (start, end), split) in std::mem::take(&mut installed.made) {
            if split > at || self.install.is_some() {
                continue;
            }
            let shares = |(from, to): &&(Bytes, Bytes)| *from < end && start < *to;
            if let Some((from, to)) = installed.replaced.iter().find(shares) {
                self.install = Some(format!(
                    "one owner per key: an install of range {range} on node {node} replaced \
                     [{from:?}, {to:?}) by a snapshot at index {at}, and the range's split at \
                     {split} made its replica of range {right} over [{start:?}, {end:?}) there, \
                     traced after the switch that removed that replica's keys (SHARD.md §5, §8; \
                     §11, storage 5: an install replaces its own span's keys)"
                ));
            }
        }
    }

    fn owed_and_missing(&self, node: u64, at: &str) -> Option<String> {
        let server = self.server_of(node);
        let held = self.spans.get(&node);
        self.splits
            .iter()
            .find_map(|((parent, index), (right, voters))| {
                (voters.contains(&server)
                    && self.owed.contains(&(node, *right))
                    && !held.is_some_and(|held| held.contains_key(right)))
                .then(|| {
                    let passed = Some(Passed::Applied);
                    Self::missing(node, *parent, *index, *right, passed, at)
                })
            })
    }

    pub fn push(&mut self, record: &TraceRecord) {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RaftRecovered { server, .. } => {
                self.servers.insert(node, *server);
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                start,
                end,
                generation,
                voters,
                floor_index,
                ..
            } => {
                self.generations.insert((node, *range), *generation);
                if *cause == RangeCause::Split {
                    self.births.entry(*range).or_insert(*generation);
                }
                if self.created_twice.is_none()
                    && let Some(since) = self.held_since.get(&(node, *range))
                {
                    self.created_twice = Some(format!(
                        "one owner per key: node {node} traced a `RangeCreated {{ cause: {} }}` \
                         of range {range} at floor index {floor_index} while it holds range \
                         {range} initialised, {since}, with no `RangeRemoved` of it, crash or \
                         refusal of the node between: a replica created twice on one node \
                         (SHARD.md §5, the apply's \"R already initialised here\"; §8, check 8)",
                        cause.as_str()
                    ));
                }
                self.hold(
                    node,
                    *range,
                    start,
                    end,
                    Since::Created(*cause, *floor_index),
                );
                self.end_installed_voters(node, Some(*range), record.at, WaitEnded::Created);
                if *cause == RangeCause::Split
                    && let Some(parent) = parent
                {
                    self.register(*parent, *floor_index, *range, voters);
                    if let Some(installed) = self.last_install.get_mut(&(node, *parent)) {
                        let span = (start.clone(), end.clone());
                        installed.made.push((*range, span, *floor_index));
                        self.made_after_a_switch(node, *parent);
                    }
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                index,
                applied,
                start,
                end,
                generation,
                voters,
                ..
            } => {
                self.generations.insert((node, *range), *generation);
                self.hold(node, *range, start, end, Since::Stated(*applied));
                if let Some(&(parent, at, right)) = self.splitting.get(&node)
                    && (parent, at) == (*range, *index)
                {
                    self.splitting.remove(&node);
                    self.register(parent, at, right, voters);
                }
                if !self.restated.contains(&node) {
                    if let Some(since) = self.switched_unread.remove(&(node, *range)) {
                        let account = self.accounts.entry((node, *range)).or_default();
                        account.reach(*applied, Some(since));
                        self.restated_installs.push((node, *range, since));
                        self.crash_cut_installs += 1;
                    }
                    let before = self.accounts.get(&(node, *range)).cloned();
                    let stated = self.stating.entry(node).or_default();
                    stated.entry(*range).or_default().push(Stated {
                        at: *applied,
                        before: before.unwrap_or_default(),
                    });
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                let (whole, part) = self.holds_of(node, *right);
                self.beside += usize::from(whole || part);
                self.applied_split(node, *range, *index, *right, record.at);
                self.splitting.insert(node, (*range, *index, *right));
                self.switching.remove(&(node, *range));
            }
            TraceEvent::RaftSnapshot {
                range,
                last_index,
                taken: false,
                ..
            } if self.restated.contains(&node) => {
                let since = self.switching.remove(&(node, *range)).unwrap_or(record.at);
                let account = self.accounts.entry((node, *range)).or_default();
                account.reach(*last_index, Some(since));
                self.open_installed_voters(node, *range, 0..=u64::MAX);
                if let Some(installed) = self.last_install.get_mut(&(node, *range)) {
                    installed.at = Some(*last_index);
                    self.made_after_a_switch(node, *range);
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: ApplyEffect::Took,
                ..
            } if self.splits.contains_key(&(*range, *index)) => {
                let (right, _) = self.splits[&(*range, *index)];
                self.applied_split(node, *range, *index, right, record.at);
                if self.right_half.is_none() {
                    self.right_half =
                        self.owed_and_missing(node, &format!("at its apply of {index}"));
                }
            }
            TraceEvent::SpanInstalled {
                spans,
                added,
                repair,
                ..
            } => {
                self.replaced(node, spans);
                let switch = LastInstall {
                    replaced: spans.clone(),
                    ..LastInstall::default()
                };
                for range in spans.iter().filter_map(|(start, _)| raft_group_of(start)) {
                    self.last_install.insert((node, range), switch.clone());
                }
                let installs = !added.is_empty() || repair.is_some();
                if installs && self.restated.contains(&node) {
                    for range in spans.iter().filter_map(|(start, _)| raft_group_of(start)) {
                        self.switching.entry((node, range)).or_insert(record.at);
                    }
                }
            }
            TraceEvent::RangeRemoved { range, kept, .. } => {
                if let Some(held) = self.spans.get_mut(&node) {
                    held.remove(range);
                }
                self.held_since.remove(&(node, *range));
                self.let_go(node, *range);
                if let Some(kept) = kept {
                    self.leave(node, *range, kept.excluded_at);
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.restated.remove(&node);
                self.splitting.remove(&node);
                self.last_install.retain(|(of, _), _| *of != node);
                let cut: Vec<((u64, u64), Instant)> = self
                    .switching
                    .iter()
                    .filter(|((of, _), _)| *of == node)
                    .map(|(key, at)| (*key, *at))
                    .collect();
                for (key, at) in cut {
                    self.switching.remove(&key);
                    self.switched_unread.entry(key).or_insert(at);
                }
                for (of, range, at) in &self.restated_installs {
                    if *of == node {
                        self.switched_unread.entry((node, *range)).or_insert(*at);
                    }
                }
                self.restated_installs.retain(|(of, ..)| *of != node);
            }
            TraceEvent::RaftRefused { .. } => {
                self.spans.remove(&node);
                self.held_since.retain(|(of, _), _| *of != node);
                self.owed.retain(|(of, _)| *of != node);
                self.accounts.retain(|(of, _), _| *of != node);
                self.generations.retain(|(of, _), _| *of != node);
                self.splitting.remove(&node);
                self.stating.remove(&node);
                self.last_install.retain(|(of, _), _| *of != node);
                self.switching.retain(|(of, _), _| *of != node);
                self.switched_unread.retain(|(of, _), _| *of != node);
                self.restated_installs.retain(|(of, ..)| *of != node);
                self.end_installed_voters(node, None, record.at, WaitEnded::Refused);
            }
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => {
                self.restated.insert(node);
                self.starts_without(node, ranges, departed);
                self.close(node);
                let installs: Vec<u64> = self
                    .restated_installs
                    .iter()
                    .filter(|(of, ..)| *of == node)
                    .map(|(_, range, _)| *range)
                    .collect();
                self.restated_installs.retain(|(of, ..)| *of != node);
                for range in installs {
                    self.open_installed_voters(node, range, 0..=u64::MAX);
                }
                self.switched_unread.retain(|(of, _), _| *of != node);
                let given: Vec<u64> = self
                    .installed_voters
                    .iter()
                    .filter(|wait| wait.node == node && wait.ended.is_none())
                    .map(|wait| wait.right)
                    .filter(|right| {
                        self.spans
                            .get(&node)
                            .is_some_and(|held| held.contains_key(right))
                    })
                    .collect();
                for right in given {
                    self.end_installed_voters(node, Some(right), record.at, WaitEnded::Restated);
                }
            }
            _ => {}
        }
    }

    #[must_use]
    pub fn installed_voters(&self) -> &[InstalledVoter] {
        &self.installed_voters
    }

    #[must_use]
    pub fn excused(&self) -> &[Excused] {
        &self.excused
    }

    #[must_use]
    pub fn crash_cut_installs(&self) -> usize {
        self.crash_cut_installs
    }

    #[must_use]
    pub fn splits_beside_their_right_half(&self) -> usize {
        self.beside
    }

    pub fn overlap_verdict(&self) -> Result<(), String> {
        self.overlap.clone().map_or(Ok(()), Err)
    }

    pub fn right_half_verdict(&self) -> Result<(), String> {
        self.right_half.clone().map_or(Ok(()), Err)
    }

    pub fn install_verdict(&self) -> Result<(), String> {
        self.install.clone().map_or(Ok(()), Err)
    }

    pub fn created_twice_verdict(&self) -> Result<(), String> {
        self.created_twice.clone().map_or(Ok(()), Err)
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.overlap_verdict()?;
        self.install_verdict()?;
        self.created_twice_verdict()?;
        self.right_half_verdict()
    }
}

const UNTRACED: &str = "judged where the run ends, for no apply had traced the change that it \
                        waited for";

#[derive(Clone, Debug, Default)]
pub struct ServingWithinSpan {
    waiting: Vec<((u64, u64), Served, Option<String>)>,
    waited: usize,
    violation: Option<String>,
}

#[derive(Clone, Debug)]
struct Served {
    server: u64,
    range: u64,
    key: Bytes,
    how: How,
}

#[derive(Clone, Debug)]
enum How {
    Applied(u64, ApplyEffect),
    Read(u64),
}

impl Served {
    const fn after(&self) -> u64 {
        match self.how {
            How::Applied(index, _) => index.saturating_sub(1),
            How::Read(applied) => applied,
        }
    }

    fn held<'a>(&self, descriptors: &'a Descriptors) -> Option<&'a Held> {
        match self.how {
            How::Applied(index, _) => descriptors.before(self.range, index),
            How::Read(applied) => descriptors.at(self.range, applied),
        }
    }

    fn fault(&self, held: Option<&Held>) -> Option<String> {
        let Self {
            server, range, key, ..
        } = self;
        let encoded = user_key(key);
        match (&self.how, held) {
            (How::Applied(index, _), None) => Some(format!(
                "serving within span: server {server} applied index {index} of range \
                 {range} for key {key:?} with no descriptor in force before it"
            )),
            (How::Applied(index, ApplyEffect::Applied), Some(held)) if !held.serves(&encoded) => {
                Some(format!(
                    "serving within span: server {server} applied index {index} of \
                     range {range} for key {key:?}, which its descriptor in force \
                     there ({held:?}) does not serve (SHARD.md §3, at apply)"
                ))
            }
            (How::Applied(index, ApplyEffect::OutOfSpan), Some(held)) if held.serves(&encoded) => {
                Some(format!(
                    "serving within span: server {server} refused index {index} of \
                     range {range} for key {key:?} as out of span, which its \
                     descriptor in force there ({held:?}) serves"
                ))
            }
            (How::Read(applied), held) if !held.is_some_and(|held| held.serves(&encoded)) => {
                Some(format!(
                    "serving within span: server {server} served a read of {key:?} \
                     from range {range} at applied index {applied}, whose descriptor \
                     there ({held:?}) does not serve it (SHARD.md §3, at serving)"
                ))
            }
            _ => None,
        }
    }
}

impl ServingWithinSpan {
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let served = match &record.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                key: Some(key),
                effect,
                ..
            } => Served {
                server: *server,
                range: *range,
                key: key.clone(),
                how: How::Applied(*index, *effect),
            },
            TraceEvent::RaftRead { range, .. } if RangeId(*range).is_system() => return,
            TraceEvent::RaftRead {
                server,
                range,
                key,
                applied,
                ..
            } => Served {
                server: *server,
                range: *range,
                key: key.clone(),
                how: How::Read(*applied),
            },
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                self.landed(*range, descriptors);
                return;
            }
            _ => return,
        };
        let node = record.node.map(|node| u64::from(node.get()));
        if let Some((at, stated)) = descriptors.stated_ahead(node, served.range, served.after()) {
            self.violation = served.fault(Some(stated));
            let at_once = served.fault(served.held(descriptors));
            (self.waiting).push(((at, stated.generation), served, at_once));
            self.waited += 1;
        } else {
            self.violation = served.fault(served.held(descriptors));
        }
    }

    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        for ((at, generation), served, at_once) in &mut self.waiting {
            if served.range != range || !descriptors.reaches(range, *at, *generation) {
                continue;
            }
            *at_once = None;
            let fault = served.fault(served.held(descriptors));
            self.violation = self.violation.take().or(fault);
        }
    }

    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|(_, served, at_once)| {
                (at_once.clone()).or_else(|| served.fault(served.held(descriptors)))
            })
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct GenerationsRise {
    seen: BTreeMap<(u64, u64), ()>,
    last: BTreeMap<Bytes, Written>,
    waiting: Vec<Unshown>,
    waited: usize,
    violation: Option<String>,
}

#[derive(Clone, Copy, Debug)]
struct Written {
    range: u64,
    index: u64,
    generation: u64,
    by_map: Option<u64>,
}

#[derive(Clone, Debug)]
struct Unshown {
    key: Bytes,
    range: u64,
    index: u64,
    stated: (u64, u64),
    after: Option<(u64, u64)>,
    at_once: Option<String>,
}

impl Unshown {
    fn fault(&self, descriptors: &Descriptors) -> Option<String> {
        let by_map = |range, index| Some(descriptors.before(range, index)?.generation);
        let after = (self.after).and_then(|(by, at)| Some((by_map(by, at)?, by)));
        let generation = by_map(self.range, self.index);
        GenerationsRise::fault(&self.key, (self.range, self.index), generation, after)
    }
}

impl GenerationsRise {
    fn fault(
        key: &Bytes,
        at: (u64, u64),
        generation: Option<u64>,
        last: Option<(u64, u64)>,
    ) -> Option<String> {
        let (range, index) = at;
        let Some(generation) = generation else {
            return Some(format!(
                "owners' generations: index {index} of range {range} wrote {key:?} with no \
                 descriptor in force before it"
            ));
        };
        let (last, by) = last?;
        (generation < last || (by != range && generation <= last)).then(|| {
            format!(
                "owners' generations: range {range} wrote {key:?} at index {index} at \
                 generation {generation}, after range {by} wrote it at generation {last}: \
                 along the ownership of a key generations strictly rise (SHARD.md §1)"
            )
        })
    }

    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let (range, index, key) = match &record.event {
            TraceEvent::RaftApply {
                range,
                index,
                key: Some(key),
                effect: ApplyEffect::Applied,
                ..
            } => (*range, *index, key),
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeDescriptor { range, .. } => {
                self.landed(*range, descriptors);
                return;
            }
            _ => return,
        };
        if self.seen.insert((range, index), ()).is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        let by_map = descriptors.before(range, index).map(|held| held.generation);
        let stated = descriptors
            .stated_ahead(node, range, index.saturating_sub(1))
            .map(|(at, held)| (at, held.generation));
        let last = self.last.get(key).copied();
        let earlier = last.is_some_and(|last| last.range == range && last.index > index);
        let after = last.filter(|_| !earlier);
        let taken = after.map(|last| (last.generation, last.range));
        let fault = |generation, last| Self::fault(key, (range, index), generation, last);
        let generation = stated.map(|(_, generation)| generation).or(by_map);
        self.violation = fault(generation, taken);
        let (None, Some(generation)) = (&self.violation, generation) else {
            return;
        };
        if let (Some(stated), Some(_)) = (stated, fault(by_map, taken)) {
            let by_both = after.and_then(|last| Some((last.by_map?, last.range)));
            self.waiting.push(Unshown {
                key: key.clone(),
                range,
                index,
                stated,
                after: after.map(|last| (last.range, last.index)),
                at_once: fault(by_map, by_both),
            });
            self.waited += 1;
        }
        match self.last.get_mut(key).filter(|_| earlier) {
            Some(last) => {
                last.generation = last.generation.max(generation);
                last.by_map = last.by_map.max(by_map);
            }
            None => {
                let written = Written {
                    range,
                    index,
                    generation,
                    by_map,
                };
                self.last.insert(key.clone(), written);
            }
        }
    }

    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        for write in &mut self.waiting {
            let (at, generation) = write.stated;
            let of = write.range == range || write.after.is_some_and(|(by, _)| by == range);
            if !of || !descriptors.reaches(write.range, at, generation) {
                continue;
            }
            write.at_once = None;
            let fault = write.fault(descriptors);
            self.violation = self.violation.take().or(fault);
        }
    }

    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|write| (write.at_once.clone()).or_else(|| write.fault(descriptors)))
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct IdsUnique {
    granted: BTreeMap<u64, (u64, u64, u64, u64)>,
    blocks: BTreeMap<u64, Vec<(u64, u64, u64)>>,
    violation: Option<String>,
}

impl IdsUnique {
    fn fail(&mut self, what: String) {
        if self.violation.is_none() {
            self.violation = Some(what);
        }
    }

    pub fn push(&mut self, record: &TraceRecord) {
        let TraceEvent::RangeIdsLeased {
            node,
            run,
            first,
            last,
            index,
        } = &record.event
        else {
            return;
        };
        let on = record.node.map(|node| u64::from(node.get()));
        let grant = (*node, *run, *first, *last);
        if let Some(seen) = self.granted.get(index) {
            if *seen != grant {
                let seen = *seen;
                self.fail(format!(
                    "range ids: index {index} of range 0 granted node {}'s run {} the block \
                     {}..={} at its first apply and node {node}'s run {run} the block \
                     {first}..={last} on {on:?}",
                    seen.0, seen.1, seen.2, seen.3
                ));
            }
            return;
        }
        self.granted.insert(*index, grant);
        if first > last {
            self.fail(format!(
                "range ids: index {index} of range 0 granted node {node} an empty block \
                 {first}..={last}"
            ));
            return;
        }
        if let Some((held_first, held)) = self.blocks.range(..=*last).next_back()
            && let Some(&(held_last, _, _)) =
                held.iter().find(|(held_last, _, _)| *held_last >= *first)
        {
            let held_first = *held_first;
            self.fail(format!(
                "range ids: the block {first}..={last} granted to node {node} at index {index} \
                 of range 0 shares ids with the block {held_first}..={held_last} granted before \
                 it (SHARD.md §5: blocks are disjoint)"
            ));
        }
        self.blocks
            .entry(*first)
            .or_default()
            .push((*last, *node, *run));
    }

    #[must_use]
    pub fn blocks(&self) -> &BTreeMap<u64, Vec<(u64, u64, u64)>> {
        &self.blocks
    }

    #[must_use]
    pub fn holders_of(&self, id: u64) -> Vec<(u64, u64)> {
        self.blocks
            .range(..=id)
            .flat_map(|(_, held)| held.iter())
            .filter(|(last, _, _)| *last >= id)
            .map(|(_, node, run)| (*node, *run))
            .collect()
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct SplitLineage {
    history: Configurations,
    leaders: BTreeMap<(u64, u64), (u64, Option<u64>)>,
    runs: BTreeMap<u64, u64>,
    named: BTreeSet<u64>,
    early: BTreeMap<u64, Vec<Early>>,
    splits: BTreeMap<(u64, u64), (u64, Bytes)>,
    pending: BTreeMap<(u64, u64), u64>,
    creations: BTreeMap<u64, (Option<u64>, u64, u64)>,
    waiting: Vec<Change>,
    waited: usize,
    violation: Option<String>,
}

#[derive(Clone, Debug)]
struct Change {
    range: u64,
    index: u64,
    stated: Option<(u64, u64)>,
    what: ChangeOf,
    at_once: Option<String>,
}

#[derive(Clone, Debug)]
enum ChangeOf {
    Split { right: u64, key: Bytes },
    Configuration(Candidate),
}

#[derive(Clone, Copy, Debug)]
struct Early {
    index: u64,
    generation: u64,
}

fn taken_before(range: u64, index: u64, right: u64) -> String {
    format!(
        "range {range}'s split at index {index} names right half {right}, which a creation or a \
         split had named before it (SHARD.md §5, Q17: the right half's id is fresh)"
    )
}

impl SplitLineage {
    fn had_early(&mut self, range: u64, index: u64, generation: u64) {
        let early = self.early.entry(range).or_default();
        early.push(Early { index, generation });
        self.waited += 1;
    }

    fn fail(&mut self, what: String) {
        if self.violation.is_none() {
            self.violation = Some(format!("descriptor lineage: {what}"));
        }
    }

    fn judge_or_wait(&mut self, mut change: Change, descriptors: &Descriptors) {
        if self.known_below(&change, descriptors) {
            self.judge(&change, descriptors);
        } else {
            let mut now = self.clone();
            now.judge(&change, descriptors);
            change.at_once = now.violation;
            self.waiting.push(change);
            self.waited += 1;
        }
    }

    fn judge(&mut self, change: &Change, descriptors: &Descriptors) {
        let (range, index) = (change.range, change.index);
        match &change.what {
            ChangeOf::Split { right, key } => {
                self.check_values(range, index, *right, key, descriptors);
            }
            ChangeOf::Configuration(configuration) => {
                self.check_configuration(range, index, configuration, descriptors);
            }
        }
    }

    fn known_below(&self, change: &Change, descriptors: &Descriptors) -> bool {
        let (range, below) = (change.range, change.index.saturating_sub(1));
        let unlanded = |(at, generation)| !descriptors.reaches(range, at, generation);
        if change.stated.is_some_and(unlanded) {
            return false;
        }
        self.history.applied_to(range, below)
    }

    fn landed(&mut self, range: u64, descriptors: &Descriptors) {
        if !self.waiting.iter().any(|change| change.range == range) {
            return;
        }
        let (landed, waiting): (Vec<Change>, _) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|change| change.range == range && self.known_below(change, descriptors));
        self.waiting = waiting;
        for change in &landed {
            self.judge(change, descriptors);
        }
    }

    fn check_configuration(
        &mut self,
        range: u64,
        index: u64,
        configuration: &Candidate,
        descriptors: &Descriptors,
    ) {
        if RangeId(range).is_system() {
            return;
        }
        let previous = descriptors.before(range, index);
        let at = descriptors.at(range, index);
        let follows_joint = !configuration.joint
            && index
                .checked_sub(1)
                .and_then(|prior| self.history.at(range, prior))
                .is_some_and(|before| before.joint);
        if !follows_joint {
            if at != previous {
                self.fail(format!("range {range}'s configuration at index {index} changed its descriptor before the final plain configuration"));
            }
            return;
        }
        let Some(mut expected) = previous.cloned() else {
            self.fail(format!(
                "range {range}'s final configuration at index {index} has no previous descriptor"
            ));
            return;
        };
        let Some(generation) = expected.generation.checked_add(1) else {
            self.fail(format!(
                "range {range}'s generation exhausted at index {index}"
            ));
            return;
        };
        expected.generation = generation;
        expected.voters.clone_from(&configuration.voters);
        if at != Some(&expected) {
            self.fail(format!("range {range}'s final configuration at index {index} left {at:?}, expected {expected:?}"));
        }
    }

    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors, ids: &IdsUnique) {
        let configuration = self.history.push(&record.event);
        if self.violation.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let run = self.runs.get(server).copied();
                self.leaders
                    .entry((*range, *term))
                    .or_insert((*server, run));
            }
            TraceEvent::RangesRestated { run, .. } => {
                if let Some(node) = node {
                    self.runs.insert(node, *run);
                }
            }
            TraceEvent::NodeCrashed { node: crashed } => {
                self.runs.remove(&u64::from(crashed.get()));
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                generation,
                floor_index,
                floor_term,
                ..
            } => {
                if *cause == RangeCause::Split {
                    self.creations
                        .entry(*range)
                        .or_insert((*parent, *floor_index, *floor_term));
                } else if descriptors.at(*range, *floor_index).is_some() {
                    self.named.insert(*range);
                } else {
                    self.had_early(*range, *floor_index, *generation);
                }
                self.landed(*range, descriptors);
            }
            TraceEvent::RangeSplit {
                range,
                right,
                key,
                index,
            } => {
                if let Some((agreed_right, agreed_key)) = self.splits.get(&(*range, *index)) {
                    if (*agreed_right, agreed_key) != (*right, key) {
                        self.fail(format!(
                            "node {node:?}'s replica of range {range} split at index {index} \
                             with right half {right} at {key:?}, where the first apply of that \
                             split had right half {agreed_right} at {agreed_key:?}"
                        ));
                    }
                    return;
                }
                let older = (self.early.get(right))
                    .is_some_and(|had| had.iter().any(|early| early.index < *index));
                if self.named.contains(right) || older {
                    self.fail(taken_before(*range, *index, *right));
                    return;
                }
                if descriptors.before(*range, *index).is_some() {
                    self.named.insert(*range);
                } else {
                    let below = index.saturating_sub(1);
                    let (at, generation) = (descriptors.stated_ahead(node, *range, below))
                        .map_or((below, u64::MAX), |(at, held)| (at, held.generation));
                    self.had_early(*range, at, generation);
                }
                self.named.insert(*right);
                self.splits.insert((*range, *index), (*right, key.clone()));
                self.pending.insert((*range, *index), *right);
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                effect,
                ..
            } => {
                let stated = descriptors
                    .stated_ahead(node, *range, index.saturating_sub(1))
                    .map(|(at, held)| (at, held.generation));
                if let Some(configuration) = configuration {
                    let what = ChangeOf::Configuration(configuration);
                    let (range, index) = (*range, *index);
                    self.judge_or_wait(
                        Change {
                            range,
                            index,
                            stated,
                            what,
                            at_once: None,
                        },
                        descriptors,
                    );
                }
                self.landed(*range, descriptors);
                let Some(right) = self.pending.remove(&(*range, *index)) else {
                    return;
                };
                if *effect != ApplyEffect::Took {
                    self.fail(format!(
                        "range {range}'s split at index {index} was traced and its apply's \
                         effect is {effect:?}, not `took`"
                    ));
                    return;
                }
                let Some((_, key)) = self.splits.get(&(*range, *index)) else {
                    return;
                };
                let what = ChangeOf::Split {
                    right,
                    key: key.clone(),
                };
                let (range, index) = (*range, *index);
                self.judge_or_wait(
                    Change {
                        range,
                        index,
                        stated,
                        what,
                        at_once: None,
                    },
                    descriptors,
                );
                self.check_id(range, index, right, *entry_term, ids);
            }
            _ => {}
        }
    }

    fn check_values(
        &mut self,
        parent: u64,
        index: u64,
        right: u64,
        key: &Bytes,
        descriptors: &Descriptors,
    ) {
        let Some(before) = descriptors.before(parent, index).cloned() else {
            self.fail(format!(
                "range {parent} split at index {index} with no descriptor in force before it"
            ));
            return;
        };
        let Some(left) = descriptors.at(parent, index).cloned() else {
            self.fail(format!(
                "range {parent} split at index {index} and traced no descriptor of its own \
                 at that index"
            ));
            return;
        };
        let expected_left = Held {
            start: before.start.clone(),
            end: key.clone(),
            generation: before.generation + 1,
            voters: before.voters.clone(),
            state: before.state.clone(),
        };
        if left != expected_left {
            self.fail(format!(
                "range {parent}'s value at its split's index {index} is {left:?}, where \
                 {expected_left:?} is what the split leaves (SHARD.md §5)"
            ));
            return;
        }
        let in_force = self.history.at(parent, index).filter(|held| !held.joint);
        let Some(voters) = in_force.map(|held| held.voters.clone()) else {
            self.fail(format!(
                "range {parent}'s split at index {index} took effect with no plain \
                 configuration in force at or below it (Q23)"
            ));
            return;
        };
        let Some(created) = descriptors.at(right, index).cloned() else {
            self.fail(format!(
                "range {parent}'s split at index {index} traced no creation of its right \
                 half {right} at that index"
            ));
            return;
        };
        let expected_right = Held {
            start: key.clone(),
            end: before.end.clone(),
            generation: before.generation + 1,
            voters,
            state: RangeState::Live,
        };
        if created != expected_right {
            self.fail(format!(
                "right half {right}'s creation at index {index} is {created:?}, where \
                 {expected_right:?} is what range {parent}'s split leaves (SHARD.md §5)"
            ));
            return;
        }
        match self.creations.get(&right) {
            Some((parent_named, floor_index, floor_term))
                if *parent_named == Some(parent) && *floor_index == index && *floor_term == 1 => {}
            Some((parent_named, floor_index, floor_term)) => {
                self.fail(format!(
                    "right half {right}'s creation names parent {parent_named:?} and floor \
                     ({floor_index}, {floor_term}), where the split of range {parent} at \
                     index {index} leaves ({index}, 1) (Q20)"
                ));
            }
            None => {
                self.fail(format!(
                    "right half {right} of range {parent}'s split at index {index} traced no \
                     `RangeCreated`"
                ));
            }
        }
    }

    fn check_id(&mut self, parent: u64, index: u64, right: u64, term: u64, ids: &IdsUnique) {
        let Some((leader, run)) = self.leaders.get(&(parent, term)).copied() else {
            self.fail(format!(
                "range {parent}'s split at index {index} was proposed in term {term}, whose \
                 leader traced no `RaftLeader`"
            ));
            return;
        };
        let Some(run) = run else {
            self.fail(format!(
                "range {parent}'s split at index {index} was proposed in term {term}, which \
                 node {leader} took office in with no run stated: no `RangesRestated` of \
                 that node since its last crash (SHARD.md §5, Q17)"
            ));
            return;
        };
        let holders = ids.holders_of(right);
        if holders.contains(&(leader, run)) {
            return;
        }
        if let Some((_, other)) = holders.iter().find(|(node, _)| *node == leader) {
            self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in a \
                 block granted to node {leader}'s run {other}, where node {leader} led range \
                 {parent} in the split entry's term {term} in its run {run} (SHARD.md §5's \
                 second rule, Q17: a node takes ids only from a block of its current run)"
            ));
            return;
        }
        match holders.first() {
            Some((holder, _)) => self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in a \
                 block granted to node {holder}, where node {leader} led range {parent} in \
                 the split entry's term {term} (SHARD.md §5, Q17)"
            )),
            None => self.fail(format!(
                "right half {right} of range {parent}'s split at index {index} lies in no \
                 block a `RangeIdsLeased` granted before it (SHARD.md §5, Q17)"
            )),
        }
    }

    pub fn ended(&self, descriptors: &Descriptors) -> Result<(), String> {
        self.verdict()?;
        if self.waiting.is_empty() && self.early.is_empty() {
            return Ok(());
        }
        let mut ended = self.clone();
        for change in &self.waiting {
            ended.violation = ended.violation.or_else(|| change.at_once.clone());
            ended.judge(change, descriptors);
        }
        for ((parent, index), (right, _)) in &self.splits {
            let unreached =
                |early: &Early| !descriptors.reaches(*right, early.index, early.generation);
            if (self.early.get(right)).is_some_and(|had| had.iter().any(unreached)) {
                ended.fail(taken_before(*parent, *index, *right));
            }
        }
        (ended.verdict()).map_err(|fault| format!("{fault}; {UNTRACED}"))
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct MetaNeverGoesBack {
    named: BTreeMap<Bytes, (Bytes, u64, u64)>,
    waiting: BTreeMap<(u64, u64), Vec<Waiting>>,
    waited: usize,
    agreed: usize,
    violation: Option<String>,
}

#[derive(Clone, Debug)]
struct Waiting {
    seq: usize,
    node: Option<u64>,
    index: u64,
    start: Bytes,
    end: Bytes,
    voters: Vec<u64>,
}

impl MetaNeverGoesBack {
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let (index, named) = match &record.event {
            TraceEvent::MetaApplied {
                index,
                descriptors: named,
            } => (index, named),
            TraceEvent::RangeCreated {
                range, generation, ..
            }
            | TraceEvent::RangeDescriptor {
                range, generation, ..
            } => {
                self.judge_waiting(*range, *generation, descriptors);
                return;
            }
            _ => return,
        };
        let node = record.node.map(|node| u64::from(node.get()));
        for meta in named {
            match descriptors.first_at_generation(meta.range, meta.generation) {
                None if descriptors
                    .stated_at_generation(meta.range, meta.generation)
                    .any(|held| {
                        held.start == meta.start
                            && held.end == meta.end
                            && held.voters == meta.voters
                    }) =>
                {
                    self.waiting
                        .entry((meta.range, meta.generation))
                        .or_default()
                        .push(Waiting {
                            seq: self.waited,
                            node,
                            index: *index,
                            start: meta.start.clone(),
                            end: meta.end.clone(),
                            voters: meta.voters.clone(),
                        });
                    self.waited += 1;
                }
                None => {
                    self.violation = Some(format!(
                        "meta never goes back: node {node:?}'s meta apply of {index} names \
                         range {} at generation {} as [{:?}, {:?}) with voters {:?}, which \
                         check 7 had not traced before it and no replica had stated exactly \
                         (SHARD.md §8, check 16)",
                        meta.range, meta.generation, meta.start, meta.end, meta.voters
                    ));
                    return;
                }
                Some(held)
                    if held.start != meta.start
                        || held.end != meta.end
                        || held.voters != meta.voters =>
                {
                    self.violation = Some(format!(
                        "meta never goes back: node {node:?}'s meta apply of {index} names \
                         range {} at generation {} as [{:?}, {:?}) with voters {:?}, where \
                         check 7 holds [{:?}, {:?}) with voters {:?}",
                        meta.range,
                        meta.generation,
                        meta.start,
                        meta.end,
                        meta.voters,
                        held.start,
                        held.end,
                        held.voters
                    ));
                    return;
                }
                Some(_) => {}
            }
            for (start, end) in &meta.won {
                if start >= end {
                    continue;
                }
                let overlapping: Vec<Bytes> = self
                    .named
                    .range::<[u8], _>((Excluded(&start[..]), Unbounded))
                    .take_while(|(_, (from, ..))| from < end)
                    .map(|(key, _)| key.clone())
                    .collect();
                let mut kept: Vec<(Bytes, Bytes, u64, u64)> = Vec::new();
                for key in overlapping {
                    let (from, generation, at) = self.named.remove(&key).expect("listed");
                    if at < *index && generation > meta.generation {
                        self.violation = Some(format!(
                            "meta never goes back: node {node:?}'s meta apply of {index} names \
                             [{start:?}, {end:?}) for range {} at generation {}, where meta \
                             named [{from:?}, {key:?}) at generation {generation} before it: \
                             the generation meta names never falls (SHARD.md §1, §8)",
                            meta.range, meta.generation
                        ));
                        return;
                    }
                    if at >= *index && generation < meta.generation {
                        self.violation = Some(format!(
                            "meta never goes back: node {node:?}'s meta apply of {index} names \
                             [{start:?}, {end:?}) for range {} at generation {}, where meta's \
                             apply of {at} named [{from:?}, {key:?}) at generation \
                             {generation}: the generation meta names never falls from one \
                             meta index to the next (SHARD.md §1, §8)",
                            meta.range, meta.generation
                        ));
                        return;
                    }
                    if from < *start {
                        self.named
                            .insert(start.clone(), (from.clone(), generation, at));
                    }
                    if key > *end {
                        self.named
                            .insert(key.clone(), (end.clone(), generation, at));
                    }
                    if at >= *index {
                        let from = if from < *start { start.clone() } else { from };
                        let to = if key > *end { end.clone() } else { key };
                        kept.push((from, to, generation, at));
                    }
                }
                let mut cursor = start.clone();
                for (from, to, generation, at) in kept {
                    if cursor < from {
                        self.named
                            .insert(from.clone(), (cursor.clone(), meta.generation, *index));
                    }
                    self.named.insert(to.clone(), (from, generation, at));
                    cursor = to;
                }
                if cursor < *end {
                    self.named
                        .insert(end.clone(), (cursor, meta.generation, *index));
                }
            }
        }
    }

    fn judge_waiting(&mut self, range: u64, generation: u64, descriptors: &Descriptors) {
        if !self.waiting.contains_key(&(range, generation)) {
            return;
        }
        let Some(held) = descriptors.first_at_generation(range, generation) else {
            return;
        };
        let Some(waiting) = self.waiting.remove(&(range, generation)) else {
            return;
        };
        for named in waiting {
            if held.start != named.start || held.end != named.end || held.voters != named.voters {
                self.violation = Some(format!(
                    "meta never goes back: node {:?}'s meta apply of {} names range {range} \
                     at generation {generation} as [{:?}, {:?}) with voters {:?}, where \
                     check 7 holds [{:?}, {:?}) with voters {:?}, first traced after the meta \
                     apply, which had named it on a replica's statement (SHARD.md §8, check 16)",
                    named.node,
                    named.index,
                    named.start,
                    named.end,
                    named.voters,
                    held.start,
                    held.end,
                    held.voters
                ));
                return;
            }
            self.agreed += 1;
        }
    }

    #[must_use]
    pub const fn waited(&self) -> usize {
        self.waited
    }

    #[must_use]
    pub const fn agreed(&self) -> usize {
        self.agreed
    }

    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.values().map(Vec::len).sum()
    }

    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let Some((range, generation, named)) = self
            .waiting
            .iter()
            .flat_map(|((range, generation), waiting)| {
                waiting
                    .iter()
                    .map(move |named| (*range, *generation, named))
            })
            .min_by_key(|(_, _, named)| named.seq)
        else {
            return Ok(());
        };
        Err(format!(
            "meta never goes back: node {:?}'s meta apply of {} names range {range} at \
             generation {generation}, which no apply traced by the run's end; only a \
             statement held it (SHARD.md §8, check 16)",
            named.node, named.index
        ))
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClientRefreshes {
    keys: BTreeMap<(u64, u64), Bytes>,
    sends: BTreeMap<(u64, u64), u64>,
    demanded: BTreeMap<(u64, u64), u64>,
    violation: Option<String>,
}

impl ClientRefreshes {
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op } => {
                let key = match op {
                    ClientOp::Put { key, .. }
                    | ClientOp::Get { key }
                    | ClientOp::Delete { key }
                    | ClientOp::Cas { key, .. } => key.clone(),
                };
                self.keys.insert((*client, *seq), key);
            }
            TraceEvent::ClientSend {
                client,
                seq,
                range,
                generation,
                invoked,
                ..
            } => {
                self.sends.insert((*client, *seq), *invoked);
                if let Some(&demanded) = self.demanded.get(&(*client, *invoked))
                    && *generation < demanded
                {
                    self.violation = Some(format!(
                        "client refreshes: client {client} sent operation {invoked} again as \
                         {seq} to range {range} at generation {generation}, after a mismatch \
                         named its key's owner at generation {demanded} (SHARD.md §3)"
                    ));
                }
            }
            TraceEvent::ClientMismatch {
                client,
                seq,
                descriptors,
            } => {
                let Some(&invoked) = self.sends.get(&(*client, *seq)) else {
                    return;
                };
                let Some(key) = self.keys.get(&(*client, invoked)) else {
                    return;
                };
                let encoded = user_key(key);
                let named = descriptors
                    .iter()
                    .filter(|(_, _, start, end)| start[..] <= encoded[..] && encoded[..] < end[..])
                    .map(|(_, generation, _, _)| *generation)
                    .max();
                if let Some(named) = named {
                    let demanded = self.demanded.entry((*client, invoked)).or_default();
                    *demanded = (*demanded).max(named);
                }
            }
            _ => {}
        }
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct PlaceholderGrantsNothing {
    held: BTreeSet<(u64, u64)>,
    placeholders: BTreeSet<(u64, u64)>,
    violation: Option<String>,
}

impl PlaceholderGrantsNothing {
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => {
                self.held.insert((node, *range));
                self.placeholders.remove(&(node, *range));
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                for range in ranges {
                    self.held.insert((node, *range));
                    self.placeholders.remove(&(node, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.held.remove(&(node, *range));
            }
            TraceEvent::RaftRefused { .. } => {
                self.held.retain(|(of, _)| *of != node);
            }
            TraceEvent::RangeReplicaCreated { range } => {
                self.placeholders.insert((node, *range));
            }
            TraceEvent::RaftVote {
                range,
                term,
                candidate,
                granted: true,
                pre,
                ..
            } if !self.held.contains(&(node, *range)) => {
                let what = if *pre { "pre-vote" } else { "vote" };
                let whose = if self.placeholders.contains(&(node, *range)) {
                    "its placeholder"
                } else {
                    "a node that holds no replica of it"
                };
                self.violation = Some(format!(
                    "placeholder grants nothing: node {node} granted range {range}'s {what} \
                     in term {term} to node {candidate} from {whose}, having traced no \
                     `RangeCreated` of range {range} and no `RangesRestated` naming it since \
                     its last `RangeRemoved` of it or its last `RaftRefused` \
                     (SHARD.md §5, §8, check 20; Q22)"
                ));
            }
            _ => {}
        }
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Tiling {
    keyspace: BTreeMap<Bytes, Bytes>,
    bootstrapped: BTreeSet<u64>,
    latest: BTreeMap<u64, Tile>,
    merged: BTreeSet<u64>,
    dropped: BTreeMap<u64, u64>,
    gap: Option<(Bytes, Bytes)>,
    waiting: Vec<Gap>,
    overlaps: Vec<Overlapped>,
    waited: usize,
    violation: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tile {
    index: u64,
    start: Bytes,
    end: Bytes,
}

#[derive(Clone, Debug)]
struct Gap {
    start: Bytes,
    end: Bytes,
    stated: Vec<(u64, Statement)>,
    words: String,
}

#[derive(Clone, Debug)]
struct Overlapped {
    range: u64,
    other: u64,
    clear: Vec<Statement>,
    words: String,
}

impl Tiling {
    pub fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        if self.violation.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                floor_index,
                ..
            } => {
                let mut widened = false;
                if *cause == RangeCause::Bootstrap
                    && !self.bootstrapped.contains(range)
                    && let Some(held) = descriptors.at(*range, *floor_index)
                {
                    self.bootstrapped.insert(*range);
                    self.widen(held.start.clone(), held.end.clone());
                    widened = true;
                }
                self.refresh(*range, descriptors, node, "creation", widened);
                self.settle(descriptors);
            }
            TraceEvent::RangeDescriptor { range, .. } => {
                self.refresh(*range, descriptors, node, "descriptor", false);
                self.settle(descriptors);
            }
            TraceEvent::RangeMerged {
                right, right_index, ..
            } => {
                if self.merged.insert(*right) {
                    let highest = descriptors
                        .by_range
                        .get(right)
                        .and_then(BTreeMap::last_key_value)
                        .map_or(0, |(index, _)| *index);
                    self.dropped.insert(*right, highest.max(*right_index));
                    self.gap = self.first_gap();
                    self.settle(descriptors);
                }
            }
            TraceEvent::RaftApply {
                range,
                index,
                effect: effect @ (ApplyEffect::Took | ApplyEffect::Aborted | ApplyEffect::Refused),
                ..
            } => {
                if self.gap.is_none() {
                    return;
                }
                let stated: Vec<_> = descriptors.stated_past_the_latest().collect();
                let spans = in_order(stated.iter().map(|(_, statement)| &statement.held));
                for (start, end) in self.gaps() {
                    let words = format!(
                        "ranges tile the keyspace: after node {node:?}'s apply of range \
                         {range}'s index {index}, a range command that applied as {}, no \
                         range's latest span holds {start:?}..{end:?} of the keyspace the \
                         bootstrap made addressable (SHARD.md §1, §8, check 19)",
                        effect.as_str()
                    );
                    if !uncovered(&start, &end, &spans).is_empty() {
                        self.violation = Some(words);
                        return;
                    }
                    if !(self.waiting.iter()).any(|gap| (&gap.start, &gap.end) == (&start, &end)) {
                        let stated = stated.iter().map(|&(of, it)| (of, it.clone())).collect();
                        self.waiting.push(Gap {
                            start,
                            end,
                            stated,
                            words,
                        });
                        self.waited += 1;
                    }
                }
            }
            _ => {}
        }
    }

    fn widen(&mut self, start: Bytes, end: Bytes) {
        if start >= end {
            return;
        }
        let (mut low, mut high) = (start, end);
        let met: Vec<Bytes> = self
            .keyspace
            .range(..=high.clone())
            .filter(|(_, until)| **until >= low)
            .map(|(from, _)| from.clone())
            .collect();
        for from in met {
            if let Some(until) = self.keyspace.remove(&from) {
                low = low.min(from);
                high = high.max(until);
            }
        }
        self.keyspace.insert(low, high);
    }

    fn refresh(
        &mut self,
        range: u64,
        descriptors: &Descriptors,
        node: Option<u64>,
        what: &str,
        widened: bool,
    ) {
        let Some(values) = descriptors.by_range.get(&range) else {
            if widened {
                self.gap = self.first_gap();
            }
            return;
        };
        let Some((index, held)) = values.last_key_value() else {
            return;
        };
        let back = self.dropped.get(&range).is_some_and(|above| index > above);
        if back {
            self.dropped.remove(&range);
        }
        let tile = Tile {
            index: *index,
            start: held.start.clone(),
            end: held.end.clone(),
        };
        let changed = self.latest.get(&range) != Some(&tile);
        if changed {
            self.latest.insert(range, tile.clone());
        }
        if !(changed || back || widened) {
            return;
        }
        if (changed || back) && !self.dropped.contains_key(&range) {
            let mut waits = Vec::new();
            for (other, held) in &self.latest {
                if *other == range
                    || self.dropped.contains_key(other)
                    || held.start >= tile.end
                    || tile.start >= held.end
                {
                    continue;
                }
                let words = format!(
                    "ranges tile the keyspace: range {range}'s latest span {:?}..{:?}, its \
                     value at index {}, overlaps range {other}'s, {:?}..{:?} at index {}, at \
                     node {node:?}'s {what} (SHARD.md §8, check 19)",
                    tile.start, tile.end, tile.index, held.start, held.end, held.index
                );
                let clear: Vec<Statement> = (descriptors.stated_past_the_latest())
                    .filter(|(of, stated)| {
                        let held = &stated.held;
                        of == other && (held.start >= tile.end || tile.start >= held.end)
                    })
                    .map(|(_, stated)| stated.clone())
                    .collect();
                if clear.is_empty() {
                    self.violation = Some(words);
                    return;
                }
                waits.push(Overlapped {
                    range,
                    other: *other,
                    clear,
                    words,
                });
            }
            self.waited += waits.len();
            self.overlaps.extend(waits);
        }
        self.gap = self.first_gap();
    }

    fn settle(&mut self, descriptors: &Descriptors) {
        if self.waiting.is_empty() && self.overlaps.is_empty() {
            return;
        }
        let mut waiting = std::mem::take(&mut self.waiting);
        let mut overlaps = std::mem::take(&mut self.overlaps);
        let spans = self.spans();
        waiting.retain(|gap| {
            let landed = (gap.stated.iter())
                .filter(|(range, statement)| descriptors.landed(*range, statement));
            let landed = in_order(landed.map(|(_, statement)| &statement.held));
            !uncovered(&gap.start, &gap.end, &spans).is_empty()
                || !uncovered(&gap.start, &gap.end, &landed).is_empty()
        });
        overlaps.retain(|overlap| {
            let live =
                |range| (self.latest.get(&range)).filter(|_| !self.dropped.contains_key(&range));
            let meet = matches!((live(overlap.range), live(overlap.other)), (Some(one), Some(two))
                if one.start < two.end && two.start < one.end);
            let landed = |statement: &Statement| descriptors.landed(overlap.other, statement);
            meet || !overlap.clear.iter().any(landed)
        });
        (self.waiting, self.overlaps) = (waiting, overlaps);
    }

    fn first_gap(&self) -> Option<(Bytes, Bytes)> {
        self.gaps().into_iter().next()
    }

    fn gaps(&self) -> Vec<(Bytes, Bytes)> {
        let spans = self.spans();
        (self.keyspace.iter())
            .flat_map(|(from, until)| uncovered(from, until, &spans))
            .collect()
    }

    fn spans(&self) -> Vec<(&Bytes, &Bytes)> {
        let mut spans: Vec<(&Bytes, &Bytes)> = self
            .latest
            .iter()
            .filter(|(range, _)| !self.dropped.contains_key(range))
            .map(|(_, tile)| (&tile.start, &tile.end))
            .collect();
        spans.sort();
        spans
    }

    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let gap = self.waiting.first().map(|gap| &gap.words);
        let overlap = self.overlaps.first().map(|overlap| &overlap.words);
        (gap.or(overlap)).map_or(Ok(()), |words| Err(format!("{words}; {UNTRACED}")))
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

fn in_order<'a>(held: impl Iterator<Item = &'a Held>) -> Vec<(&'a Bytes, &'a Bytes)> {
    let mut spans: Vec<_> = held.map(|held| (&held.start, &held.end)).collect();
    spans.sort();
    spans
}

fn uncovered(from: &Bytes, until: &Bytes, spans: &[(&Bytes, &Bytes)]) -> Vec<(Bytes, Bytes)> {
    let mut gaps = Vec::new();
    let mut covered = from;
    for (start, end) in spans {
        if covered >= until || *start >= until {
            break;
        }
        if *start > covered {
            gaps.push((covered.clone(), (*start).clone()));
        }
        covered = (*end).max(covered);
    }
    if covered < until {
        gaps.push((covered.clone(), until.clone()));
    }
    gaps
}

#[derive(Clone, Debug)]
struct ElectedLeader {
    term: u64,
    last_before_election: u64,
    first_apply: Option<u64>,
}

#[derive(Clone, Debug, Default)]
struct ChangeAfterFirstApply {
    leaders: BTreeMap<(u64, u64), ElectedLeader>,
    violation: Option<String>,
}

impl ChangeAfterFirstApply {
    fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        match &record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                last_index,
            } => {
                self.leaders.insert(
                    (*server, *range),
                    ElectedLeader {
                        term: *term,
                        last_before_election: *last_index,
                        first_apply: None,
                    },
                );
            }
            TraceEvent::RaftTerm { server, range, .. }
            | TraceEvent::RaftRecovered { server, range, .. } => {
                self.leaders.remove(&(*server, *range));
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                ..
            } => {
                if let Some(leader) = self.leaders.get_mut(&(*server, *range))
                    && leader.term == *entry_term
                    && *index > leader.last_before_election
                {
                    leader.first_apply.get_or_insert(*index);
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                term,
                applied,
                ..
            } => {
                let server = record.node.map(|node| u64::from(node.get()));
                let first = server
                    .and_then(|id| self.leaders.get(&(id, *range)))
                    .filter(|leader| leader.term == *term)
                    .and_then(|leader| leader.first_apply);
                if first.is_none_or(|index| index > *applied) {
                    self.violation = Some(format!(
                        "membership change before first apply: server {server:?} accepted a change \
                         of range {range} in term {term} at applied index {applied}. Its first \
                         observed apply in that term was {first:?}"
                    ));
                }
            }
            _ => {}
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fold {
    DescriptorAgreement,
    ServingWithinSpan,
    GenerationsRise,
    MetaNeverGoesBack,
    ClientRefreshes,
    RangeIds,
    SplitLineage,
    Overlap,
    RightHalf,
    InstallSpan,
    CreatedTwice,
    NonVoterSplit,
    PlaceholderGrants,
    Tiling,
    ChangeAfterFirstApply,
    RemovalProof,
    ReplicationFactor,
    RemovalDurability,
    ReturnAfterRemoval,
    MoveBound,
    InstalledState,
}

impl Fold {
    pub const ALL: [Self; 21] = [
        Self::DescriptorAgreement,
        Self::ServingWithinSpan,
        Self::GenerationsRise,
        Self::MetaNeverGoesBack,
        Self::ClientRefreshes,
        Self::RangeIds,
        Self::SplitLineage,
        Self::PlaceholderGrants,
        Self::Overlap,
        Self::InstallSpan,
        Self::CreatedTwice,
        Self::NonVoterSplit,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
        Self::MoveBound,
        Self::Tiling,
        Self::RightHalf,
        Self::InstalledState,
    ];

    pub const VERDICT: [Self; 19] = [
        Self::DescriptorAgreement,
        Self::ServingWithinSpan,
        Self::GenerationsRise,
        Self::MetaNeverGoesBack,
        Self::ClientRefreshes,
        Self::RangeIds,
        Self::SplitLineage,
        Self::PlaceholderGrants,
        Self::Overlap,
        Self::InstallSpan,
        Self::CreatedTwice,
        Self::NonVoterSplit,
        Self::ChangeAfterFirstApply,
        Self::RemovalProof,
        Self::ReplicationFactor,
        Self::RemovalDurability,
        Self::ReturnAfterRemoval,
        Self::MoveBound,
        Self::Tiling,
    ];

    #[must_use]
    pub const fn check(self) -> u32 {
        match self {
            Self::DescriptorAgreement => 7,
            Self::Overlap
            | Self::RightHalf
            | Self::InstallSpan
            | Self::CreatedTwice
            | Self::NonVoterSplit => 8,
            Self::ServingWithinSpan => 9,
            Self::GenerationsRise => 10,
            Self::MetaNeverGoesBack => 16,
            Self::ClientRefreshes => 17,
            Self::RangeIds | Self::SplitLineage => 18,
            Self::Tiling => 19,
            Self::PlaceholderGrants => 20,
            Self::ChangeAfterFirstApply => 22,
            Self::RemovalProof => 14,
            Self::ReplicationFactor => 15,
            Self::RemovalDurability => 21,
            Self::ReturnAfterRemoval => 23,
            Self::MoveBound => 0,
            Self::InstalledState => 24,
        }
    }

    #[must_use]
    pub const fn words(self) -> &'static str {
        match self {
            Self::DescriptorAgreement => "descriptor agreement:",
            Self::ServingWithinSpan => "serving within span:",
            Self::GenerationsRise => "owners' generations:",
            Self::MetaNeverGoesBack => "meta never goes back:",
            Self::ClientRefreshes => "client refreshes:",
            Self::RangeIds => "range ids:",
            Self::SplitLineage => "descriptor lineage:",
            Self::Overlap
            | Self::RightHalf
            | Self::InstallSpan
            | Self::CreatedTwice
            | Self::NonVoterSplit => "one owner per key:",
            Self::PlaceholderGrants => "placeholder grants nothing:",
            Self::Tiling => "ranges tile the keyspace:",
            Self::ChangeAfterFirstApply => "membership change before first apply:",
            Self::RemovalProof => "removal proof:",
            Self::ReplicationFactor => "replication factor:",
            Self::RemovalDurability => "removal durability:",
            Self::ReturnAfterRemoval => "return after removal:",
            Self::MoveBound => "move bound:",
            Self::InstalledState => "installed state:",
        }
    }
}

impl std::fmt::Display for Fold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let words = self.words();
        if self.check() == 0 {
            return write!(f, "the {}", words.strip_suffix(':').unwrap_or(words));
        }
        let clause = match self {
            Self::Overlap => ", the overlap clause",
            Self::RightHalf => ", the right half's clause",
            Self::InstallSpan => ", the install clause",
            Self::CreatedTwice => ", the created-twice clause",
            Self::NonVoterSplit => ", the non-voter's clause",
            _ => "",
        };
        write!(
            f,
            "check {} ({}{clause})",
            self.check(),
            words.strip_suffix(':').unwrap_or(words)
        )
    }
}

#[derive(Clone, Debug, Default)]
pub struct Checker {
    active: bool,
    descriptors: Descriptors,
    owners: OneOwnerPerKey,
    serving: ServingWithinSpan,
    generations: GenerationsRise,
    meta: MetaNeverGoesBack,
    refreshes: ClientRefreshes,
    ids: IdsUnique,
    lineage: SplitLineage,
    nonvoters: NonVoters,
    placeholders: PlaceholderGrantsNothing,
    tiling: Tiling,
    changes: ChangeAfterFirstApply,
    evidence: RemovalEvidence,
    returning: Returning,
    durability: durable::RemovalDurability,
    installed: installed::InstalledStates,
    factor: Option<factor::ReplicationFactor>,
    moves: moves::MoveBound,
    readd: ReaddWindow,
    routes: Routes,
}

impl Checker {
    #[must_use]
    pub fn new(active: bool) -> Self {
        Self {
            active,
            ..Self::default()
        }
    }

    #[must_use]
    pub fn for_moves() -> Self {
        Self {
            factor: Some(factor::ReplicationFactor::default()),
            ..Self::new(true)
        }
    }

    #[must_use]
    pub const fn asks(&self, fold: Fold) -> bool {
        self.active && (!matches!(fold, Fold::ReplicationFactor) || self.factor.is_some())
    }

    pub fn push(&mut self, record: &TraceRecord) {
        if !self.active {
            return;
        }
        self.descriptors.push(record);
        self.owners.push(record);
        self.serving.push(record, &self.descriptors);
        self.generations.push(record, &self.descriptors);
        self.meta.push(record, &self.descriptors);
        self.refreshes.push(record);
        self.ids.push(record);
        self.lineage.push(record, &self.descriptors, &self.ids);
        self.nonvoters.push(record, &self.lineage.history);
        self.placeholders.push(record);
        self.tiling.push(record, &self.descriptors);
        self.changes.push(record);
        self.evidence.push(record, &self.descriptors);
        self.returning.push(record);
        self.durability.push(record, &self.descriptors);
        self.installed.push(record);
        if let Some(factor) = &mut self.factor {
            factor.push(record);
        }
        self.moves.push(record);
        self.readd.push(record);
        self.routes.push(record);
    }

    #[must_use]
    pub fn routes(&self) -> &Routes {
        &self.routes
    }

    #[must_use]
    pub const fn moves_ended(&self) -> (Duration, usize) {
        self.moves.ended
    }

    #[must_use]
    pub fn readd_window(&self) -> &ReaddWindow {
        &self.readd
    }

    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    #[must_use]
    pub fn descriptors(&self) -> &Descriptors {
        &self.descriptors
    }

    #[must_use]
    pub fn owners(&self) -> &OneOwnerPerKey {
        &self.owners
    }

    pub fn verdict_of(&self, fold: Fold) -> Result<(), String> {
        match fold {
            Fold::DescriptorAgreement => self.descriptors.verdict(),
            Fold::ServingWithinSpan => self.serving.verdict(),
            Fold::GenerationsRise => self.generations.verdict(),
            Fold::MetaNeverGoesBack => self.meta.verdict(),
            Fold::ClientRefreshes => self.refreshes.verdict(),
            Fold::RangeIds => self.ids.verdict(),
            Fold::SplitLineage => self.lineage.verdict(),
            Fold::Overlap => self.owners.overlap_verdict(),
            Fold::RightHalf => self.owners.right_half_verdict(),
            Fold::InstallSpan => self.owners.install_verdict(),
            Fold::CreatedTwice => self.owners.created_twice_verdict(),
            Fold::NonVoterSplit => self.nonvoters.verdict(),
            Fold::PlaceholderGrants => self.placeholders.verdict(),
            Fold::Tiling => self.tiling.verdict(),
            Fold::ChangeAfterFirstApply => self.changes.violation.clone().map_or(Ok(()), Err),
            Fold::RemovalProof => self.evidence.verdict(),
            Fold::ReplicationFactor => self
                .factor
                .as_ref()
                .and_then(|factor| factor.error.clone())
                .map_or(Ok(()), Err),
            Fold::RemovalDurability => self.durability.verdict(),
            Fold::ReturnAfterRemoval => self.returning.verdict(),
            Fold::MoveBound => self.moves.error.clone().map_or(Ok(()), Err),
            Fold::InstalledState => self.installed.verdict(),
        }
    }

    pub fn verdicts(&self) -> [(Fold, Result<(), String>); 21] {
        Fold::ALL.map(|fold| (fold, self.verdict_of(fold)))
    }

    pub fn verdict(&self) -> Result<(), String> {
        Fold::VERDICT
            .into_iter()
            .try_for_each(|fold| self.verdict_of(fold))
            .and_then(|()| self.readd.verdict())
            .and_then(|()| self.routes.verdict())
    }

    #[must_use]
    pub const fn meta(&self) -> &MetaNeverGoesBack {
        &self.meta
    }

    #[must_use]
    pub const fn waited(&self) -> [(Fold, usize); 5] {
        [
            (Fold::ServingWithinSpan, self.serving.waited),
            (Fold::GenerationsRise, self.generations.waited),
            (Fold::SplitLineage, self.lineage.waited),
            (Fold::Tiling, self.tiling.waited),
            (Fold::NonVoterSplit, self.nonvoters.waited),
        ]
    }

    pub fn ended(&self) -> Result<(), String> {
        self.verdict()
            .and_then(|()| self.ended_beside_the_readd_window())
    }

    pub fn ended_beside_the_readd_window(&self) -> Result<(), String> {
        (Fold::VERDICT.into_iter()).try_for_each(|fold| self.verdict_of(fold))?;
        (Fold::ALL.into_iter())
            .filter(|fold| *fold != Fold::RightHalf)
            .try_for_each(|fold| self.ended_of(fold))
    }

    pub fn ended_of(&self, fold: Fold) -> Result<(), String> {
        match fold {
            Fold::ServingWithinSpan => self.serving.ended(&self.descriptors),
            Fold::GenerationsRise => self.generations.ended(&self.descriptors),
            Fold::MetaNeverGoesBack => self.meta.ended(),
            Fold::SplitLineage => self.lineage.ended(&self.descriptors),
            Fold::Tiling => self.tiling.ended(),
            Fold::NonVoterSplit => self.nonvoters.ended(&self.lineage.history),
            Fold::DescriptorAgreement
            | Fold::ClientRefreshes
            | Fold::RangeIds
            | Fold::Overlap
            | Fold::RightHalf
            | Fold::InstallSpan
            | Fold::CreatedTwice
            | Fold::PlaceholderGrants
            | Fold::ChangeAfterFirstApply
            | Fold::RemovalProof
            | Fold::ReplicationFactor
            | Fold::RemovalDurability
            | Fold::ReturnAfterRemoval
            | Fold::MoveBound
            | Fold::InstalledState => self.verdict_of(fold),
        }
    }

    pub fn ends(&self) -> [(Fold, Result<(), String>); 21] {
        Fold::ALL.map(|fold| (fold, self.ended_of(fold)))
    }
}

#[must_use]
pub fn folded(records: &[TraceRecord]) -> Checker {
    let mut checker = Checker::new(true);
    checker.extend(records);
    checker
}

#[must_use]
pub fn folded_for_moves(records: &[TraceRecord]) -> Checker {
    let mut checker = Checker::for_moves();
    checker.extend(records);
    checker
}

pub fn all(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).ended()
}

pub fn all_for_moves(records: &[TraceRecord]) -> Result<(), String> {
    folded_for_moves(records).ended()
}

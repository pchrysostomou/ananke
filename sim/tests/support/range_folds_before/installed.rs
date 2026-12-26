use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, TraceEvent};
use ananke_raft::apply::user_key_of;
use ananke_raft::store::KeyPrefix;
use bytes::Bytes;

use super::raft_group_of;

type Replica = (u64, u64);

type Identity = (u64, u64, u64);

#[derive(Clone, Copy, Debug)]
struct UserKeys {
    node: u64,
    keys: u64,
    digest: u64,
}

impl UserKeys {
    fn same_as(self, other: Self) -> bool {
        (self.keys, self.digest) == (other.keys, other.digest)
    }
}

impl std::fmt::Display for UserKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} user keys, digest {:#x}", self.keys, self.digest)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Installed {
    pub server: u64,
    pub range: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub at: Instant,
}

#[derive(Clone, Debug)]
struct Left {
    numbered: Instant,
    at: Instant,
    older: Vec<Bytes>,
    newer: Vec<Bytes>,
    install: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstallCounts {
    pub takes: usize,
    pub takes_unread: usize,
    pub compared: usize,
    pub untaken: usize,
    pub moved_on: usize,
    pub cut: usize,
    pub of_others: usize,
}

impl std::ops::AddAssign for InstallCounts {
    fn add_assign(&mut self, other: Self) {
        self.takes += other.takes;
        self.takes_unread += other.takes_unread;
        self.compared += other.compared;
        self.untaken += other.untaken;
        self.moved_on += other.moved_on;
        self.cut += other.cut;
        self.of_others += other.of_others;
    }
}

impl std::fmt::Display for InstallCounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 24 compared {} installs with their takes, of {} takes read back; it did not \
             compare {} installs whose take was not read back, {} whose replica had applied more \
             and {} cut short, and {} takes were not read back in time; {} keys beside the \
             installs were of other ranges' entries",
            self.compared,
            self.takes,
            self.untaken,
            self.moved_on,
            self.cut,
            self.takes_unread,
            self.of_others
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct InstalledStates {
    takes: BTreeMap<Identity, UserKeys>,
    taking: BTreeMap<Replica, Identity>,
    starting: BTreeSet<u64>,
    installing: BTreeSet<Replica>,
    differing: BTreeMap<Replica, (Installed, String)>,
    named: BTreeMap<(u64, Bytes), BTreeMap<u64, Instant>>,
    left: BTreeMap<Replica, Left>,
    compared: Vec<Installed>,
    counts: InstallCounts,
    violation: Option<String>,
}

impl InstalledStates {
    pub(super) fn push(&mut self, record: &TraceRecord) {
        self.settle(record.at);
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::SpanInstalled { spans, .. } => {
                for (start, end) in spans {
                    let range = raft_group_of(start)
                        .filter(|range| KeyPrefix::group(*range).span().end == *end);
                    if let Some(range) = range
                        && !self.installing.insert((node, range))
                    {
                        self.counts.cut += 1;
                    }
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.installing.remove(&(node, *range));
            }
            TraceEvent::RaftSnapshot {
                range,
                last_index,
                last_term,
                taken: true,
                ..
            } if !self.starting.contains(&node) => {
                let identity = (*range, *last_index, *last_term);
                if self.taking.insert((node, *range), identity).is_some() {
                    self.counts.takes_unread += 1;
                }
            }
            TraceEvent::RaftSnapshotState {
                server,
                range,
                last_index,
                last_term,
                applied,
                user_keys,
                user_digest,
                ..
            } => {
                let replica = (node, *range);
                let identity = (*range, *last_index, *last_term);
                let held = UserKeys {
                    node,
                    keys: *user_keys,
                    digest: *user_digest,
                };
                if self.taking.get(&replica) == Some(&identity) {
                    self.taking.remove(&replica);
                    self.took(identity, held, *applied);
                    return;
                }
                self.installing.remove(&replica);
                let install = Installed {
                    server: *server,
                    range: *range,
                    last_index: *last_index,
                    last_term: *last_term,
                    at: record.at,
                };
                self.installed(install, held, *applied);
            }
            TraceEvent::RaftSnapshotLeft {
                range,
                last_index,
                last_term,
                older,
                newer,
                ..
            } => {
                let left = Left {
                    numbered: record.decided,
                    at: record.at,
                    older: older.clone(),
                    newer: newer.clone(),
                    install: format!(
                        "installed state: node {node} installed range {range}'s snapshot at \
                         index {last_index} of term {last_term}"
                    ),
                };
                self.left.insert((node, *range), left);
            }
            TraceEvent::RaftApply {
                range,
                index,
                key,
                effect,
                ..
            } => {
                if let (Some(key), ApplyEffect::Applied) = (key, effect) {
                    let named = self.named.entry((node, key.clone())).or_default();
                    named.insert(*range, record.at);
                }
                let replica = (node, *range);
                if self
                    .differing
                    .get(&replica)
                    .is_some_and(|(install, _)| *index > install.last_index)
                {
                    self.differing.remove(&replica);
                    self.counts.moved_on += 1;
                }
            }
            TraceEvent::RangesRestated { .. } => {
                self.starting.remove(&node);
            }
            TraceEvent::NodeCrashed { .. } => {
                self.starting.insert(node);
                let before = self.counts();
                self.taking.retain(|(of, _), _| *of != node);
                self.installing.retain(|(of, _)| *of != node);
                self.differing.retain(|(of, _), _| *of != node);
                self.left.retain(|(of, _), _| *of != node);
                let after = self.counts();
                self.counts.takes_unread += before.takes_unread - after.takes_unread;
                self.counts.cut += before.cut - after.cut;
            }
            _ => {}
        }
    }

    fn settle(&mut self, now: Instant) {
        if self.left.values().any(|left| left.at < now) {
            for ((node, range), left) in std::mem::take(&mut self.left) {
                self.gave_up(node, range, &left);
            }
        }
        if self.differing.values().any(|(install, _)| install.at < now) {
            for (_, words) in std::mem::take(&mut self.differing).into_values() {
                self.violation.get_or_insert(words);
            }
        }
    }

    fn gave_up(&mut self, node: u64, range: u64, left: &Left) {
        let of_another = |found: &&Bytes| {
            let key = user_key_of(found).map(Bytes::copy_from_slice);
            let Some(named) = key.and_then(|key| self.named.get(&(node, key))) else {
                return false;
            };
            let own = named.get(&range).is_some_and(|at| *at > left.numbered);
            let mut others = named.iter().filter(|(of, _)| **of != range);
            !own && others.any(|(_, at)| *at >= left.numbered)
        };
        let (others, own): (Vec<_>, Vec<_>) = left.newer.iter().partition(of_another);
        self.counts.of_others += others.len();
        let keys: Vec<&Bytes> = left.older.iter().chain(own).collect();
        if let Some(first) = keys.first() {
            let first = user_key_of(first).unwrap_or(first).escape_ascii();
            self.violation.get_or_insert(format!(
                "{} and left {} keys in the span that it gave up, {} of them from before the \
                 switch, the first \"{first}\"",
                left.install,
                keys.len(),
                left.older.len()
            ));
        }
    }

    fn took(&mut self, identity: Identity, held: UserKeys, applied: u64) {
        let (range, last_index, last_term) = identity;
        if applied != last_index || self.installing.contains(&(held.node, range)) {
            self.counts.takes_unread += 1;
            return;
        }
        self.counts.takes += 1;
        let first = *self.takes.entry(identity).or_insert(held);
        if !held.same_as(first) {
            self.violation.get_or_insert_with(|| {
                format!(
                    "installed state: node {} took range {range} at index {last_index} of term \
                     {last_term} and held {held}, where node {}'s take there held {first}",
                    held.node, first.node
                )
            });
        }
    }

    fn installed(&mut self, install: Installed, held: UserKeys, applied: u64) {
        let Installed {
            range,
            last_index,
            last_term,
            ..
        } = install;
        let what = format!(
            "installed state: node {} installed range {range}'s snapshot at index {last_index} \
             of term {last_term}",
            held.node
        );
        if applied < last_index {
            self.violation
                .get_or_insert(format!("{what} and is applied at {applied}"));
            return;
        }
        let Some(take) = self.takes.get(&(range, last_index, last_term)) else {
            self.counts.untaken += 1;
            return;
        };
        if held.same_as(*take) {
            self.counts.compared += 1;
            self.compared.push(install);
        } else if applied > last_index {
            self.counts.moved_on += 1;
        } else {
            let words = format!(
                "{what} and holds {held}, where node {}'s take of it held {take}",
                take.node
            );
            self.differing.insert((held.node, range), (install, words));
        }
    }

    pub(super) fn counts(&self) -> InstallCounts {
        InstallCounts {
            takes_unread: self.counts.takes_unread + self.taking.len(),
            cut: self.counts.cut + self.installing.len() + self.differing.len(),
            ..self.counts
        }
    }

    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[must_use]
pub fn installs_compared(records: &[TraceRecord]) -> Vec<Installed> {
    let mut states = InstalledStates::default();
    for record in records {
        states.push(record);
    }
    states.compared
}

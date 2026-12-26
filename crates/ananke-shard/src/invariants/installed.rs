//! SHARD.md §8's check 24: an install puts down what its take held.

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, TraceEvent};
use ananke_raft::apply::user_key_of;
use ananke_raft::steps::{Map, Set};
use ananke_raft::store::KeyPrefix;
use bytes::Bytes;

use super::raft_group_of;

/// A node, and the range whose replica on it is meant.
type Replica = (u64, u64);

/// A snapshot's identity: its range, its last index and that entry's term.
type Identity = (u64, u64, u64);

/// The user keys that a node read back: how many, and their digest.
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

/// An install that its server has read back.
// D-216
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Installed {
    /// The server that installed.
    pub server: u64,
    /// The range.
    pub range: u64,
    /// The snapshot's last index.
    pub last_index: u64,
    /// That entry's term.
    pub last_term: u64,
    /// When the server read it back.
    pub at: Instant,
}

/// What a node read in the part of its range's span that an install gave up.
#[derive(Clone, Debug)]
struct Left {
    /// When the engine numbered the install's switch.
    numbered: Instant,
    /// When the node read the keys.
    at: Instant,
    /// Those that the switch left.
    older: Vec<Bytes>,
    /// Those written since the numbering.
    newer: Vec<Bytes>,
    /// The install, in the violation's words.
    install: String,
}

/// How often check 24 had something to compare. Every take of a run is counted once, and so is
/// every install that began, unless it is the violation.
// D-216
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstallCounts {
    /// Takes that were read back while the replica stood at the snapshot.
    pub takes: usize,
    /// Takes that were not: the replica had changed, or a crash or the run's end came first.
    pub takes_unread: usize,
    /// Installs that hold what their take held.
    pub compared: usize,
    /// Installs with no take of theirs in `takes` before them.
    pub untaken: usize,
    /// Installs that differ from their take, on a replica that had applied more.
    pub moved_on: usize,
    /// Installs that a crash or the run's end cut before what they hold could be told.
    pub cut: usize,
    /// Keys in the spans that installs gave up which another range's entry had put there.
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

/// Check 24. A take and an install each read back what the replica holds, and trace it as a
/// `RaftSnapshotState` (D-083). The two are of one snapshot, so they hold the same user keys.
///
/// **The pair.** A snapshot is known by its range, its last index and that entry's term. What
/// a range holds at an index follows from its log, so every take at one identity holds the
/// same, whichever node made it. An install is compared with the first of them in the trace,
/// and so is every later take. Which of two takes fed the install need not be known: where
/// they differ, that is a violation by itself.
///
/// **What is a take.** A start states the record of each replica's last take again, as a
/// `RaftSnapshot` like the take's own (D-118). So what a node traces between its crash and its
/// `RangesRestated` is no take.
///
/// **What a read says.** A state is read a while after the take or the switch it is about,
/// and the replica can have changed.
///
/// - A take's state speaks for the snapshot if the replica is applied at its index, and no
///   install of the range is under way on that node. The engine shows an install's keys from
///   its switch on, and the replica's applied index follows some time later. An install is
///   under way from its `SpanInstalled` to its own state.
/// - An install's replica is applied at the snapshot's index or later. Below it, the install
///   is a violation. An install whose replica has applied more may differ. Until D-220 the old
///   core's last entries could apply beside an install (D-126), and under
///   `JobsRunInsideTheSwitch` they still do.
/// - The engine shows an entry's write before the applied index has moved. Both happen at one
///   instant, and the entry's `RaftApply` with them. So an install that differs is a violation
///   once that instant is over and its replica has applied no later entry in it.
///
/// **The part that an install gave up.** The switch replaces the whole span that the range had,
/// and the snapshot's can be less. The node names each key that it reads in the rest
/// (`RaftSnapshotLeft`), and says by the number of its write whether the switch left it. A key
/// that the switch left is a violation, with a take in the trace or without one, whichever entry
/// has named it since.
///
/// A key written since is a violation if a job of the range wrote it there while the switch was
/// made. But another range's entry can have, and on the correct node too. A replica that its log
/// brings back after a lost store has no descriptor at first, so its entries are held to no span
/// (#248, window 2). It can be of the range that this one was split off, and then writes in this
/// one's span. The trace says which ranges' entries named the key: the `RaftApply`s on that node,
/// up to the end of the instant of the read. They do not say which of them wrote it. A read is
/// logged too, and a compare-and-set whose compare fails is applied and writes nothing. So the
/// key is a violation where an entry of the range itself named it later than the numbering,
/// whoever named it since. It is one as well where no other range's entry named it since the
/// numbering. Otherwise it is no part of the install, and is counted.
///
/// An entry of the range at the instant of the numbering counts as one from before it, whose
/// write the switch deleted.
///
/// Two things stay unseen here. A later write that no entry of the range names, with another
/// range's entry on the same key behind it, passes for that entry's. And the engine serves the
/// newest write of a key alone, so what the switch left of one is hidden once another range
/// writes it.
///
/// The installed span has no such exception. What an older range's entry writes over a key there
/// makes the replica wrong.
///
/// **What it does not compare** is counted ([`InstallCounts`]). An install has no take to be
/// compared with if the node that took the snapshot crashed before it read the take back.
///
/// The number of log keys is not part of the pair. A take's log stays behind, so that number
/// says something of the install alone, and `sim/install.rs` asks it.
///
/// The check is asked at a run's end ([`super::Checker::ended`]) and stops no run.
// D-216
#[derive(Clone, Debug, Default)]
pub(super) struct InstalledStates {
    /// What the first take at each identity held.
    takes: Map<Identity, UserKeys>,
    /// The take each replica has traced and not yet read back.
    taking: Map<Replica, Identity>,
    /// The nodes that crashed and have closed no start since.
    starting: Set<u64>,
    /// The replicas on which an install is under way.
    installing: Set<Replica>,
    /// The installs that differ from their take and the violation's words for each, until the
    /// instant of their read is over.
    differing: Map<Replica, (Installed, String)>,
    /// When each range's last entry that named a user key was applied, by the node and the key.
    named: Map<(u64, Bytes), Map<u64, Instant>>,
    /// What stands in the part that a replica's install gave up, until the instant of the read
    /// is over.
    left: Map<Replica, Left>,
    /// The installs that hold what their take held.
    compared: Vec<Installed>,
    counts: InstallCounts,
    violation: Option<String>,
}

/// The range whose whole Raft interval `span` is, in a switch of an engine. A split's step on a
/// node that is no voter names single keys of one.
pub(super) fn raft_interval_of((start, end): &(Bytes, Bytes)) -> Option<u64> {
    raft_group_of(start).filter(|range| KeyPrefix::group(*range).span().end == *end)
}

impl InstalledStates {
    /// Folds one record.
    pub(super) fn push(&mut self, record: &TraceRecord) {
        self.settle(record.at);
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::SpanInstalled { spans, .. } => {
                // An install of a range replaces its whole Raft interval. A split's step on a
                // node that is no voter names single keys of it, and is no install.
                for span in spans {
                    if let Some(range) = raft_interval_of(span)
                        && !self.installing.insert((node, range))
                    {
                        // The one before it read nothing back.
                        self.counts.cut += 1;
                    }
                }
            }
            // A removal's switch names the range's Raft interval too, and installs nothing.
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
                    // The one before it was not read back.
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

    /// The installs that differ and were read before `now` are violations: no later entry
    /// was applied at the instant of the read. They were all read at one instant, since the
    /// next one settles them. So is a key that an install left in the span that it gave up.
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

    /// What `node` read in the part of `range`'s span that its install gave up. A key there is
    /// another range's if it was written since the engine numbered the switch, an entry of another
    /// range named it no earlier than that, and none of `range` named it later.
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

    /// What `held.node` read back after its take at `identity`.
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

    /// What `held.node` read back after `install`.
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

    /// How often the check had something to compare. The run ends here, so what is under way
    /// is cut.
    pub(super) fn counts(&self) -> InstallCounts {
        InstallCounts {
            takes_unread: self.counts.takes_unread + self.taking.len(),
            cut: self.counts.cut + self.installing.len() + self.differing.len(),
            ..self.counts
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

/// The installs in `records`, a whole run, that check 24 compared with a take of theirs and
/// found to hold the same, in the order they were read back. A scenario that owes an install
/// asks for it here, since a verdict does not say what it had to judge.
// D-216
#[must_use]
pub fn installs_compared(records: &[TraceRecord]) -> Vec<Installed> {
    let mut states = InstalledStates::default();
    for record in records {
        states.push(record);
    }
    states.compared
}

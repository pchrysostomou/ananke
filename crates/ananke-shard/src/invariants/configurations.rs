//! The configurations of each range as the trace has them: what check 18's clauses and check 8's
//! clause on a node that is no voter both read (SHARD.md §8).

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use ananke_env::{RangeCause, TraceEvent};

/// One configuration a range may have had in force from an index, as [`Configurations`]
/// holds it (SHARD.md §8, check 11's history, which check 18 folds).
// D-106: check 18's configuration history keyed on the configuration in force.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Candidate {
    /// The configuration entry's term and payload hash, as the `RaftAppend` that put it
    /// in the log traced them; `None` for a configuration in force by construction, a
    /// range's creation at its floor, which no entry carries.
    pub(super) entry: Option<(u64, u64)>,
    /// Whether it is joint.
    pub(super) joint: bool,
    /// The voters, or the old voters while joint.
    pub(super) voters: Vec<u64>,
    /// The new voters while joint, and nobody otherwise.
    // D-NNN
    pub(super) incoming: Vec<u64>,
}

impl Candidate {
    /// Whether `node` is a voter of it. A joint configuration has the voters of both halves.
    // D-NNN
    pub(super) fn has_voter(&self, node: u64) -> bool {
        self.voters.contains(&node) || self.incoming.contains(&node)
    }
}

/// Each range's configurations, from the trace (SHARD.md §8, check 11's history).
///
/// **The configuration in force at an index** is the one the committed log puts there: the
/// latest configuration at or below it that the range committed. The core traces a
/// `RaftConfig` when it *appends* a configuration entry (`Raft::adopt`, RAFT.md §1), so
/// an entry that is later truncated and replaced at the same index was traced too, and
/// the first `RaftConfig` traced at an index is not the one in force (issue #138). So a
/// configuration is held with the entry that carried it — the term and hash of the
/// `RaftAppend` its own server traced just before it — and counts at an index only when
/// the range's first `RaftApply` there applied that entry. A `RaftConfig` traced with no
/// such append adds nothing. It can restate the configuration at startup, after
/// truncation, or after an install. An install replaces the replica's log and
/// ends any pairing with its previous append. On the correct node the install hold
/// prevents the old core from appending between snapshot read-back and recovery.
/// A snapshot take replaces no entry, so the pairing survives it. The configurations
/// no entry carries are a creation's: a
/// bootstrap's at index 0 and a right half's at its floor `s`, where its core starts from
/// P's configuration and traces none (`restore_compacted`), so a split of a right half
/// reads the configuration its creation names (issue #138).
// D-106: check 18's configuration history keyed on the configuration in force.
// D-NNN: one history for check 18 and check 8, which no violation of check 18 ends.
#[derive(Clone, Debug, Default)]
pub(super) struct Configurations {
    /// Each range's configurations by the index they are in force from, every one
    /// traced there, with the entry that carried it.
    configs: BTreeMap<u64, BTreeMap<u64, Vec<Candidate>>>,
    /// The entry each (range, server)'s last `RaftAppend` traced, until its next
    /// record of that replica's log or configuration: index, term and hash.
    appended: BTreeMap<(u64, u64), (u64, u64, u64)>,
    /// The entry each (range, index) holding a configuration was first applied as:
    /// its term and hash, the committed entry there (check 4).
    committed: BTreeMap<(u64, u64), (u64, u64)>,
}

impl Configurations {
    /// `range`'s configuration in force at `index`: the latest at or below it that the range
    /// committed — carried by the entry the range first applied at its index, or in force
    /// by a creation.
    // D-106: check 18's configuration history keyed on the configuration in force.
    pub(super) fn at(&self, range: u64, index: u64) -> Option<&Candidate> {
        (self.configs.get(&range)?.range(..=index).rev()).find_map(|(at, candidates)| {
            let committed = self.committed.get(&(range, *at));
            candidates.iter().find(|candidate| {
                candidate.entry.is_none() || candidate.entry.as_ref() == committed
            })
        })
    }

    /// Whether some replica has traced the apply of every configuration entry of `range` that
    /// lies at or below `index` and above the one in force there. One that nobody has traced yet
    /// may be the one in force, after a crash between a durable apply and its trace.
    // D-224
    pub(super) fn applied_to(&self, range: u64, index: u64) -> bool {
        let Some(history) = self.configs.get(&range) else {
            return true;
        };
        for (at, candidates) in history.range(..=index).rev() {
            if candidates.iter().any(|candidate| candidate.entry.is_none()) {
                return true;
            }
            match self.committed.get(&(range, *at)) {
                None => return false,
                Some(entry) if candidates.iter().any(|c| c.entry.as_ref() == Some(entry)) => {
                    return true;
                }
                Some(_) => {}
            }
        }
        true
    }

    /// Holds `candidate` as one of `range`'s configurations from `index`.
    fn hold(&mut self, range: u64, index: u64, candidate: Candidate) {
        let held = self
            .configs
            .entry(range)
            .or_default()
            .entry(index)
            .or_default();
        if !held.contains(&candidate) {
            held.push(candidate);
        }
    }

    /// Folds one record. The configuration whose entry it is the first to trace as applied, if
    /// it is one.
    pub(super) fn push(&mut self, event: &TraceEvent) -> Option<Candidate> {
        match event {
            // D-106: the configuration history keyed on the configuration in
            // force — each configuration held with the entry its own append traced.
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            } => {
                self.appended
                    .insert((*range, *server), (*index, *entry_term, *hash));
            }
            TraceEvent::RaftTruncate { server, range, .. }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                self.appended.remove(&(*range, *server));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint,
                ..
            } => {
                if let Some((appended, term, hash)) = self.appended.remove(&(*range, *server))
                    && appended == *index
                {
                    self.hold(
                        *range,
                        *index,
                        Candidate {
                            entry: Some((term, hash)),
                            joint: *joint,
                            voters: old.clone(),
                            incoming: new.clone(),
                        },
                    );
                }
            }
            // A bootstrap's configuration at index 0 and a right half's at its
            // floor are in force by the creation, and no entry carries them; an
            // install's is its snapshot's, whose entries their own appends traced,
            // and a creation names no joint configuration's other half.
            // D-106: a right half's history seeded from its creation.
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Bootstrap | RangeCause::Split,
                voters,
                floor_index,
                ..
            } => self.hold(
                *range,
                *floor_index,
                Candidate {
                    entry: None,
                    joint: false,
                    voters: voters.clone(),
                    incoming: Vec::new(),
                },
            ),
            // The entry a range first applied at an index holding a configuration
            // is the committed one there (check 4 holds every later apply to it).
            // D-106: the configuration history keyed on the one in force.
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                hash,
                ..
            } => {
                let candidates = self.configs.get(range)?.get(index)?;
                if let Entry::Vacant(slot) = self.committed.entry((*range, *index)) {
                    let entry = *slot.insert((*entry_term, *hash));
                    let applied = |candidate: &&Candidate| candidate.entry == Some(entry);
                    return candidates.iter().find(applied).cloned();
                }
            }
            _ => {}
        }
        None
    }
}

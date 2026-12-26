//! What a node does for a merge (SHARD.md §6): the proposal and the apply of the four entries that
//! change a range's state and nothing else.
//!
//! A merge takes a range L and the range R to its right into one. `MergeBegin` in L's log begins an
//! attempt, and `Subsume` in R's log freezes R. `MergeAbort` in L's log gives the attempt up and
//! leaves a record of that, and `Unfreeze` in R's log ends the freeze. What each entry does to a
//! descriptor is a rule of [`crate::merge`]. Here is what a node reads for the rule, and what it
//! writes and traces for the answer.
//!
//! The fifth entry, `Merge`, is not applied yet. No node proposes one.
// D-NNN

use std::io;

use ananke_env::{ApplyEffect, Environment, TraceEvent};
use ananke_raft::store::{KeyPrefix, PURPOSE_ABORTS, RaftStore};
use ananke_raft::types::{Configuration, Index, Term};
use ananke_raft::{Command, Outcome, Raft};
use ananke_storage::WriteBatch;
use bytes::{BufMut, Bytes, BytesMut};

use super::{ServerApplier, ServerHost, lock, state_descriptor};
use crate::descriptor::RangeDescriptor;
use crate::merge::{self, AbortRecord, Entry, Rules};
use crate::once::{self, Places};
use crate::range::RangeId;

#[cfg(test)]
mod tests;

/// The entry of a merge that `command` is, where it changes a range's state and nothing else.
/// `Merge` is none of them, and neither are the operator's request and the read `MergeStatus`,
/// which no log holds.
pub(super) fn state_entry(command: &Command) -> Option<Entry> {
    match Entry::of(command) {
        Ok(Some(Entry::Merge(_)) | None) | Err(_) => None,
        Ok(entry) => entry,
    }
}

/// The trace's word for a client's command that a replica refuses at its apply, where `own` is the
/// range's descriptor before the entry. A frozen range refuses every key, also one of its own.
pub(super) fn refused_as(own: &RangeDescriptor) -> ApplyEffect {
    if own.state.is_subsumed() {
        ApplyEffect::Frozen
    } else {
        ApplyEffect::OutOfSpan
    }
}

/// Where a range's table holds the record that the attempt `begun` of the range `left` was given
/// up. The id is in the key because `begun` is an index of L's log: a range that takes L in keeps
/// L's records beside those of its own attempts. The value is L's start key, by which a split
/// gives the record to one of its halves.
pub(super) fn abort_key(prefix: &KeyPrefix, left: u64, begun: Index) -> Bytes {
    let mut name = BytesMut::with_capacity(16);
    name.put_u64(left);
    name.put_u64(begun);
    prefix.key(PURPOSE_ABORTS, &name)
}

/// What an entry that takes effect leaves.
struct Effect {
    /// The range's descriptor after it.
    descriptor: RangeDescriptor,
    /// The record that an abort writes.
    record: Option<AbortRecord>,
    /// The event that says what the entry did. `MergeBegin` has none: the descriptor says it.
    deed: Option<TraceEvent>,
}

/// What `entry` at `index` does to the range whose descriptor before it is `held` and whose
/// configuration there is `at`, or nothing where it applies as nothing.
fn effect_of(
    held: &RangeDescriptor,
    at: &Configuration,
    entry: &Entry,
    index: Index,
) -> Option<Effect> {
    let range = held.range.get();
    match entry {
        Entry::Begin(begin) => Some(Effect {
            descriptor: merge::begin(held, at, begin, index, Rules::ALL)?,
            record: None,
            deed: None,
        }),
        Entry::Subsume(subsume) => {
            let descriptor = merge::subsume(held, at, subsume, index, Rules::ALL)?;
            let deed = TraceEvent::RangeSubsumed {
                range,
                into: subsume.into,
                begun: subsume.begun,
                index,
                generation: descriptor.generation,
                voters: at.voters.iter().map(|voter| voter.0).collect(),
            };
            Some(Effect {
                descriptor,
                record: None,
                deed: Some(deed),
            })
        }
        Entry::Abort(abort) => {
            let (descriptor, record) = merge::abort(held, abort)?;
            Some(Effect {
                descriptor,
                record: Some(record),
                deed: Some(TraceEvent::RangeMergeAborted {
                    range,
                    right: abort.right,
                    begun: abort.begun,
                    index,
                }),
            })
        }
        Entry::Unfreeze(unfreeze) => Some(Effect {
            descriptor: merge::unfreeze(held, unfreeze)?,
            record: None,
            deed: Some(TraceEvent::RangeUnfrozen {
                range,
                from: unfreeze.from,
                begun: unfreeze.begun,
                subsumed: unfreeze.index,
                index,
            }),
        }),
        Entry::Merge(_) => None,
    }
}

impl<E: Environment> ServerHost<E> {
    /// Whether a copy of a write that this replica of `range` proposed, at `places`, gets no answer
    /// (D-249).
    ///
    /// Where the range is live its log says so ([`once::may_stand`]): an entry that another has
    /// replaced is gone, or it stood after a split, which is never taken back. A freeze can end, so
    /// in a frozen range the log is not asked, and every record stands. A third server can hold the
    /// entry that this log has lost, and lead once the range is free.
    ///
    /// [`once::is_gone`] would name the few writes that a frozen range could refuse all the same. It
    /// is not asked here: to hear nothing is never wrong for a client, and it could write nothing in
    /// this range anyway. A node that gives the range up does ask it, and that answer holds in
    /// every state of the range.
    pub(super) fn record_stands(&self, range: RangeId, core: &Raft, places: &Places) -> bool {
        places.any(|place| once::may_stand(place, core.term_at(place.0), core.first_index()))
            || lock(&self.descriptors)
                .get(&range)
                .is_some_and(|own| own.state.is_subsumed())
    }
}

impl<E: Environment> ServerHost<E> {
    /// Whether this node, the leader of `range`, takes a split of it or a change of its voters
    /// (SHARD.md §6). `begin` is where the last `MergeBegin` stands that it proposed.
    ///
    /// From that proposal on the answer is no. The entry names the voters that L has at its index,
    /// and takes effect only at its apply. A change that is taken in between would come after it in
    /// the log, and move L's voters while it merges. Nothing else would stop it: the core knows of
    /// no merge, and the table still says that L is live.
    ///
    /// The place of the proposal is not forgotten at the apply, but read against what the core has
    /// applied. The table has the new state before the core hears of the apply, so one of the two
    /// says no at any time. A leader that has just been elected may have another leader's
    /// `MergeBegin` in its log. Its core takes no change before it has applied all of that.
    pub(super) fn may_change(
        &self,
        range: RangeId,
        begin: Option<(Index, Term)>,
        core: &Raft,
    ) -> bool {
        let pending =
            begin.is_some_and(|(index, term)| core.term() == term && core.applied() < index);
        match lock(&self.descriptors).get(&range) {
            Some(own) => merge::may_change(own, pending),
            None => !pending,
        }
    }
}

impl<E: Environment> ServerApplier<E> {
    /// Applies one of the four entries on this replica of `range`, at `index`. The rule decides by
    /// what every replica of the range shares: the descriptor before the entry and the
    /// configuration at its index. The descriptor after it, and the record of an abort, go in one
    /// synced batch with the applied index, and are traced after that. An entry that comes too
    /// late, or a second time, applies as nothing. So does one in the log of a system range, which
    /// neither merges nor splits.
    ///
    /// The caller holds the range against its install ([`hold`](Self::hold)), as for every entry.
    ///
    /// A replica that has no descriptor on disk starts from the one of configuration, as a split
    /// does (D-138).
    pub(super) async fn change_state(
        &self,
        range: RangeId,
        index: Index,
        entry: &Entry,
        store: &RaftStore<E>,
    ) -> io::Result<(ApplyEffect, Outcome)> {
        let key = store.prefix().descriptor_key();
        let held = match store.engine().get(&key).await? {
            Some(bytes) => Some(RangeDescriptor::decode(bytes)?),
            None => self.configured.get(&range).cloned(),
        };
        let at = lock(&self.applied)
            .get(&range)
            .map(|applied| applied.config.clone())
            .unwrap_or_default();
        let effect = held
            .filter(|_| !range.is_system())
            .and_then(|held| effect_of(&held, &at, entry, index));
        let Some(Effect {
            descriptor,
            record,
            deed,
        }) = effect
        else {
            store.apply(index, WriteBatch::new()).await?;
            return Ok((ApplyEffect::Refused, Outcome::Swapped(false)));
        };
        let mut writes = WriteBatch::new();
        writes.put(key, descriptor.encode());
        if let Some(record) = record {
            writes.put(
                abort_key(store.prefix(), record.left, record.begun),
                record.left_start,
            );
        }
        store.apply(index, writes).await?;
        if let Some(deed) = deed {
            self.env.trace(deed);
        }
        state_descriptor(&self.env, &descriptor, index);
        lock(&self.descriptors).insert(range, descriptor);
        Ok((ApplyEffect::Took, Outcome::Swapped(true)))
    }
}

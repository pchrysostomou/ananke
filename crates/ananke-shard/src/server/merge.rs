//! What a node does for a merge (SHARD.md §6): the proposal and the apply of the four entries that
//! change a range's state and nothing else, and the read that tells how an attempt stands.
//!
//! A merge takes a range L and the range R to its right into one. `MergeBegin` in L's log begins an
//! attempt, and `Subsume` in R's log freezes R. `MergeAbort` in L's log gives the attempt up and
//! leaves a record of that, and `Unfreeze` in R's log ends the freeze. What each entry does to a
//! descriptor is a rule of [`crate::merge`]. Here is what a node reads for the rule, and what it
//! writes and traces for the answer.
//!
//! The fifth entry, `Merge`, takes R in: [`ServerApplier::take_in`]. The coordinator on L's leader
//! proposes it ([`coordinate`]).
// D-267

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, Weak};

use ananke_env::{ApplyEffect, Environment, RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::client::Reply;
use ananke_raft::store::{KeyPrefix, PURPOSE_ABORTS, RaftStore};
use ananke_raft::types::{Configuration, Index, Term};
use ananke_raft::{Command, Outcome, Raft};
use ananke_storage::WriteBatch;
use bytes::{BufMut, Bytes, BytesMut};

use super::{Local, ServerApplier, ServerHost, lock, state_descriptor};
use crate::collection::{Mark, NEVER};
use crate::descriptor::RangeDescriptor;
use crate::install::SnapJob;
use crate::merge::{
    self, AbortRecord, Entry, LookAt, MergeEffect, Question, Rule, Rules, Standing,
};
use crate::once::{self, Places};
use crate::open_splits;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};

pub(super) mod coordinate;
pub(crate) mod joins;
#[cfg(test)]
mod start_tests;
#[cfg(test)]
mod tests;

/// The entry of a merge that `command` is. The operator's request and the read `MergeStatus` are
/// none, and no log holds them.
// D-260: `Merge` too.
pub(super) fn state_entry(command: &Command) -> Option<Entry> {
    Entry::of(command).ok().flatten()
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

/// Whether a node with `variants` serves no key of `own` for a freeze: neither a read nor a write, when it
/// receives one, before it answers it, and when its entry applies (SHARD.md §6). All three ask here, so
/// every replica does the same with an entry. The variant `ServeAfterSubsume` serves it all the same.
// D-271
pub(super) fn is_closed(own: &RangeDescriptor, variants: RangeVariants) -> bool {
    own.state.is_subsumed() && !variants.contains(RangeVariant::ServeAfterSubsume)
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
    rules: Rules,
) -> io::Result<Option<Effect>> {
    let range = held.range.get();
    let aborted = |right, begun, descriptor, record| Effect {
        descriptor,
        record: Some(record),
        deed: Some(TraceEvent::RangeMergeAborted {
            range,
            right,
            begun,
            index,
        }),
    };
    let effect = match entry {
        Entry::Begin(begin) => {
            merge::begin(held, at, begin, index, rules).map(|descriptor| Effect {
                descriptor,
                record: None,
                deed: None,
            })
        }
        Entry::Subsume(subsume) => {
            let after = merge::subsume(held, at, subsume, index, rules);
            after.map(|descriptor| {
                let deed = TraceEvent::RangeSubsumed {
                    range,
                    into: subsume.into,
                    begun: subsume.begun,
                    index,
                    generation: descriptor.generation,
                    voters: subsume.voters.iter().map(|voter| voter.0).collect(),
                };
                Effect {
                    descriptor,
                    record: None,
                    deed: Some(deed),
                }
            })
        }
        Entry::Abort(abort) => merge::abort(held, abort)
            .map(|(descriptor, record)| aborted(abort.right, abort.begun, descriptor, record)),
        Entry::Unfreeze(unfreeze) => merge::unfreeze(held, unfreeze).map(|descriptor| Effect {
            descriptor,
            record: None,
            deed: Some(TraceEvent::RangeUnfrozen {
                range,
                from: unfreeze.from,
                begun: unfreeze.begun,
                subsumed: unfreeze.index,
                index,
            }),
        }),
        Entry::Merge(entry) => match merge::merge(held, at, entry, rules) {
            MergeEffect::Nothing => None,
            // The attempt that ends is the one of L's own state, whatever R the entry names.
            MergeEffect::Aborts(descriptor, record) => match held.state {
                RangeState::Merging { right, begun, .. } => {
                    Some(aborted(right, begun, descriptor, record))
                }
                _ => None,
            },
            MergeEffect::Merges(descriptor) => Some(Effect {
                descriptor,
                record: None,
                deed: None,
            }),
        },
    };
    Ok(effect)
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

    /// Whether this node has a split of `range` open (SHARD.md §5). Such a range neither merges nor is
    /// frozen (SHARD.md §6).
    ///
    /// The list alone can say so for good. What closes a split leaves the list as it is where another
    /// task holds the range, and tries again with the right half's next entry. A quiet right half
    /// gets none. So what this node knows of the right half is asked too.
    // D-262
    pub(super) fn has_a_split_open(&self, range: RangeId) -> bool {
        let mut open = self.switching.open.of(range);
        open_splits::retain_open(&mut open, &self.stores, &self.marks);
        !open.is_empty()
    }

    /// Whether this node, the leader of `range`, keeps a merge's `entry` back for a split of the range:
    /// one that is open here, or one that this node has not applied.
    ///
    /// The second kind stands in the log, and the entry would come after it. Then the entry says so by
    /// what it names: an end of L that lies inside the span that L has here, or a generation of R that
    /// this node has yet to reach. The split is on nobody's list here, so the leader cannot say of it
    /// that it has closed. A coordinator's own entries name no such state, since R's leader answered
    /// for what they name. One that is sent by hand can.
    // D-262
    pub(super) fn waits_for_a_split(&self, range: RangeId, entry: &Command) -> bool {
        let unapplied = lock(&self.descriptors)
            .get(&range)
            .is_some_and(|own| match entry {
                Command::MergeBegin { boundary, .. } => *boundary < own.end,
                Command::Subsume {
                    right_generation, ..
                } => own.generation < *right_generation,
                _ => false,
            });
        unapplied || self.has_a_split_open(range)
    }
}

impl<E: Environment> ServerHost<E> {
    /// The looks that a leader takes when it is asked how its range stands in a merge's attempt
    /// (`MergeStatus`): whether the range is frozen for it, then whether its core has a change of
    /// the voters under way ([`Question`]). The read that is registered next is the third look. It
    /// is confirmed after both, so it sees what a change did that ended before them.
    pub(super) fn first_looks(
        &self,
        range: RangeId,
        command: &Command,
        core: &Raft,
    ) -> Option<Question> {
        let Command::MergeStatus { left, begun } = command else {
            return None;
        };
        let rules = rules_under(self.range_variants);
        let mut question = Question::new(*left, *begun, core.term());
        while let Some(look) = question.next(Some(core.term()), rules) {
            match look {
                LookAt::Freeze => question.saw_freeze(lock(&self.descriptors).get(&range)?),
                LookAt::Change => question.saw_change(core.changing()),
                LookAt::Descriptor => break,
            }
        }
        Some(question)
    }

    /// The third look and the answer, for the read `id` that the core has confirmed. The core drops
    /// every read when it leaves its office. So the read was confirmed in the term of the first
    /// looks, and all three are of one term.
    ///
    /// The descriptor and the abort's record are read at one version of the table. The `apply` task
    /// writes both to the table before it traces the entry. So the answer may tell of an entry that
    /// is not in the trace yet, and a node that fails right then would never trace it: R would be
    /// freed on an abort that nobody saw. The task notes its applied index after it has traced. As
    /// long as that is behind the version, this read gets no answer, as if the network had lost it,
    /// and whoever asked asks again.
    pub(super) async fn answer_status(
        &self,
        range: RangeId,
        id: u64,
        store: &RaftStore<E>,
    ) -> io::Result<()> {
        let Some(replica) = self.replica(range) else {
            return Ok(());
        };
        let question = lock(&replica).reads.get(&id).and_then(|read| read.question);
        let Some(question) = question else {
            lock(&replica).reads.remove(&id);
            return Ok(());
        };
        let Some(standing) = self.standing(range, question, store).await? else {
            lock(&replica).reads.remove(&id);
            return Ok(());
        };
        let standing = Outcome::Value(Some(standing.encode()));
        self.answer_read(range, id, Reply::Outcome(standing)).await;
        Ok(())
    }

    /// What this node can say of `question`, whose first looks are taken, or nothing yet.
    pub(super) async fn standing(
        &self,
        range: RangeId,
        question: Question,
        store: &RaftStore<E>,
    ) -> io::Result<Option<Standing>> {
        let (engine, prefix) = (store.engine(), store.prefix());
        let version = engine.snapshot();
        let own = engine.get_at(&prefix.descriptor_key(), &version).await?;
        let record = abort_key(prefix, question.into, question.begun);
        let given_up = engine.get_at(&record, &version).await?.is_some();
        let applied = store.applied_at(&version).await?;
        drop(version);
        let traced = lock(&self.applied)
            .get(&range)
            .is_some_and(|own| own.index >= applied);
        let own = own.map(RangeDescriptor::decode).transpose()?;
        // Looked at after the trace: a split is on the list before it is traced.
        let open = self.has_a_split_open(range);
        let rules = rules_under(self.range_variants);
        Ok(own
            .filter(|_| traced)
            .and_then(|own| question.answer((own, open), Some(question.term), rules))
            .map(|status| Standing { status, given_up }))
    }
}

/// Of each range's replica the last entry that the `apply` task has begun. That task writes it, and
/// the `raft` task asks it where an install has switched ([`is_past_where_it_stood`]).
// D-267
pub(super) type LastBeguns<E> = Arc<Mutex<BTreeMap<RangeId, LastBegun<E>>>>;

/// The last entry that the `apply` task has begun on a replica. The replica has come past it once
/// its store says so. Until then the entry is under way, or it failed and the trace has the reason.
// D-267
pub(super) struct LastBegun<E: Environment> {
    at: Index,
    /// Whether the replica stands still there: at a `Merge`, or at an entry that failed with a
    /// `Merge` behind it.
    stands: bool,
    /// The replica's store: one that comes back after it had left the node has another.
    of: Weak<RaftStore<E>>,
}

impl<E: Environment> LastBegun<E> {
    fn is_of(&self, store: &Arc<RaftStore<E>>) -> bool {
        Weak::ptr_eq(&self.of, &Arc::downgrade(store))
    }

    fn is_not_passed(&self, store: &Arc<RaftStore<E>>) -> bool {
        store.applied() < self.at && self.is_of(store)
    }
}

/// Whether this replica of `range` stood still at an entry that its store is past now. Only an
/// install brings it there.
// D-267, D-276
pub(super) fn is_past_where_it_stood<E: Environment>(
    last: &LastBeguns<E>,
    range: RangeId,
    store: &Arc<RaftStore<E>>,
) -> bool {
    let last = lock(last);
    last.get(&range)
        .is_some_and(|last| last.stands && last.is_of(store) && !last.is_not_passed(store))
}

impl<E: Environment> ServerApplier<E> {
    /// Whether `range` stands still at a `Merge` that this node could not apply, for want of its own
    /// R or after an error. The `apply` task takes none of its entries then: each would only say once
    /// more that the one before it is missing. A take, a compaction record and a collection go on:
    /// they apply nothing, and somebody waits for each.
    ///
    /// A snapshot that has the `Merge` ends that. What was dropped behind the entry until then is
    /// not lost: the count of the entries handed over moves to the snapshot with the core that the
    /// switch builds (`Cores::installed`), so every committed entry above it is named once more.
    ///
    /// It ends in the order of the jobs, and not when the store is past the entry: at a marker which
    /// the `raft` task pushes with the core that the switch builds ([`Self::goes_on`]). A job that
    /// the core before it had named can still wait then, behind a long one of another range. What
    /// came before that job was dropped, so it would find a gap, and say that an entry is missing.
    /// Behind the marker a gap is one.
    ///
    /// It is the replica that stands still, and not the range. One that comes back to this node
    /// after it had left it applies what its own log has, from its own snapshot on.
    // D-267: the entry applies.
    pub(super) fn stands_at_a_merge(&self, range: RangeId, store: &Arc<RaftStore<E>>) -> bool {
        let last = lock(&self.last_begun);
        let last = last.get(&range);
        last.is_some_and(|last| last.stands && last.is_of(store))
    }

    /// The marker of an install that brought `range` past the `Merge` at which it stood still
    /// ([`ApplyWork::PastTheMerge`]). What comes behind it is of the core that the install built.
    // D-267
    pub(super) fn goes_on(&self, range: RangeId) {
        lock(&self.last_begun).remove(&range);
    }

    /// Whether an entry has failed on this replica of `range`, which never came past it. The trace
    /// has the reason.
    // D-267
    pub(super) fn failed_before(&self, range: RangeId, store: &Arc<RaftStore<E>>) -> bool {
        let last = lock(&self.last_begun);
        let last = last.get(&range);
        last.is_some_and(|last| !last.stands && last.is_not_passed(store))
    }

    /// The entry at `at` begins on this replica of `range`.
    // D-267
    pub(super) fn begins(&self, range: RangeId, at: Index, store: &Arc<RaftStore<E>>) {
        self.note(range, at, store, false);
    }

    /// This replica of `range` stands still from here on, until an install has the entry at `at`: the
    /// `Merge`, or one before it that failed.
    // D-267, D-276
    pub(super) fn stands_still_at(&self, range: RangeId, at: Index, store: &Arc<RaftStore<E>>) {
        self.note(range, at, store, true);
    }

    /// This replica of `range` cannot apply the `Merge` at `at` as things are on this node, though
    /// nothing failed. It stands still, and its core hears of it: from here on the core answers as a
    /// placeholder does, until a snapshot from the entry or later has made a new one.
    ///
    /// One word is enough. The replica has applied everything below the entry, so no snapshot from
    /// below it is ahead of it, and none makes a core that has not heard of this.
    // D-276
    pub(super) fn stalls_at(&self, range: RangeId, at: Index, store: &Arc<RaftStore<E>>) {
        self.note(range, at, store, true);
        self.local.push(Local::Stalled {
            range,
            index: at,
            incarnation: store.incarnation(),
        });
    }

    fn note(&self, range: RangeId, at: Index, store: &Arc<RaftStore<E>>, stands: bool) {
        let of = Arc::downgrade(store);
        let last = LastBegun { at, stands, of };
        lock(&self.last_begun).insert(range, last);
    }

    /// Applies an entry of a merge on this replica of `range`, at `index`. The rule decides by
    /// what every replica of the range shares: the descriptor before the entry and the
    /// configuration at its index. The descriptor after it, and the record of an abort, go in one
    /// synced batch with the applied index, and are traced after that. An entry that comes too
    /// late, or a second time, applies as nothing. So does one in the log of a system range, which
    /// neither merges nor splits.
    ///
    /// `Merge` applies as nothing where its attempt has ended, and as an abort where a check fails
    /// that every replica of L makes alike. Where all pass, R is taken in ([`Self::take_in`]). The
    /// answer is `None` where this node's own R does not let it: nothing has applied then.
    ///
    /// The caller holds the range against its install ([`hold`](Self::hold)), as for every entry.
    ///
    /// A replica that has no descriptor on disk starts from the one of configuration, as a split
    /// does (D-138).
    // D-260: `Merge` too.
    pub(super) async fn change_state(
        &self,
        range: RangeId,
        index: Index,
        entry: &Entry,
        store: &RaftStore<E>,
        held_right: bool,
    ) -> io::Result<Option<(ApplyEffect, Outcome)>> {
        let key = store.prefix().descriptor_key();
        let held = match store.engine().get(&key).await? {
            Some(bytes) => Some(RangeDescriptor::decode(bytes)?),
            None => self.configured.get(&range).cloned(),
        };
        let at = lock(&self.applied)
            .get(&range)
            .map(|applied| applied.config.clone())
            .unwrap_or_default();
        let effect = match held.filter(|_| !range.is_system()) {
            Some(held) => effect_of(&held, &at, entry, index, rules_under(self.range_variants))?,
            None => None,
        };
        let Some(Effect {
            descriptor,
            record,
            deed,
        }) = effect
        else {
            store.apply(index, WriteBatch::new()).await?;
            return Ok(Some((ApplyEffect::Refused, Outcome::Swapped(false))));
        };
        if let (Entry::Merge(merge), None) = (entry, &record) {
            let took = self
                .take_in(range, index, merge, descriptor, store, held_right)
                .await?;
            return Ok(took.then_some((ApplyEffect::Took, Outcome::Swapped(true))));
        }
        let mut writes = WriteBatch::new();
        writes.put(key, descriptor.encode());
        if let Some(record) = &record {
            writes.put(
                abort_key(store.prefix(), record.left, record.begun),
                record.left_start.clone(),
            );
        }
        store.apply(index, writes).await?;
        if let Some(deed) = deed {
            self.env.trace(deed);
        }
        state_descriptor(&self.env, &descriptor, index);
        // The record comes before the descriptor, by which a tick sees that the attempt has ended. A
        // coordinator that saw the end and no record would take it for a merge, and leave R frozen.
        if let (Some(record), Some(replica)) = (record, lock(&self.replicas).get(&range)) {
            lock(replica).given_up.push(record);
        }
        lock(&self.descriptors).insert(range, descriptor);
        Ok(Some((ApplyEffect::Took, Outcome::Swapped(true))))
    }

    /// Takes the range of `entry` into `range` on this node, once the shared checks hold, and says
    /// whether it did (SHARD.md §6, step 3). `merged` is L's descriptor over both spans.
    ///
    /// The node's own R has to be here, frozen by this attempt, with all that it had applied by the
    /// freeze. `held_right` says that the `raft` task holds R's core for this. Without it nothing is
    /// taken in, whatever the tables say of R, since an install can have made R since the question.
    /// L then stays at the entry before, which is traced once, until a snapshot has the entry.
    ///
    /// R's hold is asked for with L's in hand, and nobody who has R's waits for L's: an install and
    /// a deletion of R hold R's core before they ask for its hold, so neither is under way while the
    /// core is held for this, and an entry of R would be another job of this same task. One that
    /// makes R holds nothing while it waits (`enter_to_make`), and a placeholder's vote, which waits
    /// for nobody, has the hold only of a range that the node has not got.
    ///
    /// The order is the rule: the mark at *never*, then one synced batch, then the records with
    /// nothing in between that can wait, then the tables, and last the `snapshot` task's half. A
    /// crash before the batch leaves R and L as they stood. The mark then says no more than is
    /// true, for the entry is committed and every replica of L takes R in: a start opens R again,
    /// since a mark is asked only where a replica is made, and L comes to the entry once more.
    // D-267
    async fn take_in(
        &self,
        range: RangeId,
        index: Index,
        entry: &merge::Merge,
        merged: RangeDescriptor,
        store: &RaftStore<E>,
        held_right: bool,
    ) -> io::Result<bool> {
        let right = entry.right.range;
        let rules = rules_under(self.range_variants);
        super::install::SwitchOrSplit::left_first(&merged.start, &entry.right.start);
        let here = lock(&self.stores)
            .get(&right)
            .cloned()
            .filter(|_| held_right);
        let inside = match &here {
            Some(_) => Some(self.switching.enter(&self.env, right).await),
            None => None,
        };
        let own = match &here {
            Some(here) => here
                .engine()
                .get(&here.prefix().descriptor_key())
                .await?
                .map(RangeDescriptor::decode)
                .transpose()?
                .map(|descriptor| merge::Held {
                    descriptor,
                    initialised: true,
                    applied: here.applied(),
                }),
            None => None,
        };
        let (Some(here), Some(own)) = (
            here,
            own.filter(|own| merge::right_is_here(Some(own), entry, rules)),
        ) else {
            self.env.trace(TraceEvent::RangeMergeStalled {
                range: range.get(),
                right: right.get(),
                index,
            });
            return Ok(false);
        };
        let mark = Mark {
            excluded_at: NEVER,
            term: here.term(),
            vote: here.vote(),
        };
        self.marks
            .raise(&self.env, &self.base_dir, right, mark, self.range_variants)
            .await?;
        // R's table goes key by key, and the records of its aborts go on under L's keys.
        let (engine, prefix) = (here.engine(), here.prefix());
        let aborts = prefix.key(PURPOSE_ABORTS, &[]);
        let now = engine.snapshot();
        let span = prefix.span();
        let mut writes = WriteBatch::new();
        writes.put(store.prefix().descriptor_key(), merged.encode());
        writes.put(
            store.prefix().merged_key(),
            Bytes::copy_from_slice(&index.to_be_bytes()),
        );
        for (key, value) in engine.scan(&span.start[..]..&span.end[..], &now).await? {
            if key.starts_with(&aborts) {
                writes.put(
                    store.prefix().key(PURPOSE_ABORTS, &key[aborts.len()..]),
                    value,
                );
            }
            writes.delete(key);
        }
        drop(now);
        // R has ended, so the split that made it is open no more. Were it named after this, a node
        // that is behind on L would apply it first and make R again, and the keys of that R would
        // stand in the way of L's snapshots. L is held for this entry, so nobody else writes its
        // record. The record is written whatever the list says: what closed a split was not synced.
        // D-267, D-262
        let mut open = self.switching.open.of(range);
        open.retain(|split| split.right != right);
        open_splits::record_into(store.prefix(), &open, &mut writes);
        store.apply(index, writes).await?;
        self.switching.open.set(range, open);
        self.env.trace(TraceEvent::RangeMerged {
            range: range.get(),
            right: right.get(),
            begun: entry.begun,
            index,
            right_index: entry.right_index,
            right_generation: entry.right.generation,
            right_applied: own.applied,
        });
        self.env.trace(TraceEvent::RangeRemoved {
            range: right.get(),
            generation: own.descriptor.generation,
            incarnation: here.incarnation(),
            cause: RangeRemovedCause::Merged,
            kept: None,
        });
        state_descriptor(&self.env, &merged, index);
        self.snaps.push(SnapJob::Host {
            range,
            spans: vec![
                store.prefix().span(),
                merged.start.clone()..merged.end.clone(),
            ],
        });
        // Whoever waits for R here is told of L when R's core goes.
        let waited_for = lock(&self.replicas).get(&right).cloned();
        if let Some(replica) = waited_for {
            lock(&replica).taken_by = Some((merged.clone(), entry.right_index));
        }
        // One lock over both, so that no request finds a key in neither range or in both.
        {
            let mut table = lock(&self.descriptors);
            table.insert(range, merged);
            table.remove(&right);
        }
        super::install::leave_the_tables(
            right,
            &self.stores,
            &self.descriptors,
            &self.applied,
            &self.placeholders,
            &self.switching.open,
        );
        drop(inside);
        Ok(true)
    }
}

/// The rules of a merge that a node with `variants` keeps: all but those that a variant of §10 leaves
/// out. The coordinator, the leader's looks and the apply all ask here. A node that broke a rule on one
/// side alone would be caught by the other side, and the variant would show nothing.
// D-267
fn rules_under(variants: RangeVariants) -> Rules {
    [
        // Every check of the two voter sets: at the request, at the coordinator's reading of R, and at the
        // apply of `MergeBegin`, `Subsume` and `Merge`.
        (RangeVariant::MergeDivergentReplicas, Rule::SameVoters),
        // The coordinator's wait for every replica of R, and the node's own look at its R.
        (
            RangeVariant::MergeBeforeRightApplied,
            Rule::EveryRightApplied,
        ),
        // The merged range's generation above both.
        (
            RangeVariant::MergeTakesLeftGeneration,
            Rule::HigherGeneration,
        ),
        // The coordinator's wait for the abort to take effect, before it frees R.
        (
            RangeVariant::UnfreezeBeforeAbortCommitted,
            Rule::UnfreezeOnRecord,
        ),
        // The next leader's care for an attempt that it finds.
        (RangeVariant::MergeNotResumed, Rule::Resume),
        // The wait of a change of voters until each new server has applied the last merge.
        (RangeVariant::JoinWithoutTheMerge, Rule::JoinsPastMerge),
    ]
    .into_iter()
    .filter(|(variant, _)| variants.contains(*variant))
    .fold(Rules::ALL, |rules, (_, rule)| rules.and_without(rule))
}

//! The meta range's state machine and its lookups (SHARD.md §1; Q3, Q4, Q36).
//!
//! The meta range holds a record per descriptor it has been told, for addressing:
//! under the meta span in the system tenant, keyed by the span's end key and carrying
//! its start, range, generation and voters (`ananke_shard::system::MetaRecord`). It is
//! an index of the range-local authority that lags and self-corrects (Q3): written
//! after the change it records by a request to another Raft group, so it may lag; it
//! never goes back.
//!
//! **The update.** `MetaUpdate { descriptors }` is applied as [`update`] says: for
//! each descriptor `d`, every maximal sub-interval of `d`'s span that a record of
//! lower generation names, or that nothing names, is from then on named by `d`
//! restricted to it; a record partly overwritten is cut at `d`'s boundaries in the
//! same batch; a sub-interval a record of `d`'s generation or a higher one names is
//! left alone. The state after any set of updates is a maximum by generation per key
//! and does not depend on their order, so an update may be sent any number of times
//! and a resend changes nothing (§1). [`merge`] is that rule over the records as a
//! map, pure, and what the unit tests exercise; `update` merges every descriptor of
//! the update in order over the records that they overlap, and its batch is the
//! difference. The `apply` task keeps the records from one entry to the next
//! ([`Kept`]), and reads them all where it has none (D-282).
//!
//! **The variant.** `RangeVariant::MetaOverwritesByArrival` stores each update as it
//! arrives: every overlapping record is cut and replaced whatever its generation, so
//! an older update that arrives after a newer one takes the newer's place — the
//! regression check 16 sees at the first key whose named generation falls (§8, §10).
//!
//! **The lookups.** [`lookup`] reads the first record whose end key is above the
//! encoded key, by the engine's bounded seek (D-055), and answers it as a descriptor
//! with that record's end, or nothing when no record covers the key;
//! [`meta_descriptor`] reads range 0's copy of the meta range's descriptor. Both are
//! served at the version a read is served at (§3), and neither enters the history
//! (Q36).
// D-098: the root and the meta range.

use std::collections::BTreeMap;
use std::io;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{Arc, Weak};

use ananke_env::{Environment, MetaDescriptor};
use ananke_raft::store::RaftStore;
use ananke_raft::types::Index;
use ananke_storage::{Engine, Snapshot, WriteBatch};
use bytes::{BufMut, Bytes, BytesMut};

use crate::descriptor::RangeDescriptor;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::system::{self, MetaRecord};

/// The length of a meta record key's prefix: what precedes the end key it carries.
fn prefix_len() -> usize {
    system::meta_record_key(b"").len()
}

/// Merges `descriptor` into `records` — the meta range's records keyed by end key —
/// by §1's rule, and returns the sub-intervals it won, in key order. With
/// `as_arrived` every overlapping record is replaced whatever its generation: the
/// variant.
pub fn merge(
    records: &mut BTreeMap<Bytes, MetaRecord>,
    descriptor: &RangeDescriptor,
    as_arrived: bool,
) -> Vec<(Bytes, Bytes)> {
    let (start, end) = (descriptor.start.clone(), descriptor.end.clone());
    if start >= end {
        return Vec::new();
    }
    // The records the span overlaps.
    let met: Vec<Bytes> = overlapping(records, descriptor)
        .map(|(key, _)| key.clone())
        .collect();
    // The parts of the span a record of the same or a higher generation keeps.
    let mut kept: Vec<(Bytes, Bytes)> = Vec::new();
    for key in met {
        let record = records.remove(&key).expect("listed");
        if !as_arrived && record.generation >= descriptor.generation {
            kept.push((
                record.start.clone().max(start.clone()),
                key.clone().min(end.clone()),
            ));
            records.insert(key, record);
            continue;
        }
        // A lower generation, or the variant: replaced for the overlapped part, cut
        // at the span's boundaries and kept outside them.
        if record.start < start {
            records.insert(
                start.clone(),
                MetaRecord {
                    start: record.start.clone(),
                    ..record.clone()
                },
            );
        }
        if key > end {
            records.insert(
                key.clone(),
                MetaRecord {
                    start: end.clone(),
                    ..record
                },
            );
        }
    }
    kept.sort();
    let mut won: Vec<(Bytes, Bytes)> = Vec::new();
    let mut cursor = start;
    for (from, to) in kept {
        if cursor < from {
            won.push((cursor.clone(), from.clone()));
        }
        if to > cursor {
            cursor = to;
        }
    }
    if cursor < end {
        won.push((cursor, end));
    }
    for (from, to) in &won {
        records.insert(
            to.clone(),
            MetaRecord {
                start: from.clone(),
                range: descriptor.range,
                generation: descriptor.generation,
                voters: descriptor.voters.clone(),
                since: descriptor.since,
            },
        );
    }
    won
}

/// The records under the meta span at `snapshot`, keyed by end key.
///
/// # Errors
///
/// The engine's, or a record that does not decode.
pub async fn records<E: Environment>(
    engine: &Engine<E>,
    snapshot: &Snapshot<E>,
) -> io::Result<BTreeMap<Bytes, MetaRecord>> {
    let span = system::meta_span();
    let prefix = prefix_len();
    let mut out = BTreeMap::new();
    for (key, value) in engine
        .scan(&span.start[..]..&span.end[..], snapshot)
        .await?
    {
        if key.len() < prefix {
            continue;
        }
        out.insert(key.slice(prefix..), MetaRecord::decode(value)?);
    }
    Ok(out)
}

/// What a `MetaUpdate` does to the meta range's records.
pub struct Update {
    /// The batch that writes the difference.
    pub batch: WriteBatch,
    /// Every descriptor with the sub-intervals that it won, for `MetaApplied`.
    pub applied: Vec<MetaDescriptor>,
    /// The same difference, for the records in memory.
    pub change: Change,
}

/// What an update puts in the place of the records that it overlaps.
pub struct Change {
    /// The end keys of those records.
    before: Vec<Bytes>,
    after: BTreeMap<Bytes, MetaRecord>,
}

impl Change {
    /// Changes `records` as the update's batch changes the store.
    pub fn settle(self, records: &mut BTreeMap<Bytes, MetaRecord>) {
        for end in &self.before {
            records.remove(end);
        }
        records.extend(self.after);
    }
}

/// What an update of `descriptors` does to `records`. It looks at the records that a descriptor
/// overlaps and at no other: a merge reads and changes only those, and what an earlier descriptor
/// of the update has made of them. So its work grows with what the update changes, and not with
/// how many ranges there are.
// D-282
#[must_use]
pub fn update(
    records: &BTreeMap<Bytes, MetaRecord>,
    descriptors: &[RangeDescriptor],
    as_arrived: bool,
) -> Update {
    let mut after = BTreeMap::new();
    for descriptor in descriptors {
        let met = overlapping(records, descriptor);
        after.extend(met.map(|(end, record)| (end.clone(), record.clone())));
    }
    let before: Vec<Bytes> = after.keys().cloned().collect();
    let mut applied = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        let won = merge(&mut after, descriptor, as_arrived);
        applied.push(MetaDescriptor {
            range: descriptor.range.get(),
            start: descriptor.start.clone(),
            end: descriptor.end.clone(),
            generation: descriptor.generation,
            voters: descriptor.voters.iter().map(|voter| voter.0).collect(),
            won,
        });
    }
    let mut batch = WriteBatch::new();
    for end in before.iter().filter(|end| !after.contains_key(*end)) {
        batch.delete(system::meta_record_key(end));
    }
    for (end, record) in &after {
        if records.get(end) != Some(record) {
            batch.put(system::meta_record_key(end), record.encode());
        }
    }
    Update {
        batch,
        applied,
        change: Change { before, after },
    }
}

/// The records that keep a part of the span of `descriptor`. They are keyed by end key and share
/// none, so these are the ones whose end lies past its start, up to the first whose start lies at
/// or past its end.
fn overlapping<'a>(
    records: &'a BTreeMap<Bytes, MetaRecord>,
    descriptor: &'a RangeDescriptor,
) -> impl Iterator<Item = (&'a Bytes, &'a MetaRecord)> {
    let some = descriptor.start < descriptor.end;
    records
        .range::<[u8], _>((Excluded(&descriptor.start[..]), Unbounded))
        .take_while(move |(_, record)| some && record.start < descriptor.end)
}

/// The meta range's records as the `apply` task keeps them from one entry of that range to the
/// next, so that an apply of a `MetaUpdate` reads nothing.
///
/// **They name the state that they are of**, the replica's store and its applied index, and only
/// the apply of the very next entry on that store takes them ([`of`](Self::of)). Whatever else
/// replaces the state moves one of the two, and the records are then read again:
///
/// - An install moves the applied index past everything that the replica had applied (D-083).
/// - A replica that is removed and comes again, one made over a placeholder and one of a node that
///   was re-seeded each have a store of their own. A store that was given up has no next entry.
/// - A write that failed: the apply takes them out, and gives them back only once its batch is
///   durable, changed as the batch changed the store.
/// - A start begins with none.
// D-282
pub struct Kept<E: Environment> {
    /// The store. Nothing is kept in service by this, and no other store gets its address.
    store: Weak<RaftStore<E>>,
    /// The entry whose apply left the records like this.
    at: Index,
    records: BTreeMap<Bytes, MetaRecord>,
}

impl<E: Environment> Kept<E> {
    /// The records of `store` once it has applied entry `at`.
    #[must_use]
    pub fn new(store: &Arc<RaftStore<E>>, at: Index, records: BTreeMap<Bytes, MetaRecord>) -> Self {
        Self {
            store: Arc::downgrade(store),
            at,
            records,
        }
    }

    /// The records, if they are those of `store` at its applied index `applied`.
    /// `MetaRecordsOutliveInstall` does not ask for the index.
    #[must_use]
    pub fn of(
        self,
        store: &Arc<RaftStore<E>>,
        applied: Index,
        variants: RangeVariants,
    ) -> Option<BTreeMap<Bytes, MetaRecord>> {
        let any = variants.contains(RangeVariant::MetaRecordsOutliveInstall);
        let same = self.store.ptr_eq(&Arc::downgrade(store)) && (any || self.at == applied);
        same.then_some(self.records)
    }

    /// The entry that the records are of, and they.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (Index, BTreeMap<Bytes, MetaRecord>) {
        (self.at, self.records.clone())
    }

    /// Entry `index` was applied and changed no record: the records are of that index now, if they
    /// were of the one before.
    pub fn passes(&mut self, index: Index) {
        if self.at + 1 == index {
            self.at = index;
        }
    }
}

/// The descriptor of the range whose span holds the encoded `key`, as the meta range's
/// records name it at `snapshot`: the first record whose end key is above `key`,
/// provided its start lies at or below it. `None` where no record covers the key.
///
/// # Errors
///
/// The engine's, or a record that does not decode.
pub async fn lookup<E: Environment>(
    engine: &Engine<E>,
    snapshot: &Snapshot<E>,
    key: &[u8],
) -> io::Result<Option<RangeDescriptor>> {
    // Strictly above: a record keyed by `key` itself ends at it and holds it not.
    let mut from = BytesMut::from(&system::meta_record_key(key)[..]);
    from.put_u8(0);
    let span_end = system::meta_span().end;
    let found = engine.seek(&from[..]..&span_end[..], 1, snapshot).await?;
    let Some((record_key, value)) = found.into_iter().next() else {
        return Ok(None);
    };
    let record = MetaRecord::decode(value)?;
    if record.start[..] > *key {
        return Ok(None);
    }
    Ok(Some(record.descriptor(record_key.slice(prefix_len()..))))
}

/// Range 0's copy of the meta range's descriptor at `snapshot` (SHARD.md §1, §2).
///
/// # Errors
///
/// The engine's, or a descriptor that does not decode.
pub async fn meta_descriptor<E: Environment>(
    engine: &Engine<E>,
    snapshot: &Snapshot<E>,
) -> io::Result<Option<RangeDescriptor>> {
    engine
        .get_at(&system::meta_descriptor_key(), snapshot)
        .await?
        .map(RangeDescriptor::decode)
        .transpose()
}

#[cfg(test)]
mod tests {
    use ananke_env::RangeState;
    use ananke_raft::types::ServerId;

    use super::*;
    use crate::range::RangeId;

    fn descriptor(range: u64, start: &str, end: &str, generation: u64) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(range),
            start: Bytes::copy_from_slice(start.as_bytes()),
            end: Bytes::copy_from_slice(end.as_bytes()),
            generation,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        }
    }

    fn spans(records: &BTreeMap<Bytes, MetaRecord>) -> Vec<(u64, String, String, u64)> {
        records
            .iter()
            .map(|(end, record)| {
                (
                    record.range.get(),
                    String::from_utf8_lossy(&record.start).into_owned(),
                    String::from_utf8_lossy(end).into_owned(),
                    record.generation,
                )
            })
            .collect()
    }

    fn won(intervals: &[(Bytes, Bytes)]) -> Vec<(String, String)> {
        intervals
            .iter()
            .map(|(s, e)| {
                (
                    String::from_utf8_lossy(s).into_owned(),
                    String::from_utf8_lossy(e).into_owned(),
                )
            })
            .collect()
    }

    fn s(a: &str, b: &str) -> (String, String) {
        (a.to_owned(), b.to_owned())
    }

    #[test]
    fn the_first_update_names_its_whole_span_and_a_resend_names_nothing() {
        let mut records = BTreeMap::new();
        let d = descriptor(2, "a", "k", 1);
        assert_eq!(won(&merge(&mut records, &d, false)), vec![s("a", "k")]);
        assert_eq!(spans(&records), vec![(2, "a".into(), "k".into(), 1)]);
        assert!(merge(&mut records, &d, false).is_empty());
        assert_eq!(spans(&records).len(), 1);
    }

    #[test]
    fn a_higher_generation_takes_the_part_it_overlaps_and_cuts_the_record_it_overwrites() {
        let mut records = BTreeMap::new();
        merge(&mut records, &descriptor(2, "a", "k", 1), false);
        merge(&mut records, &descriptor(3, "k", "z", 1), false);
        // The right half's right half, split off at generation 2.
        let w = merge(&mut records, &descriptor(4, "p", "z", 2), false);
        assert_eq!(won(&w), vec![s("p", "z")]);
        assert_eq!(
            spans(&records),
            vec![
                (2, "a".into(), "k".into(), 1),
                (3, "k".into(), "p".into(), 1),
                (4, "p".into(), "z".into(), 2),
            ]
        );
        // The left half's own new descriptor at generation 2, over its cut span.
        let w = merge(&mut records, &descriptor(3, "k", "p", 2), false);
        assert_eq!(won(&w), vec![s("k", "p")]);
        assert_eq!(spans(&records)[1], (3, "k".into(), "p".into(), 2));
    }

    #[test]
    fn a_stale_update_after_a_newer_one_names_nothing_and_the_variant_regresses() {
        let mut correct = BTreeMap::new();
        merge(&mut correct, &descriptor(3, "k", "z", 1), false);
        merge(&mut correct, &descriptor(4, "p", "z", 2), false);
        merge(&mut correct, &descriptor(3, "k", "p", 2), false);
        let mut regressed = correct.clone();
        // The stale update: the parent at generation 1 over the whole old span,
        // arriving after the split's two updates.
        let stale = descriptor(3, "k", "z", 1);
        assert!(merge(&mut correct, &stale, false).is_empty());
        assert_eq!(
            spans(&correct),
            vec![
                (3, "k".into(), "p".into(), 2),
                (4, "p".into(), "z".into(), 2)
            ]
        );
        // As it arrives: the stale record takes the whole span back.
        assert_eq!(won(&merge(&mut regressed, &stale, true)), vec![s("k", "z")]);
        assert_eq!(spans(&regressed), vec![(3, "k".into(), "z".into(), 1)]);
    }

    #[test]
    fn a_record_of_a_higher_generation_inside_the_span_is_left_alone_and_the_rest_is_won() {
        let mut records = BTreeMap::new();
        merge(&mut records, &descriptor(2, "a", "z", 1), false);
        merge(&mut records, &descriptor(5, "c", "d", 3), false);
        let w = merge(&mut records, &descriptor(2, "a", "z", 2), false);
        assert_eq!(won(&w), vec![s("a", "c"), s("d", "z")]);
        assert_eq!(
            spans(&records),
            vec![
                (2, "a".into(), "c".into(), 2),
                (5, "c".into(), "d".into(), 3),
                (2, "d".into(), "z".into(), 2),
            ]
        );
    }

    /// An update looks only at the records that it overlaps, and comes to what the merge of its
    /// descriptors over all the records comes to, whichever records there are, with and without
    /// the variant.
    // D-282
    #[test]
    fn an_update_over_the_records_it_overlaps_is_the_update_over_all_of_them() {
        let mut state = 1_u64;
        // A small generator of its own, so that the test names its runs.
        let mut below = |most: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) % most
        };
        let key = |at: u64| format!("{at:02}");
        for as_arrived in [false, true] {
            let mut records = BTreeMap::new();
            let mut left_out = 0;
            for _ in 0..2_000 {
                let told: Vec<RangeDescriptor> = (0..=below(3))
                    .map(|_| {
                        let start = below(40);
                        let end = start + below(12);
                        descriptor(below(9), &key(start), &key(end), below(50))
                    })
                    .collect();
                let mut whole = records.clone();
                let won: Vec<_> = told
                    .iter()
                    .map(|one| merge(&mut whole, one, as_arrived))
                    .collect();
                let update = update(&records, &told, as_arrived);
                left_out += records.len() - update.change.before.len();
                assert!(update.applied.iter().map(|one| &one.won).eq(&won));
                update.change.settle(&mut records);
                assert_eq!(records, whole);
            }
            assert!(left_out > 2_000, "the updates overlapped nearly all");
        }
    }

    #[test]
    fn an_empty_span_names_nothing() {
        let mut records = BTreeMap::new();
        assert!(merge(&mut records, &descriptor(2, "k", "k", 1), false).is_empty());
        assert!(records.is_empty());
    }
}

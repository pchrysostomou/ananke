//! Whether a range was made after this node lost its engine (SHARD.md §5).
//!
//! A node whose engine a re-seed built may have voted before the loss in a range that it holds nothing of now, so such a
//! range gets a mark or no vote. In one that was made after the loss it cannot have voted. Two rules of SHARD.md §1 tell
//! such a range: it holds its start key as long as it lives, and along the ownership of a key generations strictly rise.
//! So where a replica of this node had that key at a lower generation *after the loss*, the range was made later still.
//!
//! - **A replica speaks** for what it holds after the loss: one without a mark, since it was made after the loss itself,
//!   and one that has its word and has applied the index that the word names. Before that index a split from before the
//!   loss can still lie ahead of it. And it is not frozen for a merge, which can be older than the loss ([`shown`]).
//! - **What an install takes away is written down.** The new range comes here only once the replica has let go of its keys.
//!   So the install keeps the part that went and the generation that the replica had there, in the same batch ([`Gone`]).
//!   It stands under the replica's own keys and names the replica's store. What the sender of an install had there tells of
//!   the sender's loss: each install writes over it, and a start goes by no record that names another store, since a
//!   program of before D-326 leaves it there.
//! - **What is known of the range** ([`Known`]) is its descriptor, where an install brings it. A request for a vote has
//!   none. So the node looks into its replica of the meta range, and by the next question it knows.
// D-326

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::{Environment, Instant, RangeState};
use ananke_raft::store::{KeyPrefix, PURPOSE_GONE, RaftStore};
use ananke_storage::WriteBatch;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::server::lock;
use crate::system::MetaRecord;

/// How many parts one range keeps at most. The oldest goes first, and a range that is found there later gets a mark.
const MOST: usize = 32;

/// Keys that a replica here held after the loss, and its generation then: what it still has ([`shown`]), or a part that an
/// install took away.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Gone {
    start: Bytes,
    end: Bytes,
    generation: u64,
}

impl Gone {
    /// Whether `range` was made after the replica held these keys.
    pub(crate) fn proves(&self, range: &Known, variants: RangeVariants) -> bool {
        let earlier = self.generation < range.generation;
        let any = variants.contains(RangeVariant::ProofAtAnyGeneration);
        self.start <= range.key && range.key < self.end && (earlier || any)
    }

    /// Whether the span of `of` has all these keys.
    pub(crate) fn lies_in(&self, of: &RangeDescriptor) -> bool {
        of.start <= self.start && self.end <= of.end
    }

    /// Whether this shows all that `other` can still show.
    pub(crate) fn stands_for(&self, other: &Self) -> bool {
        let over = self.start <= other.start && other.end <= self.end;
        over && self.generation >= other.generation
    }
}

/// What the node knows of a range that it holds nothing of: a key that the range has had since it was made, and a
/// generation of it. An old one is as good as a new one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Known {
    key: Bytes,
    generation: u64,
}

impl Known {
    pub(crate) fn of_descriptor(descriptor: &RangeDescriptor) -> Self {
        Self {
            key: descriptor.start.clone(),
            generation: descriptor.generation,
        }
    }

    /// The same of a record of the meta range. Another range can have taken the front of it, and then it does not begin at
    /// the range's start. A range that never gained a key has had each of its keys since it was made, so its record serves
    /// all the same. One that did may have got this key late, and its record says nothing here.
    pub(crate) fn of_record(record: &MetaRecord) -> Option<Self> {
        (record.since == 0).then(|| Self {
            key: record.start.clone(),
            generation: record.generation,
        })
    }

    /// Whether the span of `of` has the key.
    pub(crate) fn lies_in(&self, of: &RangeDescriptor) -> bool {
        of.start <= self.key && self.key < of.end
    }
}

/// What the replica in `store` shows, of which `of` is the descriptor: the keys that it holds, if it holds them after the
/// loss of this node's engine. A vote, a note of what an install takes away and the end of an older note all ask here.
///
/// A frozen one shows nothing. The merge that it is frozen for can have been committed before the loss. Then its keys
/// went by an entry in the log of its left neighbour, and ranges were made there that it knows nothing of. Its own log
/// goes on behind the freeze, so its fence and its word can lie behind all that.
pub(crate) fn shown<E: Environment>(
    store: &RaftStore<E>,
    of: &RangeDescriptor,
    variants: RangeVariants,
) -> Option<Gone> {
    let believed = variants.contains(RangeVariant::FrozenReplicaProves);
    let frozen = matches!(of.state, RangeState::Subsumed { .. }) && !believed;
    (!frozen && speaks(store, variants)).then(|| Gone {
        start: of.start.clone(),
        end: of.end.clone(),
        generation: of.generation,
    })
}

/// Whether the replica in `store` has applied its log up to what was there after the loss of this node's engine.
fn speaks<E: Environment>(store: &RaftStore<E>, variants: RangeVariants) -> bool {
    let at_once = variants.contains(RangeVariant::WordProvesAtOnce);
    let told = store.told_at();
    let applied = told.is_some_and(|told_at| at_once || store.applied() >= told_at);
    let marked = variants.contains(RangeVariant::MarkedReplicaProves);
    !store.quarantined() || applied || (marked && told.is_none())
}

/// What the node keeps of it. Whoever writes a range's parts holds the range.
///
/// It stays small. What is asked of a range without a replica goes as an install makes one. The parts that a range gave
/// away stay after it is gone from here, since they are true for good, and there are [`MOST`] of them at most. So for
/// each range that the node ever had or was asked about there are some keys and numbers, until it starts anew.
#[derive(Debug, Default)]
pub(crate) struct MadeAfter(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    gone: BTreeMap<RangeId, Vec<Gone>>,
    known: BTreeMap<RangeId, Known>,
    /// The ranges that the next look at the meta range is for, and when the last one began.
    wanted: BTreeSet<RangeId>,
    began: Option<Instant>,
    looks: bool,
    /// The ranges whose placeholder has said what it promised.
    said: BTreeSet<RangeId>,
    /// The ranges whose replica an install made here without a mark, on an engine that a re-seed built.
    young: BTreeSet<RangeId>,
}

impl MadeAfter {
    /// An install makes the replica of `range`, without a mark if it is `young`. Nobody asks its placeholder any more.
    pub(crate) fn makes(&self, range: RangeId, young: bool) {
        let mut state = lock(&self.0);
        state.known.remove(&range);
        state.wanted.remove(&range);
        state.said.remove(&range);
        if young {
            state.young.insert(range);
        } else {
            state.young.remove(&range);
        }
    }

    /// Whether the replica of `range` that an install made has no mark. The core that takes it asks this.
    pub(crate) fn is_young(&self, range: RangeId) -> bool {
        lock(&self.0).young.contains(&range)
    }

    /// What `range` keeps once its span is that of `new`. Until then its replica showed `old`.
    pub(crate) fn after(
        &self,
        range: RangeId,
        old: Option<Gone>,
        new: &RangeDescriptor,
        needed: impl Fn(&Gone) -> bool,
    ) -> Vec<Gone> {
        let mut gone = lock(&self.0).gone.get(&range).cloned().unwrap_or_default();
        gone.retain(needed);
        if let Some(old) = old.filter(|old| new.end < old.end) {
            gone.push(Gone {
                start: new.end.clone(),
                ..old
            });
        }
        gone.drain(..gone.len().saturating_sub(MOST));
        gone
    }

    /// The record of `range` holds `gone` now.
    pub(crate) fn set(&self, range: RangeId, gone: Vec<Gone>) {
        let mut state = lock(&self.0);
        if gone.is_empty() {
            state.gone.remove(&range);
        } else {
            state.gone.insert(range, gone);
        }
    }

    /// Whether a part that went shows that the range was made after the loss.
    pub(crate) fn proves(&self, range: &Known, variants: RangeVariants) -> bool {
        let state = lock(&self.0);
        let mut gone = state.gone.values().flatten();
        gone.any(|gone| gone.proves(range, variants))
    }

    pub(crate) fn known(&self, range: RangeId) -> Option<Known> {
        lock(&self.0).known.get(&range).cloned()
    }

    /// Whether the placeholder of `range` has yet to say what it promised. It is asked once.
    pub(crate) fn says(&self, range: RangeId) -> bool {
        lock(&self.0).said.insert(range)
    }

    /// Whether the caller is to look for `range` in the meta range. One look goes on at a time, for every range that was
    /// asked about before it ends, and the next begins no sooner than `pause` after it began.
    pub(crate) fn wants(&self, range: RangeId, now: Instant, pause: Duration) -> bool {
        let mut state = lock(&self.0);
        state.wanted.insert(range);
        let soon = state.began.is_some_and(|began| now < began + pause);
        if state.looks || soon {
            return false;
        }
        state.looks = true;
        state.began = Some(now);
        true
    }

    /// The look has ended with `records`. A range that they do not name is looked for again once somebody asks.
    pub(crate) fn found<'a>(&self, records: impl IntoIterator<Item = &'a MetaRecord>) {
        let mut state = lock(&self.0);
        state.looks = false;
        let wanted = std::mem::take(&mut state.wanted);
        for record in records {
            let known = Known::of_record(record).filter(|_| wanted.contains(&record.range));
            if let Some(known) = known {
                state.known.insert(record.range, known);
            }
        }
    }
}

fn record_key(prefix: &KeyPrefix) -> Bytes {
    prefix.key(PURPOSE_GONE, b"gone")
}

/// Writes `gone` as the record of the range at `prefix`. An empty list takes the record away, also where only the sender
/// of an install had one. `store` is the number of the replica's store.
pub(crate) fn record_into(prefix: &KeyPrefix, store: u64, gone: &[Gone], batch: &mut WriteBatch) {
    if gone.is_empty() {
        batch.delete(record_key(prefix));
    } else {
        batch.put(record_key(prefix), encode(store, gone));
    }
}

fn encode(store: u64, gone: &[Gone]) -> Bytes {
    let mut bytes = BytesMut::new();
    bytes.put_u64(store);
    for part in gone {
        bytes.put_u64(part.generation);
        for key in [&part.start, &part.end] {
            bytes.put_u32(u32::try_from(key.len()).expect("a key is short"));
            bytes.put_slice(key);
        }
    }
    bytes.freeze()
}

/// What the record `bytes` holds, if it is one of `store`.
fn decode(mut bytes: Bytes, store: u64) -> io::Result<Vec<Gone>> {
    let short = || io::Error::new(io::ErrorKind::InvalidData, "a part that went is cut short");
    let own = bytes.try_get_u64().map_err(|_| short())? == store;
    let mut gone = Vec::new();
    while bytes.has_remaining() {
        let generation = bytes.try_get_u64().map_err(|_| short())?;
        let mut key = || {
            let len = bytes.try_get_u32().map_err(|_| short())? as usize;
            (len <= bytes.len())
                .then(|| bytes.split_to(len))
                .ok_or_else(short)
        };
        let (start, end) = (key()?, key()?);
        gone.push(Gone {
            start,
            end,
            generation,
        });
    }
    gone.retain(|_| own);
    Ok(gone)
}

/// What the record of the range in `store` holds.
///
/// # Errors
///
/// The engine's, and `InvalidData` where the record is no list.
pub(crate) async fn recorded<E: Environment>(store: &RaftStore<E>) -> io::Result<Vec<Gone>> {
    let record = store.engine().get(&record_key(store.prefix())).await?;
    let decode = |bytes| decode(bytes, store.incarnation());
    record.map_or_else(|| Ok(Vec::new()), decode)
}

#[cfg(test)]
mod orders;

#[cfg(test)]
mod tests {
    use ananke_env::RangeState;

    use super::*;

    fn descriptor(range: u64, span: [&str; 2], generation: u64, since: u64) -> RangeDescriptor {
        let [start, end] = span.map(|key| Bytes::copy_from_slice(key.as_bytes()));
        RangeDescriptor {
            range: RangeId(range),
            start,
            end,
            generation,
            voters: Vec::new(),
            state: RangeState::Live,
            since,
        }
    }

    fn known(key: &str, generation: u64) -> Known {
        Known::of_descriptor(&descriptor(9, [key, "z"], generation, 0))
    }

    /// What a replica with `descriptor` holds.
    fn held(descriptor: &RangeDescriptor) -> Gone {
        Gone {
            start: descriptor.start.clone(),
            end: descriptor.end.clone(),
            generation: descriptor.generation,
        }
    }

    /// A replica over `a` to `z` at generation 3 gives the part from `k` on away.
    fn gave_away() -> Vec<Gone> {
        let (old, new) = (
            descriptor(2, ["a", "z"], 3, 0),
            descriptor(2, ["a", "k"], 4, 0),
        );
        MadeAfter::default().after(RangeId(2), Some(held(&old)), &new, |_| true)
    }

    #[test]
    fn a_part_that_went_shows_what_came_to_its_keys_later() {
        let made_after = MadeAfter::default();
        made_after.set(RangeId(2), gave_away());
        let shows = |range: &Known, variants| made_after.proves(range, variants);
        let right = RangeVariants::default();
        assert!(shows(&known("k", 4), right), "the right half of the split");
        assert!(shows(&known("p", 7), right), "a later one further on");
        assert!(
            !shows(&known("c", 7), right),
            "the replica still has that key"
        );
        for generation in [2, 3] {
            let old = known("k", generation);
            assert!(
                !shows(&old, right),
                "one that was there before: {generation}"
            );
            let any = RangeVariants::of(&[RangeVariant::ProofAtAnyGeneration]);
            assert!(
                shows(&old, any),
                "the broken node believes it: {generation}"
            );
        }
        made_after.set(RangeId(2), Vec::new());
        assert!(!shows(&known("k", 4), right), "nothing went");
    }

    #[test]
    fn a_range_keeps_no_part_where_nothing_speaks_for_it_or_nothing_went() {
        let (old, new) = (
            descriptor(2, ["a", "z"], 3, 0),
            descriptor(2, ["a", "k"], 4, 0),
        );
        let made_after = MadeAfter::default();
        let after = |old, new| made_after.after(RangeId(2), old, new, |_| true);
        assert_eq!(after(None, &new), Vec::new(), "no word");
        assert_eq!(after(Some(held(&old)), &old), Vec::new(), "the same span");
        assert_eq!(after(Some(held(&new)), &old), Vec::new(), "a merge");
        // It keeps the last ones, and none that is covered.
        made_after.set(RangeId(2), vec![gave_away().remove(0); MOST]);
        assert_eq!(after(Some(held(&old)), &new).len(), MOST);
        let none = made_after.after(RangeId(2), None, &new, |_| false);
        assert_eq!(none, Vec::new());
    }

    /// Range 3 has taken its right neighbour in, and was taken in by range 2, which was split again. The meta range has
    /// heard of it all but of the last right half, so its record of range 3 begins at a key that range 3 gained late.
    #[test]
    fn a_record_that_was_cut_shows_nothing_of_a_range_that_gained_keys() {
        for (since, shows) in [(4, false), (0, true)] {
            let mut records = BTreeMap::new();
            crate::meta::merge(&mut records, &descriptor(3, ["k", "z"], 4, since), false);
            crate::meta::merge(&mut records, &descriptor(2, ["a", "q"], 6, 5), false);
            let record = records.values().find(|record| record.range == RangeId(3));
            let record = record.expect("the rest of range 3");
            assert_eq!(record.start, Bytes::from_static(b"q"));
            assert_eq!(Known::of_record(record).is_some(), shows, "{since}");
            let made_after = MadeAfter::default();
            assert!(made_after.wants(RangeId(3), Instant::ZERO, Duration::from_secs(1)));
            made_after.found(records.values());
            assert_eq!(made_after.known(RangeId(3)).is_some(), shows, "{since}");
        }
    }

    /// Range 3 was merged away into range 2, and a replica of it that heard nothing of that goes on asking for votes, and
    /// so tells the meta range of it. Where range 2 was told of, that changes nothing. Where nobody has told of the keys,
    /// the old record stands until range 2 is told of, and it says nothing of range 3 that was not so.
    #[test]
    fn what_a_replica_tells_of_a_range_that_was_merged_away_does_no_harm() {
        let (old, new) = (
            descriptor(3, ["k", "z"], 4, 0),
            descriptor(2, ["a", "z"], 6, 5),
        );
        let after = |told: &[&RangeDescriptor]| {
            let mut records = BTreeMap::new();
            for descriptor in told {
                crate::meta::merge(&mut records, descriptor, false);
            }
            records
        };
        let right = after(&[&new]);
        assert_eq!(after(&[&new, &old]), right, "the old one comes late");
        assert_eq!(after(&[&old, &new]), right, "it comes first");
        let hole = after(&[&old]);
        assert_eq!(hole.len(), 1);
        let known = hole.values().find_map(Known::of_record);
        assert_eq!(known, Some(Known::of_descriptor(&old)));
        // It had its keys at generation 4. What the replica of range 2 had there later shows nothing of its age, and what
        // one had there before shows that it was made later still, merged away or not.
        let known = known.expect("asked above");
        for (generation, shows) in [(6, false), (4, false), (3, true)] {
            let held = Gone {
                generation,
                ..held(&new)
            };
            let proves = held.proves(&known, RangeVariants::default());
            assert_eq!(proves, shows, "{generation}");
        }
    }

    #[test]
    fn one_look_goes_on_at_a_time_and_the_next_waits() {
        let (made_after, second) = (MadeAfter::default(), Duration::from_secs(1));
        let wants = |at: u32| made_after.wants(RangeId(3), Instant::ZERO + second * at, second);
        assert!(wants(0));
        assert!(!wants(5), "the first one goes on");
        made_after.found([]);
        assert!(wants(5));
        made_after.found([]);
        assert!(!wants(5), "too soon");
        assert!(wants(6));
    }

    #[test]
    fn a_record_comes_back_from_its_bytes_and_a_short_one_is_refused() {
        let gone = gave_away();
        let bytes = encode(7, &gone);
        let read = |bytes, store| decode(bytes, store).expect("a list");
        assert_eq!(read(bytes.clone(), 7), gone);
        assert_eq!(read(bytes.clone(), 8), Vec::new(), "the sender's record");
        for short in (0..bytes.len()).filter(|short| *short != 8) {
            assert!(decode(bytes.slice(..short), 7).is_err(), "{short}");
        }
    }
}

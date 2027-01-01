//! Whether a range was made after this node lost its engine (SHARD.md §5).
//!
//! A node whose engine a re-seed built may have voted before the loss in a range that it holds nothing of now, so such a
//! range gets a mark or no vote. In one that was made after the loss it cannot have voted. Two rules of SHARD.md §1 tell
//! such a range: it holds its start key as long as it lives, and along the ownership of a key generations strictly rise.
//! So where a replica of this node had that key at a lower generation *after the loss*, the range was made later still.
//!
//! - **A replica speaks** for what it holds after the loss: one without a mark, since it was made after the loss itself,
//!   and one that has its word and has applied the index that the word names. Before that index a split from before the
//!   loss can still lie ahead of it ([`speaks`]).
//! - **What an install takes away is written down.** The new range comes here only once the replica has let go of its keys.
//!   So the install keeps the part that went and the generation that the replica had there, in the same batch ([`Gone`]).
//!   It stands under the replica's own keys, and each install into a range writes over what the sender had there: that
//!   tells of the sender's loss.
//! - **What is known of the range** ([`Known`]) is its descriptor, where an install brings it. A request for a vote has
//!   none. So the node looks into its replica of the meta range, and by the next question it knows.
// D-326

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::{Environment, Instant};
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

/// A part of its span that a replica here had until an install took it away, and its generation then.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Gone {
    pub(crate) start: Bytes,
    pub(crate) end: Bytes,
    pub(crate) generation: u64,
}

impl Gone {
    /// Whether `range` was made after the replica held this part.
    pub(crate) fn proves(&self, range: &Known, variants: RangeVariants) -> bool {
        let earlier = self.generation < range.generation;
        let any = variants.contains(RangeVariant::ProofAtAnyGeneration);
        self.start <= range.key && range.key < self.end && (earlier || any)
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
}

/// Whether what the replica in `store` holds now it holds after the loss of this node's engine.
pub(crate) fn speaks<E: Environment>(store: &RaftStore<E>, variants: RangeVariants) -> bool {
    let at_once = variants.contains(RangeVariant::WordProvesAtOnce);
    let told = store.told_at();
    let applied = told.is_some_and(|told_at| at_once || store.applied() >= told_at);
    let marked = variants.contains(RangeVariant::MarkedReplicaProves);
    !store.quarantined() || applied || (marked && told.is_none())
}

/// What the node keeps of it. Whoever writes a range's parts holds the range.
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
}

impl MadeAfter {
    /// What `range` keeps once its span is that of `new` and no more that of `old`, of which the replica speaks if there
    /// is one.
    pub(crate) fn after(
        &self,
        range: RangeId,
        old: Option<&RangeDescriptor>,
        new: &RangeDescriptor,
        needed: impl Fn(&Gone) -> bool,
    ) -> Vec<Gone> {
        let mut gone = lock(&self.0).gone.get(&range).cloned().unwrap_or_default();
        gone.retain(needed);
        if let Some(old) = old.filter(|old| new.end < old.end) {
            gone.push(Gone {
                start: new.end.clone(),
                end: old.end.clone(),
                generation: old.generation,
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
/// of an install had one.
pub(crate) fn record_into(prefix: &KeyPrefix, gone: &[Gone], batch: &mut WriteBatch) {
    if gone.is_empty() {
        return batch.delete(record_key(prefix));
    }
    let mut bytes = BytesMut::new();
    for part in gone {
        bytes.put_u64(part.generation);
        for key in [&part.start, &part.end] {
            bytes.put_u32(u32::try_from(key.len()).expect("a key is short"));
            bytes.put_slice(key);
        }
    }
    batch.put(record_key(prefix), bytes.freeze());
}

fn decode(mut bytes: Bytes) -> io::Result<Vec<Gone>> {
    let short = || io::Error::new(io::ErrorKind::InvalidData, "a part that went is cut short");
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
    Ok(gone)
}

/// What the record of the range in `store` holds.
///
/// # Errors
///
/// The engine's, and `InvalidData` where the record is no list.
pub(crate) async fn recorded<E: Environment>(store: &RaftStore<E>) -> io::Result<Vec<Gone>> {
    let record = store.engine().get(&record_key(store.prefix())).await?;
    record.map_or_else(|| Ok(Vec::new()), decode)
}

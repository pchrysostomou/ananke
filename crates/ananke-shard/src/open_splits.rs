//! The splits of a range that are *open* on this node (SHARD.md §5).
//!
//! A split of a range P is an entry of P's log, and each replica of P makes its replica of the
//! right half R where it applies that entry. Until R has committed an entry of its own, nothing
//! says that a majority of R's voters have done so. The split is open on a node until the node
//! knows of such a commit: its own replica of R holds one, or it has left R.
//!
//! While it is open, whoever would throw the split's entry away unapplied is told that the entry
//! is committed, and applies it first. That is a node that is given a snapshot of P from after the
//! split, and a node that is told to delete its replica of P. Both are told by a node that applied
//! the split or was given P from after it. So each such node keeps a record of P's open splits,
//! and a start reads it again.
//!
//! **One record holds the whole list**, under one key among P's own (`KeyPrefix`). An install of P
//! writes over the key whatever the list is, so nothing of the sender's record stays there. The
//! record says what this node knows, as the hard state does: two replicas of P can differ in it.
// D-262

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};

use ananke_env::Environment;
use ananke_raft::store::{KeyPrefix, PURPOSE_OPEN_SPLITS, RaftStore};
use ananke_raft::{Index, Term};
use ananke_storage::WriteBatch;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::collection::Marks;
use crate::install::SwitchOrSplit;
use crate::range::RangeId;
use crate::server::lock;

/// One open split of a range: the right half, and the entry of the range's log that made it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OpenSplit {
    /// The right half.
    pub(crate) right: RangeId,
    /// The entry's index, which is where the right half's own log begins.
    pub(crate) index: Index,
    /// The entry's term.
    pub(crate) term: Term,
}

/// The bytes of one split in a list.
const SPLIT_LEN: usize = 24;

/// The list as a record holds it, and as a stream and an answer name it. No split is no byte.
pub(crate) fn encode(splits: &[OpenSplit]) -> Bytes {
    let mut out = BytesMut::with_capacity(splits.len() * SPLIT_LEN);
    for split in splits {
        out.put_u64(split.right.get());
        out.put_u64(split.index);
        out.put_u64(split.term);
    }
    out.freeze()
}

/// Reads a list that [`encode`] wrote.
///
/// # Errors
///
/// `InvalidData` where the bytes are no list: torn, or not in the order of the entries.
pub(crate) fn decode(mut bytes: Bytes) -> io::Result<Vec<OpenSplit>> {
    let bad = |what| io::Error::new(io::ErrorKind::InvalidData, what);
    if !bytes.len().is_multiple_of(SPLIT_LEN) {
        return Err(bad("a list of open splits is torn"));
    }
    let mut splits: Vec<OpenSplit> = Vec::with_capacity(bytes.len() / SPLIT_LEN);
    while bytes.has_remaining() {
        let split = OpenSplit {
            right: RangeId(bytes.get_u64()),
            index: bytes.get_u64(),
            term: bytes.get_u64(),
        };
        if splits.last().is_some_and(|last| last.index >= split.index) {
            return Err(bad("a list of open splits is out of order"));
        }
        splits.push(split);
    }
    Ok(splits)
}

/// What stands before an answer that names open splits, where a descriptor has its range: no range
/// has this id.
const NAMING: u64 = u64::MAX;

/// What a leader tells a node that may delete its replica of a range, from the three reads that it
/// makes at one version of the engine, in this order: the range's descriptor, the record of its open
/// splits, and how far it has applied. `index` is the index at which the read was confirmed. It
/// tells nothing where the three are not of one state. The node asks again then.
///
/// A switch of the engine empties what it writes at every older version. A split that the leader
/// applies while it is no voter of the range is a switch, and it writes all three. Where it falls
/// between the first two reads, the second finds no record, which reads as "no split is open". The
/// third comes last, so it is empty too then, and an empty one is below every read's index.
// D-262
pub(crate) fn told(
    (descriptor, record, applied): (Option<Bytes>, Option<Bytes>, Index),
    index: Index,
) -> (Option<Bytes>, Option<Bytes>) {
    if applied < index {
        return (None, None);
    }
    (descriptor, record)
}

/// The answer to a node that may delete its replica of a range: the range's `descriptor`, and with
/// it the `record` of its open splits. A range that has none gets the descriptor alone.
pub(crate) fn answer(descriptor: Bytes, record: Option<Bytes>) -> Bytes {
    let Some(record) = record.filter(|record| !record.is_empty()) else {
        return descriptor;
    };
    let mut out = BytesMut::with_capacity(16 + descriptor.len() + record.len());
    out.put_u64(NAMING);
    out.put_u64(record.len() as u64);
    out.put_slice(&record);
    out.put_slice(&descriptor);
    out.freeze()
}

/// Reads what [`answer`] wrote: the descriptor's bytes, and the index and the term of each split.
///
/// # Errors
///
/// `InvalidData` where the names are torn or no list.
pub(crate) fn answered(mut bytes: Bytes) -> io::Result<(Bytes, Vec<(Index, Term)>)> {
    if bytes.len() < 16 || bytes[..8] != NAMING.to_be_bytes() {
        return Ok((bytes, Vec::new()));
    }
    bytes.advance(8);
    let len = usize::try_from(bytes.get_u64()).ok();
    let Some(len) = len.filter(|len| *len <= bytes.len()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "an answer's open splits are torn",
        ));
    };
    let splits = decode(bytes.split_to(len))?;
    let entries = splits.iter().map(|split| (split.index, split.term));
    Ok((bytes, entries.collect()))
}

/// The key of a range's record, among the keys of the range's own state.
pub(crate) fn record_key(prefix: &KeyPrefix) -> Bytes {
    prefix.key(PURPOSE_OPEN_SPLITS, b"open")
}

/// Writes `splits` as the record of the range at `prefix`. An empty list takes the record away, and
/// says so in the batch even where none is there: what an install brings can hold the sender's.
pub(crate) fn record_into(prefix: &KeyPrefix, splits: &[OpenSplit], batch: &mut WriteBatch) {
    if splits.is_empty() {
        batch.delete(record_key(prefix));
    } else {
        batch.put(record_key(prefix), encode(splits));
    }
}

/// The open splits of every range that this node holds a replica of, as the durable records say.
/// The `apply` task opens and closes them, the `snapshot` task replaces a range's at an install and
/// names them in a stream, and a leader's answer names them to a node that is to delete its replica.
#[derive(Clone, Debug, Default)]
pub(crate) struct OpenSplits(Arc<Mutex<BTreeMap<RangeId, Vec<OpenSplit>>>>);

impl OpenSplits {
    /// The open splits of `parent`, in the order of its log.
    pub(crate) fn of(&self, parent: RangeId) -> Vec<OpenSplit> {
        lock(&self.0).get(&parent).cloned().unwrap_or_default()
    }

    /// The open splits of `parent` that its state as of the entry `last` has behind it: what a
    /// stream of that state names.
    pub(crate) fn up_to(&self, parent: RangeId, last: Index) -> Vec<OpenSplit> {
        let mut splits = self.of(parent);
        splits.retain(|split| split.index <= last);
        splits
    }

    /// The list of `parent` with `split` in it: what the split's own batch writes.
    pub(crate) fn with(&self, parent: RangeId, split: OpenSplit) -> Vec<OpenSplit> {
        let mut splits = self.of(parent);
        splits.retain(|open| open.index < split.index);
        splits.push(split);
        splits
    }

    /// The list of `parent` is `splits` now: its record is written.
    pub(crate) fn set(&self, parent: RangeId, splits: Vec<OpenSplit>) {
        let mut ranges = lock(&self.0);
        if splits.is_empty() {
            ranges.remove(&parent);
        } else {
            ranges.insert(parent, splits);
        }
    }

    /// The range that `right` came out of and what stays open of it, where this node has that
    /// split open and `committed`, an index that `right` has committed, is past the split's own.
    /// A state of `right` at the split's index is the one that the split made, and says nothing.
    pub(crate) fn closes(
        &self,
        right: RangeId,
        committed: Index,
    ) -> Option<(RangeId, Vec<OpenSplit>)> {
        let ranges = lock(&self.0);
        ranges.iter().find_map(|(parent, splits)| {
            splits
                .iter()
                .any(|split| split.right == right && split.index < committed)
                .then(|| {
                    let stay = splits.iter().filter(|split| split.right != right);
                    (*parent, stay.copied().collect())
                })
        })
    }
}

/// Leaves in `splits` those that this node does not know to be closed: it has not left the right
/// half, and it holds no replica of it past the split's own entry.
///
/// What is read here need not be durable: the right half's applied index can go back in a crash.
/// What it says stays true all the same, for the entry past the split's is in the logs of a
/// majority of the right half's voters. An install writes the list that is left with its switch,
/// so a start after it reads that list, and does not ask again of a split that is not in it. A
/// record from before the split closed is asked about again at every start.
pub(crate) fn retain_open<E: Environment>(
    splits: &mut Vec<OpenSplit>,
    stores: &Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>,
    marks: &Marks,
) {
    splits.retain(|split| {
        let past = |right: &Arc<RaftStore<E>>| right.applied() > split.index;
        marks.of(split.right).is_none() && !lock(stores).get(&split.right).is_some_and(past)
    });
}

/// The `record` of a range's open splits, but for those that this node knows to be closed. What
/// closes a split can leave the record as it is ([`close`]), until the right half has another
/// entry. A leader that tells others what is open says no more than it knows.
///
/// # Errors
///
/// `InvalidData` where the record is no list.
// D-NNN
pub(crate) fn still_open<E: Environment>(
    record: Bytes,
    stores: &Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>,
    marks: &Marks,
) -> io::Result<Bytes> {
    let mut splits = decode(record)?;
    retain_open(&mut splits, stores, marks);
    Ok(encode(&splits))
}

/// The open splits that `store`'s range has on record.
///
/// # Errors
///
/// The engine's, from the read, and `InvalidData` where the record is no list.
pub(crate) async fn recorded<E: Environment>(store: &RaftStore<E>) -> io::Result<Vec<OpenSplit>> {
    let record = store.engine().get(&record_key(store.prefix())).await?;
    record.map_or_else(|| Ok(Vec::new()), decode)
}

/// What a node that starts has open, from what each of its ranges has on record. What closed a
/// split was written without a sync, so a record can say more than the node knows: its replica of
/// the right half has the entry, or it has left the right half.
pub(crate) fn start<E: Environment>(
    open: &OpenSplits,
    recorded: Vec<(RangeId, Vec<OpenSplit>)>,
    stores: &Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>,
    marks: &Marks,
) {
    for (range, mut splits) in recorded {
        retain_open(&mut splits, stores, marks);
        open.set(range, splits);
    }
}

/// Closes the split that made `right` where this node has it open: the node knows now that `right`
/// has committed the entry `committed`, which is past the split's own.
///
/// The write is not synced. A record that a crash brings back says that the split is open, and the
/// start closes it again by what the node holds of `right`. The parent is held for the write, for an
/// install of it writes the record too, and a deletion of it takes the record away. The caller can
/// hold `right`, so nobody is waited for here: where another holds the parent the split stays open,
/// until the next entry of `right` comes this way or the node starts again.
///
/// # Errors
///
/// The engine's, from the write.
pub(crate) async fn close<E: Environment>(
    switching: &Arc<SwitchOrSplit>,
    stores: &Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>,
    right: RangeId,
    committed: Index,
) -> io::Result<()> {
    let Some((parent, _)) = switching.open.closes(right, committed) else {
        return Ok(());
    };
    let Some(_hold) = switching.try_enter(parent) else {
        return Ok(());
    };
    // Asked again under the hold: an install of the parent can have replaced the list, and a
    // deletion can have ended it, before the hold was free.
    let Some((_, stay)) = switching.open.closes(right, committed) else {
        return Ok(());
    };
    let Some(store) = lock(stores).get(&parent).cloned() else {
        return Ok(());
    };
    let mut batch = WriteBatch::new();
    record_into(store.prefix(), &stay, &mut batch);
    store.engine().write(batch, false).await?;
    switching.open.set(parent, stay);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const P: RangeId = RangeId(2);
    const OTHER: RangeId = RangeId(3);

    fn split(right: u64, index: Index, term: Term) -> OpenSplit {
        OpenSplit {
            right: RangeId(right),
            index,
            term,
        }
    }

    /// A list comes back from its bytes as it was, and no split is no byte. A torn list and one
    /// whose entries are not in the order of the log are refused.
    #[test]
    fn a_list_comes_back_from_its_bytes_and_a_bad_one_is_refused() {
        for list in [
            vec![],
            vec![split(7, 40, 3)],
            vec![split(9, 40, 3), split(8, 55, 6)],
        ] {
            let bytes = encode(&list);
            assert_eq!(bytes.len(), list.len() * SPLIT_LEN);
            assert_eq!(decode(bytes).unwrap(), list);
        }
        let whole = encode(&[split(7, 40, 3)]);
        assert!(decode(whole.slice(..SPLIT_LEN - 1)).is_err());
        assert!(decode(encode(&[split(7, 40, 3), split(8, 40, 3)])).is_err());
        assert!(decode(encode(&[split(7, 41, 3), split(8, 40, 3)])).is_err());
    }

    /// The record is one of the range's own keys, so an install of the range replaces it and a
    /// deletion takes it, and it is no key of the neighbour's.
    #[test]
    fn the_record_is_a_key_of_its_own_range() {
        let prefix = KeyPrefix::group(P.get());
        let key = record_key(&prefix);
        assert!(prefix.span().contains(&key));
        assert!(!KeyPrefix::group(OTHER.get()).span().contains(&key));
        assert_ne!(key, prefix.descriptor_key());
    }

    /// A stream of P's state as of an entry names what is behind that entry, and nothing that P
    /// split after it.
    #[test]
    fn a_stream_names_the_splits_behind_its_state() {
        let open = OpenSplits::default();
        open.set(P, open.with(P, split(7, 40, 3)));
        open.set(P, open.with(P, split(8, 55, 6)));
        assert_eq!(open.up_to(P, 39), []);
        assert_eq!(open.up_to(P, 40), [split(7, 40, 3)]);
        assert_eq!(open.up_to(P, 55), [split(7, 40, 3), split(8, 55, 6)]);
        assert_eq!(open.up_to(OTHER, 55), []);
    }

    /// Only a commit of R's own closes the split that made it: one past the split's index. The
    /// other splits stay open, and with the last one the range has no list.
    #[test]
    fn a_split_closes_with_the_first_own_commit_of_its_right_half() {
        let open = OpenSplits::default();
        open.set(P, vec![split(7, 40, 3), split(8, 55, 6)]);
        assert_eq!(open.closes(RangeId(7), 40), None);
        assert_eq!(open.closes(RangeId(9), 90), None);
        assert_eq!(open.closes(P, 90), None);
        assert_eq!(
            open.closes(RangeId(7), 41),
            Some((P, vec![split(8, 55, 6)]))
        );
        open.set(P, vec![split(8, 55, 6)]);
        assert_eq!(open.closes(RangeId(7), 41), None);
        assert_eq!(open.closes(RangeId(8), 56), Some((P, vec![])));
        open.set(P, vec![]);
        assert_eq!(open.of(P), []);
        assert!(lock(&open.0).is_empty());
    }

    /// An answer that names nothing is the descriptor's bytes and nothing else. One that names
    /// splits gives the descriptor back with their entries, and one that is torn is no answer.
    #[test]
    fn an_answer_names_the_splits_beside_the_descriptor() {
        let descriptor = Bytes::from_static(b"a descriptor of some bytes");
        for nothing in [None, Some(Bytes::new())] {
            assert_eq!(answer(descriptor.clone(), nothing), descriptor);
        }
        let (alone, none) = answered(descriptor.clone()).expect("a descriptor alone");
        assert_eq!((alone, none), (descriptor.clone(), Vec::new()));
        let split = |right, index, term| OpenSplit {
            right: RangeId(right),
            index,
            term,
        };
        let record = encode(&[split(7, 12, 3), split(9, 40, 4)]);
        let named = answer(descriptor.clone(), Some(record));
        let (beside, entries) = answered(named.clone()).expect("an answer");
        assert_eq!((beside, entries), (descriptor, vec![(12, 3), (40, 4)]));
        for end in 16..64 {
            answered(named.slice(..end)).expect_err("the names are cut short");
        }
    }
}

//! Which ranges have ended, as far as the records show: what check 14 asks of a replica that goes
//! because its range is no more (SHARD.md §8).
//!
//! A range holds its first key as long as it lives, and the owners of a key have rising
//! generations (SHARD.md §1). So a range has ended once anybody has shown another range that
//! holds its first key at a higher generation ([`crate::merge::merged_away`]).
//!
//! In a correct run that is in the trace before a node lets its replica go for it. Whoever sends
//! the snapshot that replaces the replica, or gives the answer that it is collected on, has
//! applied the merge, and has traced it or has stated what it left at a start. The node that
//! applies the merge itself traces it before the removal. Where a crash cuts both, it states the
//! range that has grown before it closes its start.
// D-NNN

use ananke_raft::steps::Map;
use bytes::Bytes;

/// A range at a generation.
type Value = (u64, u64);

/// The fold: this module's documentation says what it holds.
#[derive(Clone, Debug, Default)]
pub(super) struct Ended {
    /// The span, its first key and the key past its last, of each value that anybody has shown.
    spans: Map<Value, (Bytes, Bytes)>,
    /// The highest generation shown of each range that is not known to have ended, by its first
    /// key.
    living: Map<(Bytes, u64), u64>,
    /// For each range that has ended, the generation at which another one took its first key.
    ended: Map<u64, u64>,
}

impl Ended {
    /// Somebody has shown `range` over `start..end` at `generation`. Every range that starts in
    /// there and is known at lower generations only has ended. A value is looked at once, and a
    /// range that ends goes out of what is looked through.
    pub(super) fn shown(&mut self, range: u64, start: &Bytes, end: &Bytes, generation: u64) {
        let value = (range, generation);
        if self.spans.contains_key(&value) {
            return;
        }
        self.spans.insert(value, (start.clone(), end.clone()));
        if start < end {
            let gone: Vec<(Bytes, u64)> = self
                .living
                .range((start.clone(), 0)..(end.clone(), 0))
                .filter(|((_, other), at)| *other != range && **at < generation)
                .map(|(key, _)| key.clone())
                .collect();
            for key in gone {
                self.living.remove(&key);
                let at = self.ended.entry(key.1).or_default();
                *at = (*at).max(generation);
            }
        }
        if !self.above(value) {
            let highest = self.living.entry((start.clone(), range)).or_default();
            *highest = (*highest).max(generation);
        }
    }

    /// Whether the range of `own` has ended at a generation above the one that `own` names.
    pub(super) fn above(&self, own: Value) -> bool {
        self.ended.get(&own.0).is_some_and(|at| *at > own.1)
    }

    /// Whether `other` shows that the range of `own` has ended: it is another range's, above
    /// `own` in its generation, and holds its first key.
    pub(super) fn shows_the_end(&self, other: Value, own: Value) -> bool {
        let first = self.spans.get(&own).map(|(start, _)| start);
        other.0 != own.0
            && other.1 > own.1
            && (self.spans.get(&other).zip(first))
                .is_some_and(|((start, end), first)| start <= first && first < end)
    }
}

//! The indices of a range's log of which no replica has traced its apply.
//!
//! A node traces an apply once its batch is durable, so a crash between the two leaves a change
//! that no record tells of. Its index is one of these. Every other index has been told of by some
//! replica, with the change that its entry made, if it made one.
// D-NNN

use ananke_raft::steps::Map;

/// Per range, what the trace has of its applies, whichever replica they were of.
#[derive(Clone, Debug, Default)]
pub(super) struct Untraced {
    /// The first and the last index that some replica has traced.
    ends: Map<u64, (u64, u64)>,
    /// The gaps between these two, by (range, first index), to their last index.
    gaps: Map<(u64, u64), u64>,
}

impl Untraced {
    /// Notes an apply of `index`, and says whether no replica had traced one before.
    pub(super) fn applied(&mut self, range: u64, index: u64) -> bool {
        let Some((first, last)) = self.ends.get(&range).copied() else {
            self.ends.insert(range, (index, index));
            return true;
        };
        if index > last {
            self.ends.insert(range, (first, index));
            self.leave(range, last + 1, index);
            return true;
        }
        if index < first {
            self.ends.insert(range, (index, last));
            self.leave(range, index + 1, first);
            return true;
        }
        let Some((from, until)) = self.gap_before(range, index).filter(|gap| index <= gap.1) else {
            return false;
        };
        self.gaps.remove(&(range, from));
        self.leave(range, from, index);
        self.leave(range, index + 1, until + 1);
        true
    }

    /// A gap from `from` up to `to`, which is not in it.
    fn leave(&mut self, range: u64, from: u64, to: u64) {
        if from < to {
            self.gaps.insert((range, from), to - 1);
        }
    }

    /// The last gap that begins at or before `index`.
    fn gap_before(&self, range: u64, index: u64) -> Option<(u64, u64)> {
        let gap = self.gaps.range((range, 0)..=(range, index)).next_back();
        gap.map(|((_, from), until)| (*from, *until))
    }

    /// Whether some index from `from` to `to`, both counted, has no apply in the trace.
    pub(super) fn any_within(&self, range: u64, from: u64, to: u64) -> bool {
        if from > to {
            return false;
        }
        let Some((first, last)) = self.ends.get(&range) else {
            return true;
        };
        from < *first
            || to > *last
            || (self.gap_before(range, to)).is_some_and(|(_, until)| until >= from)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Every order of six indices: the gaps say what a set of the traced ones says.
    #[test]
    fn the_gaps_are_the_indices_that_no_replica_traced() {
        for order in 0..6_u64.pow(6) {
            let mut untraced = Untraced::default();
            let mut traced = BTreeSet::new();
            for place in 0..6 {
                let index = 3 + order / 6_u64.pow(place) % 6;
                assert_eq!(untraced.applied(7, index), traced.insert(index));
                untraced.applied(8, 5);
            }
            for from in 1..=10 {
                for to in 1..=10 {
                    let any = (from..=to).any(|index| !traced.contains(&index));
                    let says = untraced.any_within(7, from, to);
                    assert_eq!(says, any, "{traced:?}: {from}..={to}");
                }
            }
        }
    }
}

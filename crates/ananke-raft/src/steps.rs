//! Maps and sets that count what is asked of them, for the checks that read a trace.
//!
//! A check is a fold over the trace of a run, and every record goes through it. So what one
//! record costs a check must not grow with the number of ranges in the run: a run with a
//! thousand of them would spend its time in the checks. A clock cannot hold that, since it
//! says something else on every machine. These types can. A lookup is one step, an entry that
//! a walk hands out is one step, and a test reads how many of them a record took ([`taken`]).
//!
//! [`Map`] and [`Set`] stand for [`std::collections::BTreeMap`] and
//! [`std::collections::BTreeSet`], and have the same functions under the same names. They
//! give nobody the map inside. So a fold that keeps its state in them cannot walk over it
//! uncounted, and a later change that brings a long walk back shows in the count without
//! anybody having thought of it. Not counted are the comparison of two maps, a map that is
//! dropped or taken out whole, and a walk over a list that is no map, a `Vec` for one.
//!
//! What a lookup costs inside the tree grows with the logarithm of its size. It counts as one
//! step here, whatever the size.
// D-248

use std::borrow::Borrow;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, btree_map, btree_set};
use std::ops::RangeBounds;

thread_local! {
    static TAKEN: Cell<u64> = const { Cell::new(0) };
}

/// How many steps this thread has taken on every [`Map`] and [`Set`] so far.
#[must_use]
pub fn taken() -> u64 {
    TAKEN.get()
}

fn step(by: usize) {
    TAKEN.set(TAKEN.get() + by as u64);
}

/// A walk over a [`Map`] or a [`Set`]: each entry that it hands out is a step.
#[derive(Clone, Debug)]
pub struct Walk<I>(I);

impl<I: Iterator> Iterator for Walk<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.0.next();
        step(usize::from(next.is_some()));
        next
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<I: DoubleEndedIterator> DoubleEndedIterator for Walk<I> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let next = self.0.next_back();
        step(usize::from(next.is_some()));
        next
    }
}

impl<I: ExactSizeIterator> ExactSizeIterator for Walk<I> {}

/// A [`BTreeMap`] that counts its steps.
#[derive(Debug, PartialEq, Eq)]
pub struct Map<K, V>(BTreeMap<K, V>);

impl<K, V> Default for Map<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Clone, V: Clone> Clone for Map<K, V> {
    fn clone(&self) -> Self {
        step(self.0.len());
        Self(self.0.clone())
    }
}

impl<K, V> Map<K, V> {
    /// An empty map.
    #[must_use]
    pub const fn new() -> Self {
        Self(BTreeMap::new())
    }

    /// How many entries it has. This is no step.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it has none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every entry, in the order of the keys.
    pub fn iter(&self) -> Walk<btree_map::Iter<'_, K, V>> {
        Walk(self.0.iter())
    }

    /// Every entry, in the order of the keys, its value to be changed.
    pub fn iter_mut(&mut self) -> Walk<btree_map::IterMut<'_, K, V>> {
        Walk(self.0.iter_mut())
    }

    /// Every key, in order.
    pub fn keys(&self) -> Walk<btree_map::Keys<'_, K, V>> {
        Walk(self.0.keys())
    }

    /// Every value, in the order of the keys.
    pub fn values(&self) -> Walk<btree_map::Values<'_, K, V>> {
        Walk(self.0.values())
    }

    /// Every value, in the order of the keys, taken out of the map.
    pub fn into_values(self) -> Walk<btree_map::IntoValues<K, V>> {
        Walk(self.0.into_values())
    }

    /// Every value, in the order of the keys, to be changed.
    pub fn values_mut(&mut self) -> Walk<btree_map::ValuesMut<'_, K, V>> {
        Walk(self.0.values_mut())
    }
}

impl<K: Ord, V> Map<K, V> {
    /// The value of `key`.
    pub fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.get(key)
    }

    /// The value of `key`, to be changed.
    pub fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.get_mut(key)
    }

    /// Whether `key` is there.
    pub fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.contains_key(key)
    }

    /// Puts `value` at `key`, and gives back the value that was there.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        step(1);
        self.0.insert(key, value)
    }

    /// Takes `key` out, and gives back its value.
    pub fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.remove(key)
    }

    /// The place of `key`, taken or not.
    pub fn entry(&mut self, key: K) -> btree_map::Entry<'_, K, V> {
        step(1);
        self.0.entry(key)
    }

    /// The entries whose keys are in `range`, in order. To find the first one is a step too.
    pub fn range<Q: Ord + ?Sized, R: RangeBounds<Q>>(
        &self,
        range: R,
    ) -> Walk<btree_map::Range<'_, K, V>>
    where
        K: Borrow<Q>,
    {
        step(1);
        Walk(self.0.range(range))
    }

    /// The entries whose keys are in `range`, in order, their values to be changed.
    pub fn range_mut<Q: Ord + ?Sized, R: RangeBounds<Q>>(
        &mut self,
        range: R,
    ) -> Walk<btree_map::RangeMut<'_, K, V>>
    where
        K: Borrow<Q>,
    {
        step(1);
        Walk(self.0.range_mut(range))
    }

    /// The entry with the lowest key.
    pub fn first_key_value(&self) -> Option<(&K, &V)> {
        step(1);
        self.0.first_key_value()
    }

    /// The entry with the highest key.
    pub fn last_key_value(&self) -> Option<(&K, &V)> {
        step(1);
        self.0.last_key_value()
    }

    /// Keeps the entries that `keep` says yes to. It asks of every entry there is, and each is
    /// a step: where the entries to go stand together at one end, [`Self::cut_from`] and
    /// [`Self::cut_through`] touch only these.
    pub fn retain(&mut self, keep: impl FnMut(&K, &mut V) -> bool) {
        step(self.0.len());
        self.0.retain(keep);
    }

    /// Takes out every entry from `from` on, and touches none before it.
    pub fn cut_from(&mut self, from: &K) {
        step(1);
        while let Some(last) = self.0.last_entry()
            && last.key() >= from
        {
            step(1);
            last.remove();
        }
    }

    /// Takes out every entry through `through`, and touches none after it.
    pub fn cut_through(&mut self, through: &K) {
        step(1);
        while let Some(first) = self.0.first_entry()
            && first.key() <= through
        {
            step(1);
            first.remove();
        }
    }
}

impl<K: Borrow<Q> + Ord, V, Q: Ord + ?Sized> std::ops::Index<&Q> for Map<K, V> {
    type Output = V;

    fn index(&self, key: &Q) -> &V {
        step(1);
        &self.0[key]
    }
}

impl<K: Ord, V> Extend<(K, V)> for Map<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, entries: I) {
        for (key, value) in entries {
            self.insert(key, value);
        }
    }
}

impl<K: Ord, V> FromIterator<(K, V)> for Map<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut map = Self::new();
        map.extend(entries);
        map
    }
}

impl<K, V> IntoIterator for Map<K, V> {
    type Item = (K, V);
    type IntoIter = Walk<btree_map::IntoIter<K, V>>;

    fn into_iter(self) -> Self::IntoIter {
        Walk(self.0.into_iter())
    }
}

impl<'a, K, V> IntoIterator for &'a Map<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Walk<btree_map::Iter<'a, K, V>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, K, V> IntoIterator for &'a mut Map<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = Walk<btree_map::IterMut<'a, K, V>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

/// A [`BTreeSet`] that counts its steps.
#[derive(Debug, PartialEq, Eq)]
pub struct Set<K>(BTreeSet<K>);

impl<K> Default for Set<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Clone> Clone for Set<K> {
    fn clone(&self) -> Self {
        step(self.0.len());
        Self(self.0.clone())
    }
}

impl<K> Set<K> {
    /// An empty set.
    #[must_use]
    pub const fn new() -> Self {
        Self(BTreeSet::new())
    }

    /// How many it has. This is no step.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it has none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Everything in it, in order.
    pub fn iter(&self) -> Walk<btree_set::Iter<'_, K>> {
        Walk(self.0.iter())
    }
}

impl<K: Ord> Set<K> {
    /// Whether `key` is in it.
    pub fn contains<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.contains(key)
    }

    /// Puts `key` in, and says whether it is new.
    pub fn insert(&mut self, key: K) -> bool {
        step(1);
        self.0.insert(key)
    }

    /// Takes `key` out, and says whether it was in.
    pub fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        step(1);
        self.0.remove(key)
    }

    /// The lowest in it.
    pub fn first(&self) -> Option<&K> {
        step(1);
        self.0.first()
    }

    /// Takes everything out, at a step for each.
    pub fn clear(&mut self) {
        step(self.0.len());
        self.0.clear();
    }

    /// What is in it within `range`, in order. To find the first one is a step too.
    pub fn range<Q: Ord + ?Sized, R: RangeBounds<Q>>(
        &self,
        range: R,
    ) -> Walk<btree_set::Range<'_, K>>
    where
        K: Borrow<Q>,
    {
        step(1);
        Walk(self.0.range(range))
    }

    /// Whether nothing is in both. It can look at everything in both, so that many steps it is.
    pub fn is_disjoint(&self, other: &Self) -> bool {
        step(self.0.len() + other.0.len());
        self.0.is_disjoint(&other.0)
    }

    /// Whether everything in it is in `other` too, at a step for each.
    pub fn is_subset(&self, other: &Self) -> bool {
        step(self.0.len());
        self.0.is_subset(&other.0)
    }

    /// What is in it and not in `other`, in order. The look at `other` is a step for each.
    pub fn difference<'a>(&'a self, other: &'a Self) -> Walk<btree_set::Difference<'a, K>> {
        step(self.0.len());
        Walk(self.0.difference(&other.0))
    }

    /// Keeps what `keep` says yes to. It asks of everything in the set, and each is a step.
    pub fn retain(&mut self, keep: impl FnMut(&K) -> bool) {
        step(self.0.len());
        self.0.retain(keep);
    }
}

impl<K: Ord> Extend<K> for Set<K> {
    fn extend<I: IntoIterator<Item = K>>(&mut self, keys: I) {
        for key in keys {
            self.insert(key);
        }
    }
}

impl<'a, K: Ord + Copy + 'a> Extend<&'a K> for Set<K> {
    fn extend<I: IntoIterator<Item = &'a K>>(&mut self, keys: I) {
        self.extend(keys.into_iter().copied());
    }
}

impl<K: Ord, const N: usize> From<[K; N]> for Set<K> {
    fn from(keys: [K; N]) -> Self {
        keys.into_iter().collect()
    }
}

impl<K: Ord> FromIterator<K> for Set<K> {
    fn from_iter<I: IntoIterator<Item = K>>(keys: I) -> Self {
        let mut set = Self::new();
        set.extend(keys);
        set
    }
}

impl<K> IntoIterator for Set<K> {
    type Item = K;
    type IntoIter = Walk<btree_set::IntoIter<K>>;

    fn into_iter(self) -> Self::IntoIter {
        Walk(self.0.into_iter())
    }
}

impl<'a, K> IntoIterator for &'a Set<K> {
    type Item = &'a K;
    type IntoIter = Walk<btree_set::Iter<'a, K>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cost(of: impl FnOnce()) -> u64 {
        let before = taken();
        of();
        taken() - before
    }

    #[test]
    fn a_lookup_is_one_step_and_a_walk_one_for_each_entry() {
        let mut map: Map<u64, u64> = (0..100).map(|key| (key, key)).collect();
        assert_eq!(cost(|| assert_eq!(map.get(&7), Some(&7))), 1);
        assert_eq!(cost(|| assert_eq!(map.iter().count(), 100)), 100);
        assert_eq!(cost(|| assert_eq!(map.range(90..).count(), 10)), 11);
        assert_eq!(cost(|| assert_eq!(map.clone().len(), 100)), 100);
        assert_eq!(cost(|| map.retain(|key, _| *key < 50)), 100);
        assert_eq!(map.len(), 50);
        let set: Set<u64> = (0..100).collect();
        assert_eq!(cost(|| assert!(set.contains(&7))), 1);
        assert_eq!(cost(|| assert_eq!(set.iter().rev().count(), 100)), 100);
    }

    #[test]
    fn a_cut_costs_what_it_takes_out_and_takes_out_what_retain_would() {
        for at in [0, 1, 50, 99, 100, 200] {
            let whole: Map<u64, u64> = (1..100).map(|key| (key, key)).collect();
            let (mut cut, mut kept) = (whole.clone(), whole.clone());
            kept.retain(|key, _| *key < at);
            let steps = cost(|| cut.cut_from(&at));
            assert_eq!(cut, kept, "from {at}");
            assert_eq!(steps, 1 + (whole.len() - kept.len()) as u64, "from {at}");
            let (mut cut, mut kept) = (whole.clone(), whole.clone());
            kept.retain(|key, _| *key > at);
            let steps = cost(|| cut.cut_through(&at));
            assert_eq!(cut, kept, "through {at}");
            assert_eq!(steps, 1 + (whole.len() - kept.len()) as u64, "through {at}");
        }
    }
}

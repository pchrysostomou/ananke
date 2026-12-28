//! The reads that a replica's core was given and that are not answered yet, and how many of them
//! count against their bound.
//!
//! A read that its core has confirmed stays registered until its turn in the loop, and does not
//! count against the bound (D-279). The bound is there for a registration that nobody takes back
//! (D-076, D-129). A confirmed read is answered before the loop takes another event, however many
//! were confirmed by one, and the host fails its node if one is still registered then.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

use super::WaitingRead;

/// The reads of one replica, by the id that the core was given for each.
#[derive(Default)]
pub(super) struct Reads {
    registered: BTreeMap<u64, WaitingRead>,
    /// Those of them that the core has confirmed.
    confirmed: BTreeSet<u64>,
}

impl Reads {
    pub(super) fn insert(&mut self, id: u64, read: WaitingRead) {
        self.registered.insert(id, read);
    }

    pub(super) fn get_mut(&mut self, id: u64) -> Option<&mut WaitingRead> {
        self.registered.get_mut(&id)
    }

    /// The core has confirmed read `id`. A change of the range can have taken it back by then
    /// (D-166), and nothing is counted for it.
    pub(super) fn confirm(&mut self, id: u64) {
        if self.registered.contains_key(&id) {
            self.confirmed.insert(id);
        }
    }

    pub(super) fn remove(&mut self, id: u64) -> Option<WaitingRead> {
        self.confirmed.remove(&id);
        self.registered.remove(&id)
    }

    /// Takes out every read that `which` names, in the order in which they were registered.
    pub(super) fn take(&mut self, which: impl Fn(&WaitingRead) -> bool) -> Vec<WaitingRead> {
        let taken = self.registered.extract_if(.., |_, read| which(read));
        let taken = taken.map(|(id, read)| {
            self.confirmed.remove(&id);
            read
        });
        taken.collect()
    }

    /// How many reads the core has neither confirmed nor given up.
    pub(super) fn unconfirmed(&self) -> usize {
        self.registered.len() - self.confirmed.len()
    }

    /// How many reads the core has confirmed and nobody has taken out yet.
    pub(super) fn confirmed(&self) -> usize {
        self.confirmed.len()
    }
}

impl Deref for Reads {
    type Target = BTreeMap<u64, WaitingRead>;

    fn deref(&self) -> &Self::Target {
        &self.registered
    }
}

//! Which ranges this node leads: the word of the `raft` task, for the `snapshot` task.
//!
//! A core's role is the `raft` task's own, and no other task can read it. The node's list of its
//! replicas (`ServerHost::summary`, D-246) is read from the cores each time a node is asked for it,
//! so it is no table either. But the `snapshot` task has to know whether an office still lasts: a
//! stream outlives the one that opened it, and waits while none uses it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ananke_raft::Term;
use ananke_raft::core::{Raft, Role};

use crate::range::RangeId;
use crate::server::lock;

/// The ranges that this node leads, each with the term of its office. The cores write it after each
/// step, so it is as new as they are.
// D-NNN: a stream outlives the office that opened it.
#[derive(Clone, Default)]
pub(crate) struct Offices(Arc<Mutex<BTreeMap<RangeId, Term>>>);

impl Offices {
    /// What `core` says of itself: it leads `range`, or it does not.
    pub(crate) fn note(&self, range: RangeId, core: &Raft) {
        let mut offices = lock(&self.0);
        if core.role() == Role::Leader {
            offices.insert(range, core.term());
        } else {
            offices.remove(&range);
        }
    }

    /// `range`'s core has left the node.
    pub(crate) fn left(&self, range: RangeId) {
        lock(&self.0).remove(&range);
    }

    /// What a directed test says of `range`.
    #[cfg(test)]
    pub(crate) fn set(&self, range: RangeId, office: Option<Term>) {
        let mut offices = lock(&self.0);
        offices.remove(&range);
        offices.extend(office.map(|term| (range, term)));
    }

    /// The term in which this node leads `range`, or `None` where it does not.
    pub(crate) fn of(&self, range: RangeId) -> Option<Term> {
        lock(&self.0).get(&range).copied()
    }
}

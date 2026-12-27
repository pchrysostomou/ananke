//! Which ranges this node leads: the word of the `raft` task, for the `snapshot` task.
//!
//! A core's role is the `raft` task's own, and no other task can read it. The node's list of its
//! replicas (`ServerHost::summary`, D-246) is read from the cores each time a node is asked for it,
//! so it is no table either. But the `snapshot` task has to know whether an office still lasts: a
//! stream outlives the one that opened it, and nothing of it is resent while none lasts.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ananke_raft::Term;
use ananke_raft::core::{Raft, Role};

use crate::range::RangeId;
use crate::server::lock;

/// The last office that this node held in a range.
// D-270: a stream outlives the office that opened it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Office {
    /// The term in which it led.
    pub(crate) term: Term,
    /// Whether it leads still.
    pub(crate) lasts: bool,
}

/// The last office of this node in each range that it has led. The cores write it after each step,
/// so it is as new as they are.
// D-270: a stream outlives the office that opened it.
#[derive(Clone, Default)]
pub(crate) struct Offices(Arc<Mutex<BTreeMap<RangeId, Office>>>);

impl Offices {
    /// What `core` says of itself: it leads `range`, or it does not.
    pub(crate) fn note(&self, range: RangeId, core: &Raft) {
        self.says(range, (core.role() == Role::Leader).then(|| core.term()));
    }

    /// The core of `range` leads in this term, or in none.
    fn says(&self, range: RangeId, leads: Option<Term>) {
        let mut offices = lock(&self.0);
        if let Some(term) = leads {
            offices.insert(range, Office { term, lasts: true });
        } else if let Some(office) = offices.get_mut(&range) {
            office.lasts = false;
        }
    }

    /// `range`'s core has left the node.
    pub(crate) fn left(&self, range: RangeId) {
        lock(&self.0).remove(&range);
    }

    /// What a directed test says of `range`.
    #[cfg(test)]
    pub(crate) fn set(&self, range: RangeId, leads: Option<Term>) {
        self.says(range, leads);
    }

    /// The last office of this node in `range`, or `None` where it has not led it since it started.
    pub(crate) fn of(&self, range: RangeId) -> Option<Office> {
        lock(&self.0).get(&range).copied()
    }
}

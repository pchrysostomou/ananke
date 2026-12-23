//! How often some of the checks had something to judge.

use ananke_env::sim::TraceRecord;

use super::Descriptors;
use super::durable::RemovalDurability;
use super::stated::StartStates;

/// How often checks 21 and 8's start's clause had something to judge, over a run or over the
/// runs of a sweep added up. A check with nothing to look at passes and its verdict does not
/// say so, so each sweep of the correct server prints this.
// D-216
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Judged {
    /// Check 21: the removals traced.
    pub removals: usize,
    /// Check 21: the recoveries of a range whose replica the node had removed before.
    pub returns: usize,
    /// Check 8's start's clause: the starts that followed a crash.
    pub starts: usize,
    /// Check 8's start's clause: the replicas that those starts had to name.
    pub replicas: usize,
}

impl std::ops::AddAssign for Judged {
    fn add_assign(&mut self, other: Self) {
        self.removals += other.removals;
        self.returns += other.returns;
        self.starts += other.starts;
        self.replicas += other.replicas;
    }
}

impl std::fmt::Display for Judged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 21 judged {} recoveries after {} removals; check 8's start's clause judged \
             {} starts after a crash, which had {} replicas to name",
            self.returns, self.removals, self.starts, self.replicas
        )
    }
}

/// What these checks had to judge in `records`, a whole run: their folds alone over them,
/// which is quick beside [`super::all`].
// D-216
#[must_use]
pub fn judged(records: &[TraceRecord]) -> Judged {
    let mut descriptors = Descriptors::default();
    let mut durability = RemovalDurability::default();
    let mut starts = StartStates::default();
    for record in records {
        descriptors.push(record);
        durability.push(record, &descriptors);
        starts.push(record);
    }
    Judged {
        removals: durability.removals,
        returns: durability.returns,
        starts: starts.starts,
        replicas: starts.replicas,
    }
}

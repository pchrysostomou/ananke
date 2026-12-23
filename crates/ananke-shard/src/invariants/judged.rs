//! How often some of the checks had something to judge.

use ananke_env::sim::TraceRecord;

use super::Descriptors;
use super::durable::RemovalDurability;

/// How often check 21 had something to judge, over a run or over the runs of a sweep added
/// up. A check with nothing to look at passes and its verdict does not say so, so each sweep
/// of the correct server prints this.
// D-216
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Judged {
    /// Check 21: the removals traced.
    pub removals: usize,
    /// Check 21: the recoveries of a range whose replica the node had removed before.
    pub returns: usize,
}

impl std::ops::AddAssign for Judged {
    fn add_assign(&mut self, other: Self) {
        self.removals += other.removals;
        self.returns += other.returns;
    }
}

impl std::fmt::Display for Judged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 21 judged {} recoveries after {} removals",
            self.returns, self.removals
        )
    }
}

/// What check 21 had to judge in `records`, a whole run: its fold alone over them, which is
/// quick beside [`super::all`].
// D-216
#[must_use]
pub fn judged(records: &[TraceRecord]) -> Judged {
    let mut descriptors = Descriptors::default();
    let mut durability = RemovalDurability::default();
    for record in records {
        descriptors.push(record);
        durability.push(record, &descriptors);
    }
    Judged {
        removals: durability.removals,
        returns: durability.returns,
    }
}

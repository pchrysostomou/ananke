//! How often some of the checks had something to judge.

use ananke_env::sim::TraceRecord;

use super::Descriptors;
use super::durable::RemovalDurability;
use super::installed::{InstallCounts, InstalledStates};
use super::returning::Returning;

/// How often check 21, check 23's fourth clause and check 24 had something to judge, over a
/// run or over the runs of a sweep added up. A check with nothing to look at passes and its
/// verdict does not say so. So every test that runs the correct node over seeds, and has it
/// pass these checks, prints this. D-216 names the three that do not.
// D-216
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Judged {
    /// Check 21: the removals traced.
    pub removals: usize,
    /// Check 21: the recoveries of a range whose replica the node had removed before.
    pub returns: usize,
    /// Check 23's fourth clause: the starts that followed a crash.
    pub starts: usize,
    /// Check 23's fourth clause: the replicas that those starts had to name.
    pub replicas: usize,
    /// Check 24: the takes and the installs.
    pub installs: InstallCounts,
}

impl std::ops::AddAssign for Judged {
    fn add_assign(&mut self, other: Self) {
        self.removals += other.removals;
        self.returns += other.returns;
        self.starts += other.starts;
        self.replicas += other.replicas;
        self.installs += other.installs;
    }
}

impl std::fmt::Display for Judged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 21 judged {} recoveries after {} removals; check 23's fourth clause judged \
             {} starts after a crash, which had {} replicas to name; {}",
            self.returns, self.removals, self.starts, self.replicas, self.installs
        )
    }
}

/// What these checks had to judge in `records`, a whole run: their folds alone over them,
/// which is quick beside [`super::all`].
// D-216
#[must_use]
pub fn judged(records: &[TraceRecord]) -> Judged {
    eprintln!("AUDIT range-read");
    let mut descriptors = Descriptors::default();
    let mut durability = RemovalDurability::default();
    let mut returning = Returning::default();
    let mut installed = InstalledStates::default();
    for record in records {
        descriptors.push(record);
        durability.push(record, &descriptors);
        returning.push(record);
        installed.push(record);
    }
    Judged {
        removals: durability.removals,
        returns: durability.returns,
        starts: returning.starts,
        replicas: returning.replicas,
        installs: installed.counts(),
    }
}

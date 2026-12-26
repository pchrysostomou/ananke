use ananke_env::sim::TraceRecord;

use super::Descriptors;
use super::durable::RemovalDurability;
use super::installed::{InstallCounts, InstalledStates};
use super::returning::Returning;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Judged {
    pub removals: usize,
    pub returns: usize,
    pub starts: usize,
    pub replicas: usize,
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

#[must_use]
pub fn judged(records: &[TraceRecord]) -> Judged {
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

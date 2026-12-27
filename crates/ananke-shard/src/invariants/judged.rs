//! How often some of the checks had something to judge.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use super::Descriptors;
use super::durable::RemovalDurability;
use super::installed::{InstallCounts, InstalledStates};
use super::placeholder::PlaceholderVotesOnce;
use super::returning::Returning;

/// How often check 20, check 21, check 23's fourth clause and check 24 had something to judge, over a
/// run or over the runs of a sweep added up. A check with nothing to look at passes and its
/// verdict does not say so. So every test that runs the correct node over seeds, and has it
/// pass these checks, prints this. D-216 names those that do not.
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
    /// Check 20: the votes that placeholders gave, pre-votes left out.
    // D-251
    pub votes: usize,
    /// Check 20: the replicas made on a node that had voted as a placeholder.
    // D-251
    pub heirs: usize,
    /// The answers that a leader left out because they said more than its own log holds. The
    /// correct node has none.
    // D-251
    pub beyond: usize,
}

impl std::ops::AddAssign for Judged {
    fn add_assign(&mut self, other: Self) {
        self.removals += other.removals;
        self.returns += other.returns;
        self.starts += other.starts;
        self.replicas += other.replicas;
        self.installs += other.installs;
        self.votes += other.votes;
        self.heirs += other.heirs;
        self.beyond += other.beyond;
    }
}

impl std::fmt::Display for Judged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "check 21 judged {} recoveries after {} removals; check 23's fourth clause judged \
             {} starts after a crash, which had {} replicas to name; {}; check 20 judged {} votes \
             of placeholders and {} replicas that took over a promise; {} answers said more than \
             their leader's log holds",
            self.returns,
            self.removals,
            self.starts,
            self.replicas,
            self.installs,
            self.votes,
            self.heirs,
            self.beyond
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
    let mut returning = Returning::default();
    let mut installed = InstalledStates::default();
    let mut placeholders = PlaceholderVotesOnce::default();
    let mut beyond = 0;
    for record in records {
        beyond += usize::from(matches!(
            record.event,
            TraceEvent::RaftAnswerBeyondLog { .. }
        ));
        descriptors.push(record);
        durability.push(record, &descriptors);
        returning.push(record);
        installed.push(record);
        placeholders.push(record);
    }
    Judged {
        removals: durability.removals,
        returns: durability.returns,
        starts: returning.starts,
        replicas: returning.replicas,
        installs: installed.counts(),
        votes: placeholders.votes,
        heirs: placeholders.heirs,
        beyond,
    }
}

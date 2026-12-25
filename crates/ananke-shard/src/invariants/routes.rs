//! Check 25: a request to a voter has a route (SHARD.md §8, D-NNN).
//!
//! A configuration carries the addresses of the voters that the bootstrap does not name, so a
//! server that has the configuration can send its voters what they need to elect a leader and
//! to commit, whatever range 0 is doing. The fold holds each request that a node dropped for
//! want of a route against the latest configuration of the range that the node has traced. It
//! fails where that names the receiver a voter, in either set while it is joint.
//!
//! A leader's request to a server that is catching up may have no route: that server is no
//! voter, and range 0 has still to say where it is. An answer may have none either, because
//! the configuration of a server that lags may not name the one that asks. The fold counts
//! both and judges neither.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{TraceEvent, TraceRecord};

/// The fold of check 25.
// D-NNN: a configuration carries its voters' addresses.
#[derive(Clone, Debug, Default)]
pub struct Routes {
    /// By node and range, the voters of the configuration in force there, of both sets.
    voters: BTreeMap<(u64, u64), BTreeSet<u64>>,
    /// Requests without a route that were not for a voter.
    to_others: u64,
    /// Answers without a route.
    answers: u64,
    violation: Option<String>,
}

impl Routes {
    /// Folds the next record, retaining the earliest violation.
    pub fn push(&mut self, record: &TraceRecord) {
        match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                ..
            } => {
                let voters = old.iter().chain(new).copied().collect();
                self.voters.insert((*server, *range), voters);
            }
            TraceEvent::FrameUnrouted { answer: true, .. } => self.answers += 1,
            TraceEvent::FrameUnrouted {
                server, range, to, ..
            } => {
                let voter = self
                    .voters
                    .get(&(*server, *range))
                    .is_some_and(|voters| voters.contains(to));
                if !voter {
                    self.to_others += 1;
                } else if self.violation.is_none() {
                    self.violation = Some(format!(
                        "server {server} has no address of server {to}, a voter of range {range}: \
                         it dropped a request to it"
                    ));
                }
            }
            _ => {}
        }
    }

    /// Requests to a server that was no voter, and answers, that had no route.
    #[must_use]
    pub fn unjudged(&self) -> (u64, u64) {
        (self.to_others, self.answers)
    }

    /// # Errors
    ///
    /// The first request to a voter that was dropped for want of a route.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

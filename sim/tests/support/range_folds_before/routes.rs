use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

#[derive(Clone, Debug, Default)]
pub struct Routes {
    voters: BTreeMap<(u64, u64), BTreeSet<u64>>,
    to_others: u64,
    violation: Option<String>,
}

impl Routes {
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
            TraceEvent::FrameUnrouted {
                server,
                range,
                to,
                answer: true,
            } => {
                self.violation.get_or_insert_with(|| {
                    format!(
                        "server {server} has no address of server {to}, which asked it about \
                         range {range}: it dropped the answer"
                    )
                });
            }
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

    #[must_use]
    pub fn unjudged(&self) -> u64 {
        self.to_others
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

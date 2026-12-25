//! Check 25: a request to a voter has a route (SHARD.md §8, D-223).
//!
//! A configuration carries the addresses of the voters that the bootstrap does not name, so a
//! server that has the configuration can send its voters what they need to elect a leader and
//! to commit, whatever range 0 is doing. The fold holds each request that a node dropped for
//! want of a route against the latest configuration of the range that the node has traced. It
//! fails where that names the receiver a voter, in either set while it is joint.
//!
//! An answer needs no route: without one it goes back to the sender of its request (§5;
//! D-224). So an answer that was dropped for want of a route fails, whoever it was for.
//!
//! A leader's request to a server that is catching up may have no route: that server is no
//! voter, and range 0 has still to say where it is. The fold counts those and does not judge
//! them.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

/// The fold of check 25.
// D-223: a configuration carries its voters' addresses.
#[derive(Clone, Debug, Default)]
pub struct Routes {
    /// By node and range, the voters of the configuration in force there, of both sets.
    voters: BTreeMap<(u64, u64), BTreeSet<u64>>,
    /// Requests without a route that were not for a voter.
    to_others: u64,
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
            // D-224: an answer without a route goes back to its request's sender.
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

    /// Requests to a server that was no voter, and that had no route.
    #[must_use]
    pub fn unjudged(&self) -> u64 {
        self.to_others
    }

    /// # Errors
    ///
    /// The first request to a voter, or answer, that was dropped for want of a route.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::Instant;

    use super::*;

    fn record(event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(1),
            decided: Instant::from_nanos(1),
            node: None,
            event,
        }
    }

    fn config(server: u64, range: u64, old: &[u64], new: &[u64]) -> TraceRecord {
        record(TraceEvent::RaftConfig {
            server,
            range,
            index: 7,
            old: old.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: vec![9],
        })
    }

    fn dropped(server: u64, range: u64, to: u64, answer: bool) -> TraceRecord {
        record(TraceEvent::FrameUnrouted {
            server,
            range,
            to,
            answer,
        })
    }

    fn fold(records: &[TraceRecord]) -> Routes {
        let mut routes = Routes::default();
        records.iter().for_each(|record| routes.push(record));
        routes
    }

    /// Traces by hand, for both sides of the rule. A request to a voter of the node's own
    /// latest configuration of that range fails, in the old set, in the new one and after the
    /// change; whatever another range, another node or an earlier configuration says does
    /// not count, and neither does a learner. An answer fails whoever it is for (D-224).
    // D-223: a configuration carries its voters' addresses.
    // D-224: an answer without a route goes back to its request's sender.
    #[test]
    fn a_request_without_a_route_fails_where_it_is_for_a_voter_of_the_senders_configuration() {
        let fails: [&[TraceRecord]; 3] = [
            &[
                config(1, 2, &[1, 2, 3], &[1, 2, 4]),
                dropped(1, 2, 3, false),
            ],
            &[
                config(1, 2, &[1, 2, 3], &[1, 2, 4]),
                dropped(1, 2, 4, false),
            ],
            &[
                config(1, 2, &[1, 2, 3], &[]),
                dropped(1, 2, 4, false),
                config(1, 2, &[1, 2, 4], &[]),
                dropped(1, 2, 4, false),
            ],
        ];
        for records in fails {
            let why = fold(records)
                .verdict()
                .expect_err("a voter without a route");
            assert!(why.contains("server 1 has no address of server"), "{why}");
            assert!(why.contains("a voter of range 2"), "{why}");
        }
        let voters: &[u64] = &[1, 2, 4];
        for to in [4, 9] {
            let why = fold(&[config(1, 2, voters, &[]), dropped(1, 2, to, true)]).verdict();
            let dropped = why.is_err_and(|why| why.ends_with("it dropped the answer"));
            assert!(dropped, "an answer to server {to}");
        }
        let passes: [(&[TraceRecord], u64); 4] = [
            (&[config(1, 2, &[1, 2, 3], &[]), dropped(1, 2, 9, false)], 1),
            (&[config(1, 3, &[1, 2, 4], &[]), dropped(1, 2, 4, false)], 1),
            (&[config(2, 2, &[1, 2, 4], &[]), dropped(1, 2, 4, false)], 1),
            (
                &[
                    config(1, 2, &[1, 2, 4], &[]),
                    config(1, 2, &[1, 2, 3], &[]),
                    dropped(1, 2, 4, false),
                ],
                1,
            ),
        ];
        for (records, unjudged) in passes {
            let routes = fold(records);
            assert_eq!(routes.verdict(), Ok(()));
            assert_eq!(routes.unjudged(), unjudged);
        }
    }
}

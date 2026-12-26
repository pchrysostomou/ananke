//! When a change of a range's voters is under way, as the trace has it. In that time the range's
//! leader refuses every split of it `configuration-changing` (SHARD.md §5, Q23), so D-092's check
//! does not hold a split's asker to it (D-237).
//!
//! **From which record to which.** The reading is `Raft::changing`'s, taken from the records and
//! not from an answer. A change is under way while some server that leads the range by its own
//! records
//!
//! - has accepted one: from its `RaftChangeAccepted` to its next `RaftConfig`, `RaftTerm` or
//!   `RaftChangeGivenUp` of the range, as check 14 reads an open change (D-166). The first is the
//!   joint entry in its log. The second is an office taken or left, which clears the change
//!   (D-032). The third gives it up, because its new server is silent (D-245);
//! - or has a joint configuration in force, by its latest `RaftConfig` (D-186);
//! - or has one in force that is not committed: until a `RaftCommit` of the range reaches its index.
//!
//! **What does not count.** A leader traces `RaftChangeAccepted` too where it is asked for the voters
//! that it has already. Nothing changes then, so the voters asked for have to be other ones. A server
//! that does not lead refuses no split for this reason, so its configuration is not read: one that
//! a move took out of its range can hold the joint entry until its node collects it. And what a
//! commit has covered once is covered for every leader that follows.
// D-237

use super::*;

/// What one server's records say of its replica of the range.
#[derive(Clone, Debug, Default)]
struct Server {
    /// Whether it leads.
    office: bool,
    /// Whether it has accepted a change that is not in its log yet.
    accepted: bool,
    /// Whether its configuration in force is joint, and that configuration's index.
    joint: bool,
    index: u64,
    /// The voters in force, the old ones while it is joint, where it has stated any.
    voters: Option<BTreeSet<u64>>,
}

impl Server {
    /// Out of office, and with it the change that it had accepted.
    fn leaves(&mut self) {
        self.office = false;
        self.accepted = false;
    }
}

/// The spans of time in which a change of `range`'s voters is under way, each from the record that
/// begins it to the record that ends it, or to nothing where the trace ends inside it. Their times
/// are the records', which are global.
// D-237
pub(super) fn under_way(records: &[TraceRecord], range: u64) -> Vec<(Instant, Option<Instant>)> {
    let mut servers: BTreeMap<u64, Server> = BTreeMap::new();
    let mut committed = 0;
    let mut spans: Vec<(Instant, Option<Instant>)> = Vec::new();
    for record in records {
        let on = record.node.map_or(0, |node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftTerm {
                server,
                range: of,
                role,
                ..
            } if *of == range => {
                let server = servers.entry(*server).or_default();
                server.leaves();
                server.office = *role == "leader";
            }
            TraceEvent::RaftLeader {
                server, range: of, ..
            } if *of == range => servers.entry(*server).or_default().office = true,
            TraceEvent::RaftChangeAccepted {
                range: of, voters, ..
            } if *of == range => {
                let server = servers.entry(on).or_default();
                let asked: BTreeSet<u64> = voters.iter().copied().collect();
                server.accepted |=
                    !server.joint && server.voters.as_ref().is_some_and(|has| *has != asked);
            }
            // D-245: from here on a leader that refuses a split for a change is wrong.
            TraceEvent::RaftChangeGivenUp { range: of, .. } if *of == range => {
                servers.entry(on).or_default().accepted = false;
            }
            TraceEvent::RaftConfig {
                server,
                range: of,
                index,
                old,
                joint,
                ..
            } if *of == range => {
                let server = servers.entry(*server).or_default();
                server.accepted = false;
                (server.joint, server.index) = (*joint, *index);
                server.voters = Some(old.iter().copied().collect());
            }
            TraceEvent::RaftCommit {
                range: of, index, ..
            } if *of == range => committed = committed.max(*index),
            // A replica made anew has none of what was read of the one before it.
            TraceEvent::RangeCreated {
                range: of, voters, ..
            } if *of == range => {
                let made = Server {
                    voters: Some(voters.iter().copied().collect()),
                    ..Server::default()
                };
                servers.insert(on, made);
            }
            TraceEvent::RangeRemoved { range: of, .. } if *of == range => {
                servers.remove(&on);
            }
            TraceEvent::RaftRefused { server, .. } => {
                servers.remove(server);
            }
            TraceEvent::RaftRecovered {
                server, range: of, ..
            } if *of == range => servers.entry(*server).or_default().leaves(),
            TraceEvent::NodeCrashed { node } => {
                if let Some(server) = servers.get_mut(&u64::from(node.get())) {
                    server.leaves();
                }
            }
            _ => continue,
        }
        let changing = servers.values().any(|server| {
            server.office && (server.accepted || server.joint || server.index > committed)
        });
        match spans.last_mut() {
            Some((_, over @ None)) if !changing => *over = Some(record.at),
            Some((_, None)) => {}
            _ if changing => spans.push((record.at, None)),
            _ => {}
        }
    }
    spans
}

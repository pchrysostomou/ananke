//! A small generator of legal records: what three nodes trace that hold every range between
//! them, for `sim/tests/steps.rs`. It writes the records of the Raft checks and leaves out
//! everything that they do not read.

use ananke_env::{ApplyEffect, NodeId, RangeCause, RecoveredAs, TraceEvent};
use bytes::Bytes;

/// The nodes. Each holds a replica of every range.
const NODES: [u64; 3] = [1, 2, 3];

/// What kind of record `event` is: its name, and for a snapshot whether the replica took it or
/// was given it.
pub fn kind(event: &TraceEvent) -> String {
    if let TraceEvent::RaftSnapshot { taken, .. } = event {
        return format!(
            "RaftSnapshot {}",
            if *taken { "taken" } else { "installed" }
        );
    }
    let said = format!("{event:?}");
    let name = said.split([' ', '{', '(']).next();
    name.unwrap_or_default().to_owned()
}

/// A run of `ranges` ranges, each of which commits `entries` entries under its first leader.
pub struct Run {
    ranges: u64,
    entries: u64,
    records: Vec<(Option<u64>, TraceEvent)>,
}

impl Run {
    pub fn new(ranges: u64, entries: u64) -> Self {
        Self {
            ranges,
            entries,
            records: Vec::new(),
        }
    }

    /// The records said so far, for a run that a test writes by hand.
    pub fn said(self) -> Vec<(Option<u64>, TraceEvent)> {
        self.records
    }

    pub fn say(&mut self, node: u64, event: TraceEvent) {
        self.records.push((Some(node), event));
    }

    /// The first leader of `range`, the second one, and the node that leads it never.
    fn cast(range: u64) -> [u64; 3] {
        [0, 1, 2].map(|place| NODES[usize::try_from((range + place) % 3).expect("below three")])
    }

    pub fn created(&mut self, node: u64, range: u64, run: u64, floor: (u64, u64)) {
        let incarnation = run * 1_000_000 + range * 10 + node;
        self.say(
            node,
            TraceEvent::RangeCreated {
                range,
                cause: if floor.0 == 0 {
                    RangeCause::Bootstrap
                } else {
                    RangeCause::Snapshot
                },
                parent: None,
                start: Bytes::new(),
                end: Bytes::new(),
                generation: 1,
                voters: NODES.to_vec(),
                floor_index: floor.0,
                floor_term: floor.1,
                incarnation,
            },
        );
        self.recovered(node, range, incarnation, floor);
    }

    fn recovered(&mut self, node: u64, range: u64, incarnation: u64, last: (u64, u64)) {
        let config = TraceEvent::RaftConfig {
            server: node,
            range,
            index: 0,
            old: NODES.to_vec(),
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        self.say(node, config);
        let recovered = TraceEvent::RaftRecovered {
            server: node,
            range,
            term: last.1,
            applied: last.0,
            last_index: last.0,
            incarnation,
            state: RecoveredAs::Neither,
        };
        self.say(node, recovered);
        self.term(node, range, last.1, "follower");
    }

    fn term(&mut self, server: u64, range: u64, term: u64, role: &'static str) {
        let received = None;
        self.say(
            server,
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                received,
            },
        );
    }

    /// `leader` wins `term` with the vote of `voter`.
    pub fn elected(&mut self, range: u64, term: u64, leader: u64, voter: u64, last_index: u64) {
        self.term(leader, range, term, "candidate");
        self.term(voter, range, term, "follower");
        let vote = TraceEvent::RaftVote {
            server: voter,
            range,
            term,
            candidate: leader,
            granted: true,
            pre: false,
        };
        self.say(voter, vote);
        self.term(leader, range, term, "leader");
        self.say(
            leader,
            TraceEvent::RaftLeader {
                server: leader,
                range,
                term,
                last_index,
            },
        );
    }

    pub fn append(&mut self, server: u64, range: u64, index: u64, entry_term: u64) {
        let hash = range * 1_000_003 + index * 101 + entry_term;
        self.say(
            server,
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            },
        );
    }

    /// `leader` appends `index` in `term`, the two others take it, and all three commit and
    /// apply it.
    fn committed(&mut self, range: u64, term: u64, leader: u64, index: u64) {
        for node in std::iter::once(leader).chain(NODES.into_iter().filter(|n| *n != leader)) {
            self.append(node, range, index, term);
        }
        for server in std::iter::once(leader).chain(NODES.into_iter().filter(|n| *n != leader)) {
            self.say(
                server,
                TraceEvent::RaftCommit {
                    server,
                    range,
                    term,
                    index,
                },
            );
            let hash = range * 1_000_003 + index * 101 + term;
            let apply = TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term: term,
                hash,
                key: None,
                effect: ApplyEffect::Applied,
            };
            self.say(server, apply);
        }
    }

    /// The records. Every replica is made and every range elects a leader, which commits its
    /// entries, one range after the other at each index. One replica of each range takes a
    /// snapshot. The leader appends an entry that nobody else has, another node wins the next
    /// term, and the first one cuts its entry. Then node 1 crashes and starts again, and node 2
    /// loses its store and is given a snapshot of every range.
    pub fn records(mut self) -> Vec<(Option<u64>, TraceEvent)> {
        let last = self.entries;
        for node in NODES {
            for range in 1..=self.ranges {
                self.created(node, range, 1, (0, 0));
            }
        }
        for range in 1..=self.ranges {
            let [leader, voter, _] = Self::cast(range);
            self.elected(range, 1, leader, voter, 0);
        }
        for index in 1..=last {
            for range in 1..=self.ranges {
                self.committed(range, 1, Self::cast(range)[0], index);
            }
        }
        for range in 1..=self.ranges {
            let [first, second, third] = Self::cast(range);
            let taken = TraceEvent::RaftSnapshot {
                server: third,
                range,
                last_index: last,
                last_term: 1,
                taken: true,
            };
            self.say(third, taken);
            self.append(first, range, last + 1, 1);
            self.elected(range, 2, second, third, last);
            self.term(first, range, 2, "follower");
            let cut = TraceEvent::RaftTruncate {
                server: first,
                range,
                from_index: last + 1,
            };
            self.say(first, cut);
            self.committed(range, 2, second, last + 1);
        }
        let node = NodeId::new(1);
        self.say(1, TraceEvent::NodeCrashed { node });
        for range in 1..=self.ranges {
            self.recovered(1, range, 1_000_000 + range * 10 + 1, (last + 1, 2));
        }
        let reason = "the store is lost".to_owned();
        self.say(2, TraceEvent::RaftRefused { server: 2, reason });
        for range in 1..=self.ranges {
            self.created(2, range, 2, (last + 1, 2));
            let given = TraceEvent::RaftSnapshot {
                server: 2,
                range,
                last_index: last + 1,
                last_term: 2,
                taken: false,
            };
            self.say(2, given);
        }
        self.records
    }
}
